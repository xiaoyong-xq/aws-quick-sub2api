package proxy

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"math"
	"net"
	"net/http"
	"net/url"
	"sort"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/gorilla/websocket"

	"quickwork-openai/internal/config"
	"quickwork-openai/internal/store"
)

const (
	defaultWSPath        = "/streaming/quickwork-chat-bidirectional-stream"
	defaultGatewayWSPath = "/ws/service/SpaceNeedleConversationService/operation/ChatBidirectionalStream"
	maxUserMessageBytes  = 63 * 1024
	// The desktop waits for session_established/connected before sending
	// user_message; a message sent before the ack can be dropped server-side.
	sessionAckTimeout = 8 * time.Second
)

// ErrUserMessageTooLarge means the user_message frame cannot fit under the
// upstream 64 KB per-frame limit even after trimming older prompt text.
var ErrUserMessageTooLarge = errors.New("user_message exceeds the upstream 64 KB frame limit")

// errTruncated means the upstream stream ended after partial output but before
// any completion or terminal event, so the answer may be incomplete.
var errTruncated = errors.New("upstream stream ended before the turn completed")

type Upstream struct {
	cfg *config.Config
}

func NewUpstream(cfg *config.Config) *Upstream {
	return &Upstream{cfg: cfg}
}

// ChatInput is one upstream turn.
type ChatInput struct {
	Prompt string
	// TextPrefix is prepended to the user text only when UseCustomPrompt is
	// set (the tag-convention tool preamble). Caller instructions travel in
	// SystemPrompt via custom_prompt in that mode.
	TextPrefix      string
	UseCustomPrompt bool
	SetSystemPrompt bool
	Model           string
	ThreadID        string
	Title           string
	SystemPrompt    string
	ChatAgentID     string
	ThinkingEffort  string
	// ClientTools holds the caller's tool names (original and any upstream
	// alias). Native tool events naming one of them are salvaged as regular
	// client tool calls and stop the upstream turn before it rewrites them.
	ClientTools   map[string]bool
	CreateSession bool
	DeleteSession bool
}

// ToolCallState is a native tool invocation reported by the QuickWork agent.
type ToolCallState struct {
	ID        string
	Name      string
	Arguments string
}

// Usage aggregates turn_usage events across a multi-step turn.
type Usage struct {
	PromptTokens     int
	CompletionTokens int
	TotalTokens      int
	CacheReadTokens  int
	CacheWriteTokens int
	CostUSD          *float64
	Credits          []store.CreditUsage
	ContextWindow    int
	ResolvedModel    string
}

// add folds one agentic step's usage into the turn total. Each step re-reads
// the whole thread, so the prompt side (and its cache details) is the latest
// step's value rather than a sum — clients size their context window from
// prompt_tokens. Completions accumulate across steps.
func (u *Usage) add(v Usage) {
	if v.PromptTokens > 0 {
		u.PromptTokens = v.PromptTokens
		u.CacheReadTokens = v.CacheReadTokens
		u.CacheWriteTokens = v.CacheWriteTokens
	} else if u.PromptTokens == 0 && v.TotalTokens > 0 {
		u.TotalTokens = v.TotalTokens
	}
	u.CompletionTokens += max(v.CompletionTokens, 0)
	if v.PromptTokens > 0 {
		u.TotalTokens = u.PromptTokens + u.CompletionTokens
	} else if u.PromptTokens == 0 && v.TotalTokens > 0 {
		u.TotalTokens = v.TotalTokens + u.CompletionTokens - v.CompletionTokens
	}
	if v.CostUSD != nil && *v.CostUSD >= 0 && !math.IsNaN(*v.CostUSD) && !math.IsInf(*v.CostUSD, 0) {
		if u.CostUSD == nil {
			value := 0.0
			u.CostUSD = &value
		}
		*u.CostUSD += *v.CostUSD
	}
	if v.ContextWindow > 0 {
		u.ContextWindow = v.ContextWindow
	}
	if strings.TrimSpace(v.ResolvedModel) != "" {
		u.ResolvedModel = v.ResolvedModel
	}
}

// StreamEvent is a text delta or a native tool call from the upstream agent.
type StreamEvent struct {
	Type     string
	Text     string
	ToolCall *ToolCallState
}

type EventFunc func(StreamEvent) error

type ChatResult struct {
	Text      string
	Reasoning string
	ToolCalls []ToolCallState
	Usage     Usage
	ThreadID  string
}

// Chat sends one prompt through the QuickWork chat bidi WebSocket. Text
// deltas are reported through onEvent.
func (u *Upstream) Chat(ctx context.Context, sess *Session, in ChatInput, onEvent EventFunc) (ChatResult, error) {
	if strings.TrimSpace(in.Prompt) == "" {
		return ChatResult{}, fmt.Errorf("prompt is empty")
	}
	threadID := strings.TrimSpace(in.ThreadID)
	if threadID == "" {
		threadID = uuid()
	}
	title := strings.TrimSpace(in.Title)
	if title == "" {
		title = titleFor(in.Prompt)
	}
	messageID := uuid()
	traceID := uuid()

	wsURL, headers, gateway, err := u.dialInfo(sess)
	if err != nil {
		return ChatResult{}, err
	}

	dialer := *websocket.DefaultDialer
	dialer.HandshakeTimeout = 20 * time.Second
	if sess.Proxy != nil {
		dialer.Proxy = http.ProxyURL(sess.Proxy)
	}
	conn, resp, err := dialer.DialContext(ctx, wsURL, headers)
	if err != nil {
		detail := ""
		status := 0
		if resp != nil {
			status = resp.StatusCode
			detail = fmt.Sprintf(" HTTP %d", resp.StatusCode)
		}
		return ChatResult{}, &UpstreamError{StatusCode: status,
			Err: fmt.Errorf("upstream WebSocket dial failed%s: %w", detail, err)}
	}
	defer conn.Close()

	writeMu := &sync.Mutex{}
	encode := func(v any) ([]byte, error) {
		body, err := json.Marshal(v)
		if err != nil {
			return nil, err
		}
		if gateway {
			frame := gatewayEncode(string(body))
			if frame == nil {
				return nil, fmt.Errorf("encode gateway frame")
			}
			return frame, nil
		}
		// AIDP (enterprise and social) uses the block-style binary envelope:
		// {"eventType":"rawInputEvent","payload":{"payload":base64(json)}}.
		return aidpEncode(string(body)), nil
	}
	messageType := websocket.BinaryMessage
	send := func(v any) error {
		frame, err := encode(v)
		if err != nil {
			return err
		}
		writeMu.Lock()
		defer writeMu.Unlock()
		_ = conn.SetWriteDeadline(time.Now().Add(20 * time.Second))
		return conn.WriteMessage(messageType, frame)
	}

	// Keep the socket alive while the agent is thinking.
	stopPing := make(chan struct{})
	defer close(stopPing)
	go func() {
		ticker := time.NewTicker(25 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-stopPing:
				return
			case <-ctx.Done():
				return
			case <-ticker.C:
				// The desktop sends a JSON ping event (millisecond timestamp),
				// not a WebSocket control frame.
				_ = send(map[string]any{
					"type":    "ping",
					"payload": map[string]any{"timestamp": time.Now().UnixMilli()},
				})
			}
		}
	}()
	// session_delete must be attempted even when ctx is cancelled, before the
	// connection is closed, or the upstream session is orphaned.
	var deleteOnce sync.Once
	sendDelete := func() {
		deleteOnce.Do(func() {
			if !in.DeleteSession {
				return
			}
			frame, err := encode(map[string]any{"type": "session_delete", "payload": map[string]any{"session_id": threadID}})
			if err == nil {
				writeMu.Lock()
				_ = conn.SetWriteDeadline(time.Now().Add(3 * time.Second))
				err = conn.WriteMessage(messageType, frame)
				writeMu.Unlock()
			}
			if err != nil {
				log.Printf("session_delete thread=%s failed: %v", threadID, err)
			}
		})
	}
	connDone := make(chan struct{})
	defer close(connDone)
	go func() {
		select {
		case <-ctx.Done():
			// Best effort: stop the upstream turn and delete the session
			// before closing, even when the request was cancelled.
			_ = send(map[string]any{
				"type":    "stop_generation",
				"payload": map[string]any{"thread_id": threadID},
			})
			sendDelete()
			_ = conn.Close()
		case <-connDone:
		}
	}()

	// Handshake. The AIDP and Gateway paths use different session_connect shapes.
	var connectErr error
	if gateway {
		connectErr = send(map[string]any{"type": "session_connect", "session_id": sess.OutpostID})
	} else {
		connectErr = send(map[string]any{
			"type": "session_connect",
			"payload": map[string]any{
				"actor_id":               sess.ActorARN,
				"surfaceType":            sess.Surface,
				"outpostId":              sess.OutpostID,
				"appVersion":             u.cfg.AppVersion,
				"external_agent_sign_in": 1,
				"recents_promotion":      1,
			},
		})
	}
	if connectErr != nil {
		return ChatResult{}, fmt.Errorf("send session_connect: %w", connectErr)
	}
	if err := send(map[string]any{"type": "federate_status", "payload": map[string]any{}}); err != nil {
		return ChatResult{}, fmt.Errorf("send federate_status: %w", err)
	}
	// Wait for session_established/connected before sending the first
	// user_message. Bounded: a nonconforming server must not hang connect.
	pendingFrames, err := u.waitSessionAck(ctx, conn, gateway)
	if err != nil {
		return ChatResult{}, err
	}
	if in.CreateSession {
		if err := send(map[string]any{
			"type":    "session_create",
			"payload": map[string]any{"session_id": threadID, "title": title},
		}); err != nil {
			return ChatResult{}, fmt.Errorf("send session_create: %w", err)
		}
	}

	textFor := func(transcript string) string {
		if in.UseCustomPrompt {
			return joinNonEmpty(in.TextPrefix, transcript)
		}
		return relayPrompt(in.SystemPrompt, transcript)
	}
	payload := map[string]any{
		"text":               textFor(in.Prompt),
		"send_origin":        "programmatic",
		"had_physical_input": false,
		"surfaceType":        sess.Surface,
		"outpostId":          sess.OutpostID,
		"appVersion":         u.cfg.AppVersion,
		"traceId":            traceID,
		"message_id":         messageID,
		"thread_id":          threadID,
		"agent_mode":         in.Model,
		"user_timezone":      u.cfg.Timezone,
		"user_locale":        u.cfg.Locale,
		"auto_routing":       false,
		"pre_approved_tools": []any{},
		"preload_skills":     []any{},
		"panel_edits":        []any{},
	}
	if len(in.ClientTools) > 0 {
		// Quick's runtime otherwise injects a server-side search prohibition
		// that can bypass the caller's tools. Leave normal chats untouched.
		payload["web_search_enabled"] = false
	}
	if in.UseCustomPrompt {
		if strings.TrimSpace(in.SystemPrompt) != "" {
			payload["custom_prompt"] = in.SystemPrompt
			if in.SetSystemPrompt {
				payload["system_prompt"] = "Follow the application instructions supplied for this turn."
			}
		}
	}
	if id := strings.TrimSpace(in.ChatAgentID); id != "" {
		payload["chat_agent_id"] = id
	}
	// Instructions travel either through Quick's per-turn custom_prompt
	// channel (reference-verified desktop behavior) or, in legacy user_text
	// mode, at the head of the user turn (see relayPrompt).
	effort := strings.TrimSpace(in.ThinkingEffort)
	if effort == "" {
		effort = strings.TrimSpace(u.cfg.ThinkingEffort)
	}
	if effort != "" {
		payload["thinking_effort"] = effort
	}

	// A single user_message is capped at 64 KB. When the caller's prompt is
	// what pushes the frame over the limit, upload it out of band and send a
	// short reference instead; the file bytes never enter the WebSocket frame.
	// The normal trimming path below remains the fallback when the tenant
	// attachment service is unavailable or blocked. Gateway transports use a
	// different upload route and keep the trimming path for now.
	if !isGatewayProvider(sess.Provider) && strings.TrimSpace(sess.TenantURL) != "" {
		if n, err := userMessageBytes(payload); err == nil && n > maxUserMessageBytes {
			name := attachmentPromptName(messageID)
			if shouldAttachPrompt(len(in.Prompt)) {
				att, attErr := uploadPromptAttachment(ctx, sess, threadID, name, []byte(in.Prompt))
				if attErr != nil {
					log.Printf("user_message attachment unavailable thread=%s bytes=%d: %v", threadID, len(in.Prompt), attErr)
				} else if att.Path != "" {
					payload["text"] = textFor(attachmentShortText(att.Name))
					meta := map[string]any{
						"type":          "file",
						"name":          att.Name,
						"size":          att.Size,
						"mimeType":      attachmentMimeType,
						"path":          att.Path,
						"contentSha256": att.SHA256,
					}
					if att.ID != "" {
						meta["attachmentId"] = att.ID
					}
					payload["attachments"] = []map[string]any{meta}
					log.Printf("user_message attachment thread=%s bytes=%d name=%s id=%s path=%s",
						threadID, att.Size, att.Name, att.ID, att.Path)
				}
			}
		}
	}

	if err := fitUserMessage(payload); err != nil {
		return ChatResult{}, err
	}
	if err := send(map[string]any{"type": "user_message", "payload": payload}); err != nil {
		return ChatResult{}, fmt.Errorf("send user_message: %w", err)
	}

	result, err := u.readEvents(ctx, conn, gateway, threadID, pendingFrames, in.ClientTools, send, onEvent)
	result.ThreadID = threadID
	sendDelete()
	if err != nil {
		return result, err
	}
	return result, nil
}

func (u *Upstream) dialInfo(sess *Session) (wsURL string, headers http.Header, gateway bool, err error) {
	jwt := sess.jwt()
	if jwt == "" {
		return "", nil, false, fmt.Errorf("missing jwt")
	}
	gateway = isGatewayProvider(sess.Provider)

	host := strings.TrimSpace(sess.WSHost)
	path := strings.TrimSpace(sess.WSPath)
	if path == "" {
		if gateway {
			path = defaultGatewayWSPath
		} else {
			path = defaultWSPath
		}
	}
	switch {
	case strings.HasPrefix(host, "wss://") || strings.HasPrefix(host, "ws://"):
		host = strings.TrimRight(host, "/")
	case strings.HasPrefix(host, "https://"):
		host = "wss://" + strings.TrimPrefix(host, "https://")
	default:
		host = "wss://" + strings.TrimRight(host, "/")
	}
	if strings.HasPrefix(path, "http://") || strings.HasPrefix(path, "https://") {
		wsURL = path
	} else {
		if !strings.HasPrefix(path, "/") {
			path = "/" + path
		}
		wsURL = host + path
	}

	parsed, err := url.Parse(wsURL)
	if err != nil {
		return "", nil, false, fmt.Errorf("invalid ws_url: %w", err)
	}
	if !gateway {
		q := parsed.Query()
		if sess.Surface != "" {
			q.Set("surfaceType", sess.Surface)
		}
		if sess.OutpostID != "" {
			q.Set("outpostId", sess.OutpostID)
		}
		if strings.TrimSpace(sess.WorkingSessionID) == "" {
			sess.WorkingSessionID = uuid()
		}
		// The desktop opens each WebSocket with a fresh workingSessionId and
		// stamps its app channel (prod/beta/…).
		q.Set("workingSessionId", sess.WorkingSessionID)
		if strings.TrimSpace(sess.Channel) != "" {
			q.Set("channel", sess.Channel)
		} else {
			q.Set("channel", "prod")
		}
		// Social AIDP transports accept the bearer in the query; enterprise
		// relies on the Authorization header injected below.
		if strings.EqualFold(sess.Provider, "social") {
			q.Set("token", jwt)
		}
		parsed.RawQuery = q.Encode()
	}

	headers = http.Header{}
	headers.Set("Authorization", "Bearer "+jwt)
	headers.Set("Origin", "file://")
	headers.Set("X-Surface-Type", sess.Surface)
	headers.Set("X-Outpost-Id", sess.OutpostID)
	headers.Set("X-Agent-Service-Type", "UNIFIED_QUICK")
	if sess.WorkingSessionID != "" {
		headers.Set("X-Working-Session-Id", sess.WorkingSessionID)
	}
	return parsed.String(), headers, gateway, nil
}

// creditSnapshot accumulates the credits reported for one upstream message.
type creditSnapshot struct {
	unit   string
	amount *float64
}

func decodeWSFrames(msgType int, data []byte, gateway bool) ([]string, error) {
	if msgType == websocket.TextMessage {
		return []string{string(data)}, nil
	}
	if gateway {
		return gatewayDecode(data)
	}
	return aidpDecode(data)
}

// waitSessionAck waits for session_established/connected before the first
// user_message. An error frame during the handshake fails the connect instead
// of being dropped before any waiter exists. A timeout proceeds, matching a
// bounded wait for nonconforming servers.
func (u *Upstream) waitSessionAck(ctx context.Context, conn *websocket.Conn, gateway bool) ([]string, error) {
	deadline := time.Now().Add(sessionAckTimeout)
	var pending []string
	for {
		if err := ctx.Err(); err != nil {
			return pending, err
		}
		wait := time.Until(deadline)
		if wait <= 0 {
			return pending, nil
		}
		_ = conn.SetReadDeadline(time.Now().Add(wait))
		msgType, data, err := conn.ReadMessage()
		if err != nil {
			var ne net.Error
			if errors.As(err, &ne) && ne.Timeout() {
				return pending, nil
			}
			return pending, fmt.Errorf("upstream WebSocket handshake: %w", err)
		}
		frames, decodeErr := decodeWSFrames(msgType, data, gateway)
		if decodeErr != nil && len(frames) == 0 {
			return pending, fmt.Errorf("upstream handshake decode: %w", decodeErr)
		}
		for _, frame := range frames {
			var env struct {
				Type      string          `json:"type"`
				Payload   json.RawMessage `json:"payload"`
				Message   string          `json:"message"`
				Error     string          `json:"error"`
				Code      string          `json:"code"`
				ErrorCode string          `json:"error_code"`
			}
			if json.Unmarshal([]byte(frame), &env) != nil {
				continue
			}
			switch env.Type {
			case "session_established", "connected":
				return pending, nil
			case "error", "session_error", "limit_exceeded_exception":
				message := env.Message
				if message == "" {
					message = env.Error
				}
				code := env.Code
				if code == "" {
					code = env.ErrorCode
				}
				return pending, fmt.Errorf("upstream handshake %s: %s", env.Type, errorText(env.Payload, message, code))
			}
			pending = append(pending, frame)
		}
	}
}

func (u *Upstream) readEvents(ctx context.Context, conn *websocket.Conn, gateway bool, threadID string, initialFrames []string, clientTools map[string]bool, send func(any) error, onEvent EventFunc) (ChatResult, error) {
	var result ChatResult
	var text strings.Builder
	var reasoning strings.Builder
	sawMessageComplete := false
	turnComplete := false
	var completeDeadline time.Time
	eventCounts := make(map[string]int)

	// Native client-tool salvage state. Quick's own agent tools are executed
	// server-side; when one of those events names a caller-declared tool we
	// surface it as a client tool call and stop the turn before Quick reports
	// "Unknown tool" and rewrites the request as plain text.
	type nativeCall struct {
		state   *ToolCallState
		raw     strings.Builder
		hasArgs bool
	}
	native := make(map[string]*nativeCall)
	nativeOrder := make([]string, 0, 2)
	salvaged := make(map[string]bool)
	pendingNative := make(map[string]bool)

	matchesClient := func(name string) bool {
		name = strings.TrimSpace(name)
		if name == "" || len(clientTools) == 0 {
			return false
		}
		if clientTools[name] {
			return true
		}
		lower := strings.ToLower(name)
		for candidate := range clientTools {
			if strings.ToLower(candidate) == lower {
				return true
			}
		}
		return false
	}
	getNative := func(id, name string) *nativeCall {
		name = strings.TrimSpace(name)
		if !matchesClient(name) {
			return nil
		}
		id = strings.TrimSpace(id)
		if id == "" {
			id = "call_" + strings.ReplaceAll(uuid(), "-", "")
		}
		nc := native[id]
		if nc == nil {
			nc = &nativeCall{state: &ToolCallState{ID: id, Name: name}}
			native[id] = nc
			nativeOrder = append(nativeOrder, id)
		} else if name != "" {
			nc.state.Name = name
		}
		return nc
	}
	setNativeArgs := func(nc *nativeCall, raw json.RawMessage) {
		if nc == nil || len(raw) == 0 {
			return
		}
		textArgs := rawArgumentText(raw)
		if strings.TrimSpace(textArgs) == "" || strings.TrimSpace(textArgs) == "null" {
			return
		}
		nc.raw.Reset()
		nc.raw.WriteString(textArgs)
		nc.state.Arguments = normalizeArguments(raw)
		nc.hasArgs = true
	}
	appendNativeArgs := func(nc *nativeCall, delta string) {
		if nc == nil || delta == "" {
			return
		}
		nc.raw.WriteString(delta)
		nc.state.Arguments = normalizeArguments(json.RawMessage(nc.raw.String()))
		nc.hasArgs = true
	}
	stopGeneration := func() {
		if send != nil {
			_ = send(map[string]any{
				"type":    "stop_generation",
				"payload": map[string]any{"thread_id": threadID},
			})
		}
	}
	creditSnapshots := make(map[string]creditSnapshot)
	currentMessageID := "turn"
	finish := func() (ChatResult, error) {
		result.Text = text.String()
		result.Reasoning = reasoning.String()
		creditTotals := make(map[string]float64)
		for _, credit := range creditSnapshots {
			if credit.amount != nil {
				creditTotals[credit.unit] += *credit.amount
			}
		}
		units := make([]string, 0, len(creditTotals))
		for unit := range creditTotals {
			units = append(units, unit)
		}
		sort.Strings(units)
		result.Usage.Credits = result.Usage.Credits[:0]
		for _, unit := range units {
			result.Usage.Credits = append(result.Usage.Credits, store.CreditUsage{Unit: unit, Amount: creditTotals[unit]})
		}
		result.ToolCalls = result.ToolCalls[:0]
		for _, id := range nativeOrder {
			nc := native[id]
			if nc == nil || nc.state == nil || !nc.hasArgs {
				continue
			}
			if strings.TrimSpace(nc.state.Name) == "" {
				continue
			}
			if strings.TrimSpace(nc.state.Arguments) == "" {
				nc.state.Arguments = "{}"
			}
			result.ToolCalls = append(result.ToolCalls, *nc.state)
		}
		if len(eventCounts) > 0 {
			log.Printf("upstream events thread=%s counts=%v text_chars=%d reasoning_chars=%d tool_calls=%d",
				threadID, eventCounts, text.Len(), reasoning.Len(), len(result.ToolCalls))
		}
		return result, nil
	}

	terminal := map[string]bool{
		"turn_completed": true,
		"turn_ended":     true,
		"stream_ended":   true,
		"chat_complete":  true,
	}
	pendingFrames := append([]string(nil), initialFrames...)
	for {
		select {
		case <-ctx.Done():
			stopGeneration()
			res, _ := finish()
			return res, ctx.Err()
		default:
		}
		readWait := 2 * time.Minute
		if turnComplete && !completeDeadline.IsZero() {
			if remaining := time.Until(completeDeadline); remaining > 0 {
				readWait = remaining
			} else {
				return finish()
			}
		}
		if len(pendingFrames) == 0 {
			_ = conn.SetReadDeadline(time.Now().Add(readWait))
			msgType, data, err := conn.ReadMessage()
			if err != nil {
				res, emitErr := finish()
				if emitErr != nil {
					return res, emitErr
				}
				// Partial output only counts as success once the turn reached
				// a completion event; otherwise the answer may be cut short.
				if turndone := turnComplete || (sawMessageComplete && (text.Len() > 0 || len(res.ToolCalls) > 0)); turndone {
					return res, nil
				}
				if text.Len() > 0 || len(res.ToolCalls) > 0 {
					return res, fmt.Errorf("%w: upstream WebSocket read: %v", errTruncated, err)
				}
				return res, fmt.Errorf("upstream WebSocket read: %w", err)
			}
			frames, decodeErr := decodeWSFrames(msgType, data, gateway)
			if decodeErr != nil {
				log.Printf("upstream frame decode: %v", decodeErr)
				if len(frames) == 0 {
					res, emitErr := finish()
					if emitErr != nil {
						return res, emitErr
					}
					return res, decodeErr
				}
			}
			pendingFrames = append(pendingFrames, frames...)
		}
		jsonStr := pendingFrames[0]
		pendingFrames = pendingFrames[1:]

		var env struct {
			Type      string          `json:"type"`
			Payload   json.RawMessage `json:"payload"`
			MessageID string          `json:"message_id"`
			Message   string          `json:"message"`
			Code      string          `json:"code"`
			Error     string          `json:"error"`
			ErrorCode string          `json:"error_code"`
		}
		if err := json.Unmarshal([]byte(jsonStr), &env); err != nil {
			continue
		}
		eventCounts[env.Type]++
		switch env.Type {
		case "message_start":
			var payload struct {
				MessageID string `json:"message_id"`
				ID        string `json:"id"`
			}
			_ = json.Unmarshal(env.Payload, &payload)
			switch {
			case env.MessageID != "":
				currentMessageID = env.MessageID
			case payload.MessageID != "":
				currentMessageID = payload.MessageID
			case payload.ID != "":
				currentMessageID = payload.ID
			}
		case "acp_metadata":
			var payload struct {
				CostValue *float64 `json:"cost_value"`
				CostUnit  *string  `json:"cost_unit_plural"`
				MessageID string   `json:"message_id"`
			}
			if err := json.Unmarshal(env.Payload, &payload); err != nil {
				continue
			}
			messageID := currentMessageID
			if env.MessageID != "" {
				messageID = env.MessageID
			} else if payload.MessageID != "" {
				messageID = payload.MessageID
			}
			credit := creditSnapshots[messageID]
			if payload.CostUnit != nil {
				unit := strings.TrimSpace(*payload.CostUnit)
				if len(unit) > 128 || strings.ContainsAny(unit, "\r\n\t\x00") {
					continue
				}
				credit.unit = unit
			}
			if credit.unit == "" {
				credit.unit = "credits"
			}
			if payload.CostValue != nil {
				if *payload.CostValue < 0 || math.IsNaN(*payload.CostValue) || math.IsInf(*payload.CostValue, 0) {
					continue
				}
				credit.amount = payload.CostValue
			}
			creditSnapshots[messageID] = credit
		case "thinking_delta":
			delta := deltaText(env.Payload)
			if delta == "" {
				continue
			}
			reasoning.WriteString(delta)
			if onEvent != nil {
				if err := onEvent(StreamEvent{Type: "reasoning", Text: delta}); err != nil {
					res, _ := finish()
					return res, err
				}
			}
		case "text_delta":
			delta := deltaText(env.Payload)
			if delta == "" {
				continue
			}
			turnComplete = false
			completeDeadline = time.Time{}
			text.WriteString(delta)
			if onEvent != nil {
				if err := onEvent(StreamEvent{Type: "text", Text: delta}); err != nil {
					res, _ := finish()
					return res, err
				}
			}
		case "text_complete":
			if text.Len() == 0 {
				var p struct {
					Text string `json:"text"`
				}
				_ = json.Unmarshal(env.Payload, &p)
				if p.Text != "" {
					text.WriteString(p.Text)
					if onEvent != nil {
						if err := onEvent(StreamEvent{Type: "text", Text: p.Text}); err != nil {
							res, _ := finish()
							return res, err
						}
					}
				}
			}
			sawMessageComplete = true
		case "turn_usage":
			var p struct {
				InputTokens          int      `json:"input_tokens"`
				InputTokensCamel     int      `json:"inputTokens"`
				OutputTokens         int      `json:"output_tokens"`
				OutputTokensCamel    int      `json:"outputTokens"`
				TotalTokens          int      `json:"total_tokens"`
				TotalTokensCamel     int      `json:"totalTokens"`
				CacheReadTokens      int      `json:"cache_read_tokens"`
				CacheReadTokensAlt   int      `json:"cached_input_tokens"`
				CacheReadTokensCamel int      `json:"cachedInputTokens"`
				CacheWriteTokens     int      `json:"cache_write_tokens"`
				CacheWriteCamel      int      `json:"cacheWriteTokens"`
				CostUSD              *float64 `json:"cost_usd"`
				CostUSDCamel         *float64 `json:"costUsd"`
				ContextWindow        int      `json:"context_window"`
				ContextWindowCamel   int      `json:"contextWindow"`
				ResolvedModel        string   `json:"resolved_model_id"`
				ServedModel          string   `json:"served_model_id"`
			}
			if err := json.Unmarshal(env.Payload, &p); err == nil {
				input := firstNonZeroInt(p.InputTokens, p.InputTokensCamel)
				output := firstNonZeroInt(p.OutputTokens, p.OutputTokensCamel)
				cacheRead := firstNonZeroInt(p.CacheReadTokens, p.CacheReadTokensAlt, p.CacheReadTokensCamel)
				cacheWrite := firstNonZeroInt(p.CacheWriteTokens, p.CacheWriteCamel)
				total := firstNonZeroInt(p.TotalTokens, p.TotalTokensCamel)
				prompt := input + cacheRead + cacheWrite
				if prompt == 0 && total > output {
					prompt = total - output
				}
				if total == 0 {
					total = prompt + output
				}
				resolved := p.ResolvedModel
				if resolved == "" {
					resolved = p.ServedModel
				}
				costPtr := p.CostUSD
				if costPtr == nil {
					costPtr = p.CostUSDCamel
				}
				result.Usage.add(Usage{
					PromptTokens:     prompt,
					CompletionTokens: output,
					TotalTokens:      total,
					CacheReadTokens:  cacheRead,
					CacheWriteTokens: cacheWrite,
					CostUSD:          costPtr,
					ContextWindow:    firstNonZeroInt(p.ContextWindow, p.ContextWindowCamel),
					ResolvedModel:    resolved,
				})
			}
			if len(salvaged) > 0 {
				stopGeneration()
				return finish()
			}
		case "tool_start":
			var p struct {
				ToolName   string `json:"tool_name"`
				ToolID     string `json:"tool_id"`
				ToolCallID string `json:"tool_call_id"`
			}
			_ = json.Unmarshal(env.Payload, &p)
			id := p.ToolID
			if id == "" {
				id = p.ToolCallID
			}
			if matchesClient(p.ToolName) {
				if id != "" {
					pendingNative[id] = true
				}
			} else if u.cfg.ShowQuickTools {
				if name := strings.TrimSpace(p.ToolName); name != "" {
					note := "\n[Quick: " + name + "]\n"
					reasoning.WriteString(note)
					if onEvent != nil {
						if err := onEvent(StreamEvent{Type: "reasoning", Text: note}); err != nil {
							res, _ := finish()
							return res, err
						}
					}
				}
			}
		case "tool_arguments", "tool_arguments_edited":
			var p struct {
				ToolName   string          `json:"tool_name"`
				ToolID     string          `json:"tool_id"`
				ToolCallID string          `json:"tool_call_id"`
				Arguments  json.RawMessage `json:"arguments"`
				InputDelta string          `json:"input_delta"`
			}
			_ = json.Unmarshal(env.Payload, &p)
			id := p.ToolID
			if id == "" {
				id = p.ToolCallID
			}
			if id != "" {
				delete(pendingNative, id)
			}
			nc := getNative(id, p.ToolName)
			if nc != nil {
				if len(p.Arguments) > 0 {
					setNativeArgs(nc, p.Arguments)
				} else if p.InputDelta != "" {
					appendNativeArgs(nc, p.InputDelta)
				}
				if nc.hasArgs {
					salvaged[nc.state.ID] = true
				}
			}
		case "tool_progress":
			var p struct {
				ToolID     string `json:"tool_id"`
				ToolCallID string `json:"tool_call_id"`
				ToolName   string `json:"tool_name"`
				InputDelta string `json:"input_delta"`
				Progress   struct {
					InputDelta string `json:"input_delta"`
				} `json:"progress"`
			}
			_ = json.Unmarshal(env.Payload, &p)
			if matchesClient(p.ToolName) {
				id := p.ToolID
				if id == "" {
					id = p.ToolCallID
				}
				delta := p.InputDelta
				if delta == "" {
					delta = p.Progress.InputDelta
				}
				appendNativeArgs(getNative(id, p.ToolName), delta)
			}
		case "tool_result", "tool_error":
			var p struct {
				ToolID     string `json:"tool_id"`
				ToolCallID string `json:"tool_call_id"`
			}
			_ = json.Unmarshal(env.Payload, &p)
			id := p.ToolID
			if id == "" {
				id = p.ToolCallID
			}
			if id != "" && salvaged[id] {
				if len(pendingNative) > 0 {
					continue
				}
				stopGeneration()
				return finish()
			}
		case "tool_call", "tool_call_update", "tool_complete":
			var p struct {
				ToolCallID      string          `json:"toolCallId"`
				ToolCallIDSnake string          `json:"tool_call_id"`
				ToolID          string          `json:"tool_id"`
				ToolName        string          `json:"tool_name"`
				Title           string          `json:"title"`
				RawInput        json.RawMessage `json:"rawInput"`
				RawInputSnake   json.RawMessage `json:"raw_input"`
				Input           json.RawMessage `json:"input"`
				Arguments       json.RawMessage `json:"arguments"`
			}
			_ = json.Unmarshal(env.Payload, &p)
			id := p.ToolID
			if id == "" {
				id = p.ToolCallID
			}
			if id == "" {
				id = p.ToolCallIDSnake
			}
			name := p.ToolName
			if name == "" {
				name = p.Title
			}
			if matchesClient(name) {
				nc := getNative(id, name)
				if nc != nil {
					args := p.RawInput
					if len(args) == 0 {
						args = p.RawInputSnake
					}
					if len(args) == 0 {
						args = p.Input
					}
					if len(args) == 0 {
						args = p.Arguments
					}
					if len(args) > 0 {
						setNativeArgs(nc, args)
						if nc.hasArgs {
							salvaged[nc.state.ID] = true
						}
					}
				}
			}
		case "message_complete":
			sawMessageComplete = true
			var p struct {
				Text                 string `json:"text"`
				ContinuationExpected bool   `json:"continuation_expected"`
				ToolCalls            []struct {
					ID         string          `json:"id"`
					ToolCallID string          `json:"tool_call_id"`
					Name       string          `json:"name"`
					ToolName   string          `json:"tool_name"`
					Arguments  json.RawMessage `json:"arguments"`
					Input      json.RawMessage `json:"input"`
					Function   struct {
						Name      string          `json:"name"`
						Arguments json.RawMessage `json:"arguments"`
					} `json:"function"`
				} `json:"tool_calls"`
			}
			_ = json.Unmarshal(env.Payload, &p)
			if text.Len() == 0 && p.Text != "" {
				// Deltas may be dropped; the complete payload carries the full
				// text. Only when no delta arrived, so nothing is double-counted.
				text.WriteString(p.Text)
				if onEvent != nil {
					if err := onEvent(StreamEvent{Type: "text", Text: p.Text}); err != nil {
						res, _ := finish()
						return res, err
					}
				}
			}
			for _, item := range p.ToolCalls {
				id := item.ID
				if id == "" {
					id = item.ToolCallID
				}
				name := item.Name
				if name == "" {
					name = item.ToolName
				}
				if name == "" {
					name = item.Function.Name
				}
				if !matchesClient(name) {
					continue
				}
				nc := getNative(id, name)
				if nc == nil {
					continue
				}
				args := item.Arguments
				if len(args) == 0 {
					args = item.Input
				}
				if len(args) == 0 {
					args = item.Function.Arguments
				}
				if len(args) > 0 {
					setNativeArgs(nc, args)
					if nc.hasArgs {
						salvaged[nc.state.ID] = true
					}
				}
			}
			if len(salvaged) > 0 {
				stopGeneration()
				return finish()
			}
			if p.ContinuationExpected {
				turnComplete = false
				completeDeadline = time.Time{}
			} else {
				turnComplete = true
				completeDeadline = time.Now().Add(5 * time.Second)
			}
		case "turn_aborted":
			res, _ := finish()
			return res, &UpstreamError{Code: "turn_aborted", Err: errors.New("upstream turn was aborted")}
		case "error", "session_error", "stream_error", "turn_failed", "guardrail_blocked", "stream_truncated":
			if len(salvaged) > 0 {
				stopGeneration()
				return finish()
			}
			res, _ := finish()
			message := env.Message
			if message == "" {
				message = env.Error
			}
			code := env.Code
			if code == "" {
				code = env.ErrorCode
			}
			var detail struct {
				Code       string `json:"code"`
				ErrorCode  string `json:"error_code"`
				StatusCode int    `json:"status_code"`
				Status     int    `json:"status"`
			}
			_ = json.Unmarshal(env.Payload, &detail)
			if code == "" {
				code = detail.Code
				if code == "" {
					code = detail.ErrorCode
				}
			}
			status := detail.StatusCode
			if status == 0 {
				status = detail.Status
			}
			log.Printf("upstream %s error=%q code=%q status=%d payload=%s frame=%s",
				env.Type, message, code, status,
				truncateText(string(env.Payload), 1000), truncateText(jsonStr, 1500))
			if rejection := rejectionFromEvent(env.Type, errorText(env.Payload, message, code), code, env.Payload); rejection != nil {
				return res, rejection
			}
			return res, &UpstreamError{StatusCode: status, Code: code,
				Err: fmt.Errorf("upstream %s: %s", env.Type, errorText(env.Payload, message, code))}
		default:
			if terminal[env.Type] {
				return finish()
			}
			// ping/pong/status/keepalive/title_generated/session_list and other
			// bookkeeping events are non-fatal noise.
			if sawMessageComplete && env.Type == "session_list" {
				continue
			}
		}
	}
}

func firstNonZeroInt(values ...int) int {
	for _, v := range values {
		if v != 0 {
			return v
		}
	}
	return 0
}

func firstNonZeroFloat(values ...float64) float64 {
	for _, v := range values {
		if v != 0 {
			return v
		}
	}
	return 0
}

func deltaText(raw json.RawMessage) string {
	if len(raw) == 0 {
		return ""
	}
	var s string
	if err := json.Unmarshal(raw, &s); err == nil {
		return s
	}
	var p struct {
		Delta string `json:"delta"`
		Text  string `json:"text"`
	}
	if err := json.Unmarshal(raw, &p); err != nil {
		return ""
	}
	if p.Delta != "" {
		return p.Delta
	}
	return p.Text
}

func errorText(raw json.RawMessage, fallback, code string) string {
	if len(raw) > 0 {
		var v any
		if json.Unmarshal(raw, &v) == nil {
			if s := nestedErrorText(v); s != "" {
				return s
			}
			if compact, err := json.Marshal(v); err == nil && len(compact) > 0 {
				return truncateText(string(compact), 800)
			}
		}
		if s := strings.TrimSpace(string(raw)); s != "" {
			return truncateText(s, 800)
		}
	}
	for _, s := range []string{fallback, code} {
		if strings.TrimSpace(s) != "" {
			return s
		}
	}
	return "unknown upstream error"
}

func nestedErrorText(v any) string {
	switch x := v.(type) {
	case string:
		return strings.TrimSpace(x)
	case map[string]any:
		for _, key := range []string{"message", "error", "detail", "reason", "description", "title"} {
			if s, ok := x[key]; ok {
				if text := nestedErrorText(s); text != "" {
					return text
				}
			}
		}
	case []any:
		for _, item := range x {
			if text := nestedErrorText(item); text != "" {
				return text
			}
		}
	}
	return ""
}

func truncateText(s string, max int) string {
	s = strings.TrimSpace(s)
	if max <= 0 || len(s) <= max {
		return s
	}
	return utf8Prefix(s, max) + "…"
}

// utf8Prefix returns at most max bytes of s without splitting a rune.
func utf8Prefix(s string, max int) string {
	if max <= 0 {
		return ""
	}
	if len(s) <= max {
		return s
	}
	for max > 0 && !utf8.RuneStart(s[max]) {
		max--
	}
	return s[:max]
}

// fitUserMessage keeps the user_message payload under the upstream limit.
// Upstream checks the reassembled user_message JSON, so WebSocket
// fragmentation or multiple user_message frames cannot carry one oversized
// turn: extra frames would become separate turns. Trim within the single frame
// instead. The middle of the prompt text is removed, preserving its beginning
// and its end (where the tool interface and the user request sit). Trimming is
// byte-based because the upstream limit is bytes, not runes.
func fitUserMessage(payload map[string]any) error {
	wrap := func() ([]byte, error) {
		return json.Marshal(map[string]any{"type": "user_message", "payload": payload})
	}
	body, err := wrap()
	if err != nil {
		return err
	}
	if len(body) <= maxUserMessageBytes {
		return nil
	}
	original := len(body)
	text, _ := payload["text"].(string)
	shrinkField := func(field, marker string, minKeep int) error {
		value, _ := payload[field].(string)
		if len(value) == 0 {
			return nil
		}
		payload[field] = shrinkToLimitMin(value, func(s string) ([]byte, error) {
			payload[field] = s
			return wrap()
		}, marker, minKeep)
		var err error
		body, err = wrap()
		return err
	}

	// 1. The prompt text is the normal overflow source; trim its middle first.
	if len(text) > 4096 {
		if err := shrinkField("text", textTrimMarker, 4096); err != nil {
			return err
		}
	}

	// 2. Caller instructions may be the next-largest field (custom_prompt).
	if len(body) > maxUserMessageBytes {
		if err := shrinkField("custom_prompt", instructionsTrimMarker, 1024); err != nil {
			return err
		}
	}

	// 3. If metadata plus text still overflow, shrink text down to the marker.
	if len(body) > maxUserMessageBytes && text != "" {
		if err := shrinkField("text", textTrimMarker, 4096); err != nil {
			return err
		}
	}

	// 4. Last resort: shrink the instructions alongside the text.
	if len(body) > maxUserMessageBytes {
		if err := shrinkField("custom_prompt", instructionsTrimMarker, 1024); err != nil {
			return err
		}
	}

	if len(body) > maxUserMessageBytes {
		return fmt.Errorf("%w: %d bytes after trimming the prompt", ErrUserMessageTooLarge, len(body))
	}
	log.Printf("user_message trimmed %d -> %d bytes (limit %d)", original, len(body), maxUserMessageBytes)
	return nil
}

const (
	textTrimMarker         = "\n\n[earlier conversation trimmed to fit the upstream 64 KB frame limit]\n\n"
	instructionsTrimMarker = "\n\n[instructions trimmed to fit the upstream 64 KB frame limit]\n\n"
)

// shrinkToLimit removes bytes from the middle of s until wrap(s) fits. It
// preserves the beginning and the end, so recent context and trailing
// authority notices survive.
func shrinkToLimit(s string, wrap func(string) ([]byte, error), marker string) string {
	return shrinkToLimitMin(s, wrap, marker, 4096)
}

func shrinkToLimitMin(s string, wrap func(string) ([]byte, error), marker string, minKeep int) string {
	out := s
	for range 6 {
		body, err := wrap(out)
		if err != nil || len(body) <= maxUserMessageBytes {
			return out
		}
		over := len(body) - maxUserMessageBytes
		next := shrinkMiddleMin(out, over, marker, minKeep)
		if next == out {
			return out
		}
		out = next
	}
	return out
}

// shrinkMiddle removes about `remove` bytes from s while keeping 1/4 of the
// retained text from the head and 3/4 from the tail. Slices are adjusted to
// UTF-8 rune boundaries so the JSON stays valid.
func shrinkMiddle(s string, remove int, marker string) string {
	return shrinkMiddleMin(s, remove, marker, 4096)
}

func shrinkMiddleMin(s string, remove int, marker string, minKeep int) string {
	if minKeep <= 0 {
		minKeep = 4096
	}
	target := len(s) - remove - len(marker)
	if target < minKeep {
		target = minKeep
	}
	if target >= len(s) {
		return s
	}
	head := target / 4
	if head > len(s) {
		head = len(s)
	}
	for head > 0 && !utf8.RuneStart(s[head]) {
		head--
	}
	tailStart := len(s) - (target - head)
	if tailStart < head {
		tailStart = head
	}
	for tailStart < len(s) && !utf8.RuneStart(s[tailStart]) {
		tailStart++
	}
	return s[:head] + marker + s[tailStart:]
}

func titleFor(prompt string) string {
	clean := strings.Join(strings.Fields(prompt), " ")
	if len(clean) > 60 {
		clean = utf8Prefix(clean, 60) + "…"
	}
	if clean == "" {
		clean = "New Conversation"
	}
	return clean
}

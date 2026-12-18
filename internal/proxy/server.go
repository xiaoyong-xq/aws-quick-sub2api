package proxy

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"quickwork-openai/internal/accounts"
	"quickwork-openai/internal/config"
	"quickwork-openai/internal/netproxy"
	"quickwork-openai/internal/store"
)

type Server struct {
	cfg      *config.Config
	accounts *accounts.Manager
	tokens   atomic.Pointer[APIKeyAuth]
	upstream *Upstream
	sessions *conversationStore
	records  chatRecorder

	// adminHandler, when set by MountAdmin, is served under adminPrefix on the
	// same listener as the OpenAI-compatible API.
	adminHandler http.Handler
	adminPrefix  string
}

func NewServer(cfg *config.Config, mgr *accounts.Manager) *Server {
	s := &Server{
		cfg:      cfg,
		accounts: mgr,
		upstream: NewUpstream(cfg),
		sessions: newConversationStore(cfg.SessionTTL.Duration(), 256),
	}
	s.tokens.Store(NewAPIKeyAuth(cfg.APIKeys))
	return s
}

// SetAPIKeys replaces the accepted /v1 credentials without a restart.
func (s *Server) SetAPIKeys(keys []string) {
	s.tokens.Store(NewAPIKeyAuth(keys))
}

// APIKeys returns the accepted /v1 credentials.
func (s *Server) APIKeys() []string {
	return s.tokens.Load().Keys()
}

// APIKeyCount reports how many /v1 credentials are configured.
func (s *Server) APIKeyCount() int {
	return s.tokens.Load().Count()
}

func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", s.handleHealth)
	mux.HandleFunc("/v1/models", s.handleModels)
	mux.HandleFunc("/v1/chat/completions", s.handleChat)
	mux.HandleFunc("/v1/responses", s.handleResponses)
	mux.HandleFunc("/v1/messages", s.handleMessages)
	mux.HandleFunc("/v1/messages/count_tokens", s.handleCountTokens)
	if s.adminHandler != nil {
		prefix := s.adminPrefix
		if prefix == "" {
			prefix = "/admin/"
		}
		trimmed := strings.TrimSuffix(prefix, "/")
		mux.Handle(trimmed, http.RedirectHandler(prefix, http.StatusTemporaryRedirect))
		mux.Handle(prefix, s.adminHandler)
	}
	return s.withCORS(mux)
}

// MountAdmin serves h under prefix on the proxy's own listener, so the
// management UI and the API share an address. It must be called before
// Handler.
func (s *Server) MountAdmin(prefix string, h http.Handler) {
	if prefix == "" {
		prefix = "/admin/"
	}
	if !strings.HasSuffix(prefix, "/") {
		prefix += "/"
	}
	s.adminPrefix = prefix
	s.adminHandler = h
}

// ChatHandler exposes the chat endpoint for the management UI playground,
// which reuses the full upstream path in-process.
func (s *Server) ChatHandler() http.Handler { return http.HandlerFunc(s.handleChat) }

// ChatRecords returns up to limit finished requests, newest first.
func (s *Server) ChatRecords(limit int) []ChatRecord { return s.records.list(limit) }

// ChatStats aggregates the requests currently held in memory.
func (s *Server) ChatStats() ChatStats { return s.records.stats() }

func (s *Server) withCORS(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// The management interface is same-origin only: a wildcard CORS
		// header would let any page on the internet drive it with cookies.
		if strings.HasPrefix(r.URL.Path, "/admin") {
			next.ServeHTTP(w, r)
			return
		}
		w.Header().Set("Access-Control-Allow-Origin", "*")
		w.Header().Set("Access-Control-Allow-Headers", "Authorization, Content-Type, X-Api-Key, X-Thread-Id, X-Conversation-Id")
		w.Header().Set("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		next.ServeHTTP(w, r)
	})
}

func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{"status": "ok", "service": "quickwork-openai"})
}

func (s *Server) handleModels(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeOpenAIError(w, http.StatusMethodNotAllowed, "method_not_allowed", "GET required")
		return
	}
	if !s.tokens.Load().Allowed(r) {
		writeOpenAIError(w, http.StatusUnauthorized, "invalid_api_key", "invalid proxy API key")
		return
	}
	created := time.Now().Unix()
	data := make([]map[string]any, 0, len(s.cfg.Models))
	for _, id := range s.cfg.Models {
		data = append(data, map[string]any{
			"id":       id,
			"object":   "model",
			"created":  created,
			"owned_by": "quickwork",
		})
	}
	writeJSON(w, http.StatusOK, map[string]any{"object": "list", "data": data})
}

// readAPIRequest performs the checks shared by every OpenAI-style endpoint and
// returns the request body. Errors are written in the caller's dialect.
func (s *Server) readAPIRequest(w http.ResponseWriter, r *http.Request, flavor wireFlavor) ([]byte, bool) {
	if r.Method != http.MethodPost {
		writeFlavorError(w, flavor, http.StatusMethodNotAllowed, "method_not_allowed", "POST required")
		return nil, false
	}
	if !s.tokens.Load().Allowed(r) && !adminAuthenticated(r) {
		writeFlavorError(w, flavor, http.StatusUnauthorized, "invalid_api_key", "invalid proxy API key")
		return nil, false
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 8<<20))
	if err != nil {
		var tooBig *http.MaxBytesError
		if errors.As(err, &tooBig) {
			writeFlavorError(w, flavor, http.StatusRequestEntityTooLarge, "request_too_large", "request body exceeds the size limit")
			return nil, false
		}
		writeFlavorError(w, flavor, http.StatusBadRequest, "invalid_request_error", "could not read request body: "+err.Error())
		return nil, false
	}
	if len(bytes.TrimSpace(body)) == 0 {
		writeFlavorError(w, flavor, http.StatusBadRequest, "invalid_request_error", "request body is empty")
		return nil, false
	}
	return body, true
}

// decodeChatBody parses an OpenAI chat completions body.
func decodeChatBody(body []byte) (*ChatRequest, error) {
	var req ChatRequest
	if err := json.Unmarshal(body, &req); err != nil {
		return nil, err
	}
	return &req, nil
}

// handleChat serves POST /v1/chat/completions.
func (s *Server) handleChat(w http.ResponseWriter, r *http.Request) {
	body, ok := s.readAPIRequest(w, r, wireChat)
	if !ok {
		return
	}
	req, err := decodeChatBody(body)
	if err != nil {
		writeFlavorError(w, wireChat, http.StatusBadRequest, "invalid_request_error", "invalid JSON body: "+err.Error())
		return
	}
	if req.N > 1 {
		writeFlavorError(w, wireChat, http.StatusBadRequest, "invalid_request_error", "n > 1 is not supported")
		return
	}
	s.serveChat(w, r, wireChat, req)
}

// handleResponses serves POST /v1/responses (OpenAI Responses API).
func (s *Server) handleResponses(w http.ResponseWriter, r *http.Request) {
	body, ok := s.readAPIRequest(w, r, wireResponses)
	if !ok {
		return
	}
	req, err := chatFromResponses(body)
	if err != nil {
		writeFlavorError(w, wireResponses, http.StatusBadRequest, "invalid_request_error", err.Error())
		return
	}
	s.serveChat(w, r, wireResponses, req)
}

// handleMessages serves POST /v1/messages (Anthropic Messages API).
func (s *Server) handleMessages(w http.ResponseWriter, r *http.Request) {
	body, ok := s.readAPIRequest(w, r, wireAnthropic)
	if !ok {
		return
	}
	req, err := chatFromAnthropic(body)
	if err != nil {
		writeFlavorError(w, wireAnthropic, http.StatusBadRequest, "invalid_request_error", err.Error())
		return
	}
	s.serveChat(w, r, wireAnthropic, req)
}

// handleCountTokens serves POST /v1/messages/count_tokens. Anthropic clients
// call it before large requests; the figure is an estimate because the
// upstream does not expose a tokenizer.
func (s *Server) handleCountTokens(w http.ResponseWriter, r *http.Request) {
	body, ok := s.readAPIRequest(w, r, wireAnthropic)
	if !ok {
		return
	}
	req, err := chatFromAnthropic(body)
	if err != nil {
		writeFlavorError(w, wireAnthropic, http.StatusBadRequest, "invalid_request_error", err.Error())
		return
	}
	prompt, err := formatPrompt(req.Messages)
	if err != nil {
		writeFlavorError(w, wireAnthropic, http.StatusBadRequest, "invalid_request_error", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"input_tokens": estimateTokens(prompt)})
}

// serveChat runs one chat request through the upstream pipeline and renders the
// answer in the dialect selected by flavor.
func (s *Server) serveChat(w http.ResponseWriter, r *http.Request, flavor wireFlavor, req *ChatRequest) {
	bridge := newToolBridge(req, s.cfg.ToolConvention)
	callerHasInstructions := hasCallerInstructions(req.Messages)
	baseInstructions := ""
	if callerHasInstructions {
		baseInstructions = systemPrompt(req.Messages)
	} else if bridge.Active {
		baseInstructions = upstreamPromptOverride
	}
	legacyInstructionsFor := func(toolPrompt string) string {
		if !callerHasInstructions && toolPrompt == "" {
			return ""
		}
		return systemPrompt(req.Messages, toolPrompt)
	}
	fullPrompt, err := formatPromptForBridge(req, bridge, req.Messages)
	if err != nil {
		writeFlavorError(w, flavor, http.StatusBadRequest, "invalid_request_error", err.Error())
		return
	}
	model := s.mapModel(req.Model)
	pinnedAccountID, err := s.pinnedAccount(r)
	if err != nil {
		writeFlavorError(w, flavor, http.StatusBadRequest, "invalid_request_error", err.Error())
		return
	}

	conv, err := s.sessions.acquire(r.Context(), conversationKey(r, req, baseInstructions))
	if err != nil {
		writeFlavorError(w, flavor, http.StatusServiceUnavailable, "request_cancelled", "request ended while waiting for the conversation: "+err.Error())
		return
	}
	defer s.sessions.release(conv)

	resume := false
	promptText := fullPrompt
	var deltaMessages []Message
	if s.cfg.SessionReuse && conv.systemPrompt == baseInstructions {
		if delta, ok := conv.delta(req.Messages); ok {
			if deltaPrompt, err := formatPromptForBridge(req, bridge, delta); err == nil && hasVisibleText(deltaPrompt) {
				promptText = deltaPrompt
				deltaMessages = delta
				resume = true
			}
		}
	}
	deltaHadToolResults := false
	for _, m := range deltaMessages {
		switch canonMessageRole(m.Role) {
		case "tool", "function":
			deltaHadToolResults = true
		}
	}
	if resume {
		if prefix := conv.correctionPrefix(bridge.Convention, bridge); prefix != "" {
			promptText = prefix + promptText
		}
	}

	selectToolPrompt := func(resumeNow bool) (string, bool) {
		if !bridge.Active {
			return "", false
		}
		if bridge.Convention == "json" {
			return bridge.Prompt(), true
		}
		if !resumeNow || conv.toolNames == nil || (conv.toolConvention != "" && conv.toolConvention != "tag") {
			return bridge.Prompt(), true
		}
		reanchorAt := s.cfg.ToolSpecReanchorTurns
		if reanchorAt > 0 && conv.specTurns+1 >= reanchorAt {
			return bridge.Prompt(), true
		}
		var added []toolDefinition
		for _, d := range bridge.Definitions {
			if !conv.toolNames[d.Name] {
				added = append(added, d)
			}
		}
		prompt := ""
		if len(added) > 0 {
			prompt = bridge.PromptFor(added)
		}
		if reminder := bridge.ReminderPrompt(); reminder != "" {
			prompt = joinNonEmpty(prompt, reminder)
		}
		return prompt, false
	}

	useCustomPrompt := strings.EqualFold(strings.TrimSpace(s.cfg.InstructionChannel), "custom_prompt")
	notes := buildCallingNotes(bridge)
	hints := extractContextHints(baseInstructions)
	prefs := extractReminderInstructions(req.Messages)
	prefsBlock := ""
	if strings.TrimSpace(prefs) != "" {
		prefsBlock = "User's personal instructions:\n" + prefs
	}

	buildTurn := func(resumeNow bool, transcript string) (string, bool, string, string, bool) {
		toolPrompt, fullSpec := selectToolPrompt(resumeNow)
		if !useCustomPrompt {
			return toolPrompt, fullSpec, "", legacyInstructionsFor(toolPrompt), false
		}
		callerBlock := baseInstructions
		switch {
		case bridge.Active && bridge.Convention == "json":
			instructions := joinNonEmpty(notes, hints, toolPrompt, callerBlock, prefsBlock)
			setSystem := strings.TrimSpace(callerBlock) != "" || strings.TrimSpace(toolPrompt) != ""
			return toolPrompt, fullSpec, "", instructions, setSystem
		case bridge.Active:
			instructions := joinNonEmpty(notes, callerBlock, prefsBlock)
			setSystem := strings.TrimSpace(callerBlock) != ""
			return toolPrompt, fullSpec, toolPrompt, instructions, setSystem
		default:
			instructions := joinNonEmpty(notes, callerBlock, prefsBlock)
			setSystem := strings.TrimSpace(callerBlock) != ""
			return toolPrompt, fullSpec, "", instructions, setSystem
		}
	}

	toolPrompt, fullSpecSent, textPrefix, instructionText, setSystemPrompt := buildTurn(resume, promptText)
	_ = toolPrompt
	effort := effortForRequest(r.Header.Get("X-Magpie-Effort"), req, s.cfg.ThinkingEffort)

	ctx, cancel := context.WithTimeout(r.Context(), s.cfg.RequestTimeout.Duration())
	defer cancel()

	threadID := strings.TrimSpace(r.Header.Get("X-Thread-Id"))
	id := flavor.idPrefix() + strings.ReplaceAll(uuid(), "-", "")
	created := time.Now().Unix()
	// Responses and Messages echo the model the caller asked for.
	outModel := model
	if flavor != wireChat {
		if requested := strings.TrimSpace(req.Model); requested != "" {
			outModel = requested
		}
	}
	in := ChatInput{
		Prompt:          promptText,
		TextPrefix:      textPrefix,
		UseCustomPrompt: useCustomPrompt,
		SetSystemPrompt: setSystemPrompt,
		Model:           model,
		ThreadID:        threadID,
		Title:           titleFor(lastUserText(req.Messages)),
		SystemPrompt:    instructionText,
		ChatAgentID:     s.cfg.ChatAgentID,
		ThinkingEffort:  effort,
		CreateSession:   true,
		DeleteSession:   !s.cfg.SessionReuse && !s.cfg.KeepSessions,
	}
	if bridge.Active {
		in.ClientTools = bridge.ClientToolNames()
	}
	if resume {
		in.ThreadID = conv.threadID
		in.CreateSession = false
	}

	startedAt := time.Now()
	maxAttempts := s.maxAttempts()
	attempts := 0
	var usedAccount *store.Account
	requestedModel := strings.TrimSpace(req.Model)
	if requestedModel == "" {
		requestedModel = "(default)"
	}
	log.Printf("chat %s start model=%s upstream_model=%s stream=%t messages=%d prompt_chars=%d system_chars=%d reuse=%t thread=%q",
		id, requestedModel, model, req.Stream, len(req.Messages), len(promptText), len(in.SystemPrompt), resume, in.ThreadID)

	resetConversation := func() {
		conv.reset()
		resume = false
		in.ThreadID = ""
		in.CreateSession = true
		promptText = fullPrompt
		_, fs, prefix, inst, setSystem := buildTurn(false, fullPrompt)
		fullSpecSent = fs
		in.Prompt = fullPrompt
		in.TextPrefix = prefix
		in.SystemPrompt = inst
		in.SetSystemPrompt = setSystem
	}
	responseOutput := func(result ChatResult) (string, []ToolCall) {
		tr := resolveToolTurn(bridge, result)
		return tr.OutText, tr.OutTools
	}

	blockedAccounts := make(map[int64]bool)
	attemptedAccounts := make(map[int64]bool)
	refreshedAccounts := make(map[int64]bool)
	pinnedFirst := resume && conv.accountID != 0
	if pinnedAccountID != 0 {
		// The caller chose the account; never fall back to another one. A
		// conversation that lived on a different account starts over.
		if resume && conv.accountID != pinnedAccountID {
			log.Printf("chat %s pinned account %d differs from conversation account %d; starting a new thread", id, pinnedAccountID, conv.accountID)
			resetConversation()
		}
		pinnedFirst = false
		log.Printf("chat %s pinned account -> %d", id, pinnedAccountID)
	}
	var preferredAccount int64
	selectAccount := func() (*store.Account, *Session, error) {
		for {
			if err := ctx.Err(); err != nil {
				return nil, nil, err
			}
			var acct *store.Account
			var selectErr error
			if pinnedAccountID != 0 {
				if blockedAccounts[pinnedAccountID] {
					return nil, nil, accounts.ErrNoAvailableAccounts
				}
				preferredAccount = 0
				acct, selectErr = s.accounts.NextPinned(ctx, pinnedAccountID)
				if selectErr != nil {
					return nil, nil, selectErr
				}
			} else if pinnedFirst || preferredAccount != 0 {
				accountID := preferredAccount
				preferredAccount = 0
				if pinnedFirst {
					accountID = conv.accountID
					pinnedFirst = false
				}
				acct, selectErr = s.accounts.NextPinned(ctx, accountID)
				if selectErr != nil {
					blockedAccounts[accountID] = true
					log.Printf("chat %s preferred account %d unavailable; selecting another account", id, accountID)
					resetConversation()
					continue
				}
			} else {
				unavailable := make(map[int64]bool, len(blockedAccounts)+len(attemptedAccounts))
				for accountID := range blockedAccounts {
					unavailable[accountID] = true
				}
				for accountID := range attemptedAccounts {
					unavailable[accountID] = true
				}
				acct, selectErr = s.accounts.NextExcluding(ctx, unavailable)
				for accountID := range unavailable {
					if !attemptedAccounts[accountID] {
						blockedAccounts[accountID] = true
					}
				}
				if errors.Is(selectErr, accounts.ErrNoAvailableAccounts) && len(attemptedAccounts) > 0 {
					clear(attemptedAccounts)
					acct, selectErr = s.accounts.NextExcluding(ctx, blockedAccounts)
				}
				if selectErr != nil {
					return nil, nil, selectErr
				}
			}
			sess := SessionFromAccount(acct, s.cfg)
			if err := sess.validate(); err != nil {
				blockedAccounts[acct.ID] = true
				s.accounts.ReportFailure(ctx, acct.ID, err)
				log.Printf("chat %s account=%s invalid_session error=%v", id, accountLogLabel(acct), err)
				if resume {
					resetConversation()
				}
				continue
			}
			proxyURL, proxyErr := s.accounts.ResolveProxy(ctx, acct)
			if proxyErr != nil {
				blockedAccounts[acct.ID] = true
				log.Printf("chat %s account=%s proxy error=%v", id, accountLogLabel(acct), proxyErr)
				if resume {
					resetConversation()
				}
				continue
			}
			sess.Proxy = proxyURL
			return acct, sess, nil
		}
	}
	runChat := func(onEvent EventFunc, streamStarted func() bool, resetOutput func()) (ChatResult, error) {
		var res ChatResult
		var lastErr error
		for attempts < maxAttempts {
			if attempts > 0 {
				if err := waitForRetry(ctx, attempts); err != nil {
					return res, err
				}
			}
			acct, sess, err := selectAccount()
			if err != nil {
				if lastErr != nil && errors.Is(err, accounts.ErrNoAvailableAccounts) {
					return res, lastErr
				}
				return res, err
			}
			if resetOutput != nil {
				resetOutput()
			}
			usedAccount = acct
			attemptedAccounts[acct.ID] = true
			attempts++
			attemptCtx := netproxy.WithProxy(ctx, sess.Proxy)
			log.Printf("chat %s attempt=%d/%d account=%s proxy=%s", id, attempts, maxAttempts, accountLogLabel(acct), proxyLogLabel(sess.Proxy))
			attemptStarted := time.Now()
			res, err = s.upstream.Chat(attemptCtx, sess, in, onEvent)
			attemptDuration := time.Since(attemptStarted)
			if err == nil {
				text, toolCalls := responseOutput(res)
				if len(toolCalls) == 0 {
					// Quick reports quota exhaustion and content rejection as
					// a normal one-sentence reply; turn those into errors.
					if rejection := rejectionFromReply(text); rejection != nil {
						err = rejection
					}
				}
				if err == nil && !hasVisibleText(text) && len(toolCalls) == 0 {
					err = fmt.Errorf("%w (completion_tokens=%d)", ErrEmptyResponse, res.Usage.CompletionTokens)
				}
			}
			// Per-account metrics are display-only; they never gate the request.
			s.accounts.RecordCall(ctx, acct.ID, accounts.CallUsage{
				Duration:         attemptDuration,
				PromptTokens:     res.Usage.PromptTokens,
				CompletionTokens: res.Usage.CompletionTokens,
				TotalTokens:      res.Usage.TotalTokens,
				CacheReadTokens:  res.Usage.CacheReadTokens,
				CacheWriteTokens: res.Usage.CacheWriteTokens,
				CostUSD:          res.Usage.CostUSD,
				Credits:          res.Usage.Credits,
				Success:          err == nil,
			})
			if err == nil {
				return res, nil
			}
			lastErr = err
			if quotaExhausted(err) {
				// Temporary and in-memory only: the account is never disabled.
				if cooldown := s.cfg.UsageLimitCooldown.Duration(); cooldown > 0 {
					s.accounts.CoolDown(acct.ID, cooldown)
					log.Printf("chat %s account=%s usage limit; cooling down for %s", id, accountLogLabel(acct), cooldown)
				}
			}
			if !invalidChatRequest(err) && ctx.Err() == nil {
				s.accounts.ReportFailure(ctx, acct.ID, err)
			}
			log.Printf("chat %s attempt=%d/%d account=%s failed error=%v", id, attempts, maxAttempts, accountLogLabel(acct), err)
			if streamStarted != nil && streamStarted() {
				log.Printf("chat %s stream already started; not retrying", id)
				return res, err
			}
			if ctx.Err() != nil {
				return res, ctx.Err()
			}
			action := retryActionFor(err)
			if action == retryStop || attempts >= maxAttempts {
				return res, err
			}
			wasResume := resume
			resetConversation()
			switch action {
			case retryRefresh:
				if refreshedAccounts[acct.ID] {
					blockedAccounts[acct.ID] = true
					break
				}
				refreshedAccounts[acct.ID] = true
				refreshed, refreshErr := s.accounts.RefreshOne(ctx, acct.ID)
				if refreshErr == nil && !refreshed.Disabled {
					preferredAccount = acct.ID
				} else {
					blockedAccounts[acct.ID] = true
				}
			case retryNextAccount:
				blockedAccounts[acct.ID] = true
			case retryNewSession:
				if wasResume {
					preferredAccount = acct.ID
					log.Printf("chat %s session resume failed; retrying with full transcript", id)
				} else {
					blockedAccounts[acct.ID] = true
				}
			}
		}
		return res, lastErr
	}

	if !req.Stream {
		res, lastErr := runChat(nil, nil, nil)
		if lastErr != nil {
			conv.reset()
			status, code := chatErrorStatus(lastErr)
			s.logChatDone(req.Stream, id, startedAt, in, usedAccount, attempts, "failed", "", res.Usage, 0, lastErr)
			s.setRetryAfter(w, status, usedAccount)
			writeFlavorError(w, flavor, status, code, lastErr.Error())
			return
		}
		tr := resolveToolTurn(bridge, res)
		if !hasVisibleText(tr.OutText) && len(tr.OutTools) == 0 {
			conv.reset()
			errEmpty := fmt.Errorf("%w (completion_tokens=%d)", ErrEmptyResponse, res.Usage.CompletionTokens)
			s.logChatDone(req.Stream, id, startedAt, in, usedAccount, attempts, "empty", "", res.Usage, 0, errEmpty)
			writeFlavorError(w, flavor, http.StatusBadGateway, "upstream_error", errEmpty.Error())
			return
		}
		s.commitConversation(conv, req.Messages, res, usedAccount.ID, baseInstructions, bridge, tr, fullSpecSent, resume, deltaHadToolResults)
		finish := "stop"
		if len(tr.OutTools) > 0 {
			finish = "tool_calls"
		}
		s.logChatDone(req.Stream, id, startedAt, in, usedAccount, attempts, "ok", finish, res.Usage, len(tr.OutTools), nil)
		// Expose the upstream thread so a client can continue the conversation
		// even without streaming (streaming already sets it in sendHeaders).
		if res.ThreadID != "" {
			w.Header().Set("X-Thread-Id", res.ThreadID)
		}
		writeFlavorCompletion(w, flavor, id, created, outModel, tr.OutText, tr.OutTools, finish, res.Usage, res.Reasoning)
		return
	}

	if _, ok := w.(http.Flusher); !ok {
		writeFlavorError(w, flavor, http.StatusInternalServerError, "streaming_unavailable", "response writer does not support flushing")
		return
	}
	// The stream writer owns the SSE headers and the two flags that decide
	// whether a retry is still safe: started means real content reached the
	// client, headersSent only means the response began (keep-alive comments
	// while the tool bridge buffers still allow a retry).
	sw := newStreamWriter(w, flavor, id, outModel, created,
		flavor == wireChat && req.StreamOptions != nil && req.StreamOptions.IncludeUsage)
	sw.threadID = threadID

	sawVisibleText := false
	var pendingText strings.Builder
	emitText := func(chunk string) {
		if chunk == "" {
			return
		}
		if !sawVisibleText {
			pendingText.WriteString(chunk)
			// Hold back text that could still become Quick's usage-limit or
			// content-rejection sentence, so a rejected attempt can retry
			// on another account before anything reaches the client.
			if !hasVisibleText(pendingText.String()) || mayBecomeRejectionReply(pendingText.String()) {
				return
			}
			sawVisibleText = true
			sw.textDelta(pendingText.String())
			pendingText.Reset()
			return
		}
		sw.textDelta(chunk)
	}

	// Keep idle proxies and clients from timing out while upstream is silent.
	// Only headers and comments are sent, never the role chunk, so a failed
	// attempt before any real content can still retry.
	stopHeartbeat := func() {}
	if bridge.Active {
		sw.sendHeaders()
		hbDone := make(chan struct{})
		hbExited := make(chan struct{})
		go func() {
			defer close(hbExited)
			ticker := time.NewTicker(15 * time.Second)
			defer ticker.Stop()
			for {
				select {
				case <-hbDone:
					return
				case <-ctx.Done():
					return
				case <-ticker.C:
					sw.keepAlive()
				}
			}
		}()
		var once sync.Once
		stopHeartbeat = func() {
			once.Do(func() {
				close(hbDone)
				<-hbExited
			})
		}
	}
	defer stopHeartbeat()

	var parser *streamingToolParser
	var stripper *sourcesStripper
	var streamedReplies []ToolCallReply
	var streamedArgErrors []string
	var streamedText strings.Builder
	var streamedDropped, streamedDroppedName string
	flushPendingText := func() {
		if sawVisibleText || !hasVisibleText(pendingText.String()) {
			return
		}
		sawVisibleText = true
		sw.textDelta(pendingText.String())
		pendingText.Reset()
	}
	emitToolCall := func(tc ToolCallReply) {
		flushPendingText()
		sw.toolCalls(replyToolCalls([]ToolCallReply{tc}))
	}
	acceptStreamCalls := func(calls []parsedToolCall) {
		for _, call := range calls {
			reply, errs, ok := bridge.prepareParsedCall(call)
			streamedArgErrors = append(streamedArgErrors, errs...)
			if !ok {
				continue
			}
			if !bridge.Parallel && len(streamedReplies) >= 1 {
				break
			}
			streamedReplies = append(streamedReplies, reply)
			emitToolCall(reply)
		}
	}
	resetOutput := func() {
		sawVisibleText = false
		pendingText.Reset()
		stripper = newSourcesStripper()
		if bridge.Active {
			parser = newStreamingToolParser(bridge)
			streamedReplies = nil
			streamedArgErrors = nil
			streamedText.Reset()
			streamedDropped, streamedDroppedName = "", ""
		} else {
			parser = nil
		}
	}

	res, lastErr := runChat(func(ev StreamEvent) error {
		switch ev.Type {
		case "reasoning":
			if ev.Text != "" {
				sw.reasoningDelta(ev.Text)
			}
		case "text":
			if ev.Text == "" {
				return nil
			}
			if bridge.Active {
				if parser == nil {
					parser = newStreamingToolParser(bridge)
				}
				pr := parser.Push(ev.Text)
				if pr.Text != "" {
					visible := stripper.Push(pr.Text)
					if visible != "" {
						streamedText.WriteString(visible)
						emitText(visible)
					}
				}
				if len(pr.Calls) > 0 {
					acceptStreamCalls(pr.Calls)
				}
				return nil
			}
			visible := stripper.Push(ev.Text)
			if visible != "" {
				emitText(visible)
			}
		}
		return nil
	}, func() bool {
		return sw.started
	}, resetOutput)
	stopHeartbeat()
	if lastErr != nil {
		conv.reset()
		// Once heartbeat headers are out, a JSON error status is no longer
		// possible; fall through to the in-stream error instead.
		status, code := chatErrorStatus(lastErr)
		if !sw.started && !sw.headersSent {
			s.logChatDone(req.Stream, id, startedAt, in, usedAccount, attempts, "failed", "", res.Usage, 0, lastErr)
			s.setRetryAfter(w, status, usedAccount)
			writeFlavorError(w, flavor, status, code, lastErr.Error())
			return
		}
		s.logChatDone(req.Stream, id, startedAt, in, usedAccount, attempts, "failed", "", res.Usage, 0, lastErr)
		sw.streamErrorStatus(status, code, lastErr.Error())
		return
	}

	var tr toolTurnResult
	if bridge.Active {
		finishTurn := func(r streamParseResult) {
			if r.Text != "" {
				visible := stripper.Push(r.Text)
				if visible != "" {
					streamedText.WriteString(visible)
					emitText(visible)
				}
			}
			if len(r.Calls) > 0 {
				acceptStreamCalls(r.Calls)
			}
			if r.Dropped != "" && streamedDropped == "" {
				streamedDropped, streamedDroppedName = r.Dropped, r.DroppedName
			}
		}
		if parser != nil {
			finishTurn(parser.End())
		}
		if stripper != nil {
			if tail := stripper.End(); tail != "" {
				streamedText.WriteString(tail)
				emitText(tail)
			}
		}
		nativeUsed := false
		if len(streamedReplies) == 0 {
			for _, reply := range bridge.repliesFromNative(res.ToolCalls) {
				if !bridge.Parallel && len(streamedReplies) >= 1 {
					break
				}
				streamedReplies = append(streamedReplies, reply)
				emitToolCall(reply)
			}
			nativeUsed = len(streamedReplies) > 0
		}
		if streamedDropped != "" && len(streamedReplies) == 0 && !hasVisibleText(streamedText.String()) {
			reply := ToolCallReply{
				ID:   "call_" + strings.ReplaceAll(uuid(), "-", ""),
				Name: invalidToolCallName,
				Arguments: argsJSONString(map[string]any{
					"tool":   streamedDroppedName,
					"reason": streamedDropped,
				}),
			}
			streamedReplies = append(streamedReplies, reply)
			emitToolCall(reply)
		}
		if len(streamedArgErrors) > 3 {
			streamedArgErrors = streamedArgErrors[:3]
		}
		tr = toolTurnResult{
			OutText:     streamedText.String(),
			OutTools:    replyToolCalls(streamedReplies),
			Replies:     append([]ToolCallReply(nil), streamedReplies...),
			ArgErrors:   append([]string(nil), streamedArgErrors...),
			Dropped:     streamedDropped,
			DroppedName: streamedDroppedName,
			NativeUsed:  nativeUsed,
		}
	} else {
		if stripper != nil {
			if tail := stripper.End(); tail != "" {
				emitText(tail)
			}
		}
		tr = resolveToolTurn(bridge, res)
	}
	// A reply that only looked like a rejection sentence was held back.
	flushPendingText()
	if !hasVisibleText(tr.OutText) && len(tr.OutTools) == 0 {
		conv.reset()
		errEmpty := fmt.Errorf("%w (completion_tokens=%d)", ErrEmptyResponse, res.Usage.CompletionTokens)
		s.logChatDone(req.Stream, id, startedAt, in, usedAccount, attempts, "empty", "", res.Usage, 0, errEmpty)
		sw.streamError(errEmpty.Error())
		return
	}
	s.commitConversation(conv, req.Messages, res, usedAccount.ID, baseInstructions, bridge, tr, fullSpecSent, resume, deltaHadToolResults)
	finish := "stop"
	if len(tr.OutTools) > 0 {
		finish = "tool_calls"
	}
	sw.finish(finish, res.Usage)
	s.logChatDone(req.Stream, id, startedAt, in, usedAccount, attempts, "ok", finish, res.Usage, len(tr.OutTools), nil)
	sw.done()
}

// commitConversation records the successful turn so the next request can
// reuse the upstream thread and its tool state.
func (s *Server) commitConversation(conv *conversation, msgs []Message, res ChatResult, accountID int64, baseInstructions string, bridge *ToolBridge, tr toolTurnResult, fullSpecSent, resume, deltaHadToolResults bool) {
	if !s.cfg.SessionReuse || res.ThreadID == "" {
		return
	}
	conv.threadID = res.ThreadID
	conv.accountID = accountID
	conv.messages = append([]Message(nil), msgs...)
	conv.systemPrompt = baseInstructions
	if bridge != nil && bridge.Active {
		known := conv.toolNames
		if known == nil {
			known = make(map[string]bool, len(bridge.Definitions))
		}
		for _, d := range bridge.Definitions {
			known[d.Name] = true
		}
		conv.toolNames = known
		conv.toolConvention = bridge.Convention
		if fullSpecSent {
			conv.specTurns = 0
		} else {
			conv.specTurns++
		}
		conv.argErrors = append([]string(nil), tr.ArgErrors...)
		if tr.Dropped != "" {
			conv.droppedReason = tr.Dropped
			conv.droppedName = tr.DroppedName
		} else {
			conv.droppedReason = ""
			conv.droppedName = ""
		}
		if tr.NativeUsed {
			conv.salvageCalls = append([]ToolCallReply(nil), tr.Replies...)
		} else {
			conv.salvageCalls = nil
		}
		// Reactive re-anchor: the client answered tool calls yet the model
		// responded in plain text (no new call), which is how smaller models
		// drift away from the convention as the spec scrolls out of context.
		if resume && deltaHadToolResults && len(tr.OutTools) == 0 && s.cfg.ToolSpecReanchorTurns > 0 {
			conv.specTurns = s.cfg.ToolSpecReanchorTurns
		}
	} else {
		conv.argErrors = nil
		conv.droppedReason = ""
		conv.droppedName = ""
		conv.salvageCalls = nil
	}
}

// effortForRequest resolves the per-turn thinking effort from
// X-Magpie-Effort, reasoning_effort or thinking_effort, mapping the common
// spellings to Quick's levels and falling back to the configured default.
func effortForRequest(header string, req *ChatRequest, fallback string) string {
	raw := strings.TrimSpace(header)
	if raw == "" {
		raw = strings.TrimSpace(req.ReasoningEffort)
	}
	if raw == "" {
		raw = strings.TrimSpace(req.ThinkingEffort)
	}
	v := strings.ToLower(strings.TrimSpace(raw))
	switch v {
	case "off", "low", "medium", "high", "max":
		return v
	case "none":
		return "off"
	case "minimal":
		return "low"
	case "med":
		return "medium"
	case "xhigh":
		return "max"
	case "enabled", "true":
		return "high"
	case "disabled", "false":
		return "off"
	case "":
		return strings.ToLower(strings.TrimSpace(fallback))
	default:
		return strings.ToLower(strings.TrimSpace(fallback))
	}
}

// proxyLogLabel keeps credentials out of request logs.
func proxyLogLabel(proxy *url.URL) string {
	if proxy == nil {
		return "direct"
	}
	return netproxy.Redact(proxy.String())
}

// accountLogLabel identifies an account in request logs without exposing
// tokens. Format: id:provider:email.
func accountLogLabel(a *store.Account) string {
	if a == nil {
		return "none"
	}
	name := strings.TrimSpace(a.Email)
	if name == "" {
		name = strings.TrimSpace(a.DisplayName)
	}
	if name == "" {
		name = "-"
	}
	return fmt.Sprintf("%d:%s:%s", a.ID, a.Provider, name)
}

// logChatDone emits one completion line per chat request with the outcome,
// selected account, mapped model, token usage, finish reason, and error, and
// keeps the same summary in memory for the management UI.
func (s *Server) logChatDone(stream bool, id string, startedAt time.Time, in ChatInput, acct *store.Account, attempts int, status, finish string, u Usage, toolCalls int, err error) {
	elapsed := time.Since(startedAt).Round(time.Millisecond)
	if finish == "" {
		finish = "-"
	}
	line := fmt.Sprintf("chat %s done status=%s account=%s model=%s attempts=%d elapsed=%s tokens{prompt=%d completion=%d total=%d cache_read=%d cache_write=%d} finish=%s tool_calls=%d",
		id, status, accountLogLabel(acct), in.Model, attempts, elapsed,
		u.PromptTokens, u.CompletionTokens, u.TotalTokens, u.CacheReadTokens, u.CacheWriteTokens, finish, toolCalls)
	errText := ""
	if err != nil {
		errText = err.Error()
		log.Printf("%s error=%v", line, err)
	} else {
		log.Print(line)
	}
	record := ChatRecord{
		ID:               id,
		Time:             startedAt,
		Model:            in.Model,
		Status:           status,
		Account:          accountLogLabel(acct),
		Attempts:         attempts,
		ElapsedMS:        elapsed.Milliseconds(),
		Stream:           stream,
		PromptChars:      len(in.Prompt),
		SystemChars:      len(in.SystemPrompt),
		PromptTokens:     u.PromptTokens,
		CompletionTokens: u.CompletionTokens,
		TotalTokens:      u.TotalTokens,
		CacheReadTokens:  u.CacheReadTokens,
		CacheWriteTokens: u.CacheWriteTokens,
		Finish:           finish,
		ToolCalls:        toolCalls,
		Error:            errText,
	}
	s.records.add(record)
}

// maxAttempts is the retry budget; the account selector decides when there is
// nothing left to try, so account count no longer caps it.
func (s *Server) maxAttempts() int {
	max := s.cfg.MaxAttempts
	if max < 1 {
		max = 1
	}
	return max
}

func (s *Server) mapModel(model string) string {
	m := strings.ToLower(strings.TrimSpace(model))
	m = strings.TrimPrefix(m, "quickwork/")
	m = strings.TrimPrefix(m, "qw-")
	switch m {
	case "smart", "fast", "balanced", "auto":
		return m
	case "":
		return s.cfg.DefaultModel
	default:
		log.Printf("unknown model %q, using %s", model, s.cfg.DefaultModel)
		return s.cfg.DefaultModel
	}
}

func usageMap(u Usage) map[string]any {
	completion := u.CompletionTokens
	prompt := u.PromptTokens
	if prompt == 0 {
		if u.TotalTokens > 0 && u.TotalTokens >= completion {
			prompt = u.TotalTokens - completion
		} else {
			prompt = u.CacheReadTokens + u.CacheWriteTokens
		}
	}
	total := prompt + completion
	if total == 0 && u.TotalTokens > 0 {
		total = u.TotalTokens
	}
	m := map[string]any{
		"prompt_tokens":     prompt,
		"completion_tokens": completion,
		"total_tokens":      total,
	}
	if u.CacheReadTokens > 0 {
		m["prompt_tokens_details"] = map[string]any{"cached_tokens": u.CacheReadTokens}
	}
	if u.CostUSD != nil && *u.CostUSD > 0 {
		m["cost"] = *u.CostUSD
	}
	if u.ContextWindow > 0 {
		m["context_window"] = u.ContextWindow
	}
	if u.ResolvedModel != "" {
		m["resolved_model_id"] = u.ResolvedModel
	}
	return m
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeOpenAIError(w http.ResponseWriter, status int, code, message string) {
	writeJSON(w, status, map[string]any{
		"error": map[string]any{
			"message": message,
			"type":    code,
			"code":    code,
		},
	})
}

// pinnedAccount resolves the X-QuickWork-Account (email) and
// X-QuickWork-Account-Id headers. A gateway such as sub2api uses them to own
// account selection and stickiness itself. A pinned account that does not
// exist or is disabled fails the request instead of silently falling back to
// rotation, so the caller never bills or debugs the wrong account.
func (s *Server) pinnedAccount(r *http.Request) (int64, error) {
	email := strings.TrimSpace(r.Header.Get("X-QuickWork-Account"))
	idText := strings.TrimSpace(r.Header.Get("X-QuickWork-Account-Id"))
	if email == "" && idText == "" {
		return 0, nil
	}
	var id int64
	if idText != "" {
		parsed, err := strconv.ParseInt(idText, 10, 64)
		if err != nil || parsed <= 0 {
			return 0, errors.New("X-QuickWork-Account-Id must be a positive integer")
		}
		id = parsed
	}
	acct, err := s.accounts.Lookup(r.Context(), id, email)
	if err != nil || acct == nil {
		return 0, fmt.Errorf("pinned account not found: %s", strings.TrimSpace(idText+" "+email))
	}
	if email != "" && id > 0 && !strings.EqualFold(strings.TrimSpace(acct.Email), email) {
		return 0, errors.New("X-QuickWork-Account and X-QuickWork-Account-Id name different accounts")
	}
	if acct.Disabled {
		return 0, fmt.Errorf("pinned account %d is disabled", acct.ID)
	}
	return acct.ID, nil
}

// setRetryAfter tells the caller when to retry a 429 caused by an account
// cooldown, so a gateway in front can cool down its own entry for as long.
func (s *Server) setRetryAfter(w http.ResponseWriter, status int, acct *store.Account) {
	if status != http.StatusTooManyRequests {
		return
	}
	var wait time.Duration
	if acct != nil {
		wait = s.accounts.CooldownRemaining(acct.ID)
	}
	if wait <= 0 {
		wait = s.accounts.SoonestCooldownEnd()
	}
	if wait <= 0 {
		wait = s.cfg.UsageLimitCooldown.Duration()
	}
	if wait <= 0 {
		return
	}
	seconds := int64((wait + time.Second - 1) / time.Second)
	w.Header().Set("Retry-After", strconv.FormatInt(seconds, 10))
}

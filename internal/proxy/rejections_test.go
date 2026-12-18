package proxy

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"

	"quickwork-openai/internal/accounts"
	"quickwork-openai/internal/config"
	"quickwork-openai/internal/store"
)

const usageLimitSentence = "You've reached your usage limit. Check your profile for details."

// scriptedUpstream answers every user turn with the given frames and counts
// how many turns reached it.
type scriptedUpstream struct {
	srv   *httptest.Server
	turns atomic.Int32
}

func textFrames(parts ...string) []map[string]any {
	frames := make([]map[string]any, 0, len(parts)+2)
	for _, part := range parts {
		frames = append(frames, map[string]any{"type": "text_delta", "payload": map[string]any{"text": part}})
	}
	frames = append(frames,
		map[string]any{"type": "turn_usage", "payload": map[string]any{"input_tokens": 11, "output_tokens": 3, "total_tokens": 14}},
		map[string]any{"type": "message_complete", "payload": map[string]any{}},
	)
	return frames
}

func newScriptedUpstream(t *testing.T, frames []map[string]any) *scriptedUpstream {
	t.Helper()
	u := &scriptedUpstream{}
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	mux := http.NewServeMux()
	mux.HandleFunc("/ws", func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		for {
			_, data, err := conn.ReadMessage()
			if err != nil {
				return
			}
			if inner, ok := clientFrame(data); ok && strings.Contains(inner, `"session_connect"`) {
				ack, _ := json.Marshal(map[string]any{"type": "session_established", "payload": map[string]any{}})
				if conn.WriteMessage(websocket.TextMessage, ack) != nil {
					return
				}
				continue
			}
			if !isUserMessageFrame(data) {
				continue
			}
			u.turns.Add(1)
			for _, frame := range frames {
				raw, _ := json.Marshal(frame)
				if conn.WriteMessage(websocket.TextMessage, raw) != nil {
					return
				}
				time.Sleep(2 * time.Millisecond)
			}
			return
		}
	})
	u.srv = httptest.NewServer(mux)
	t.Cleanup(u.srv.Close)
	return u
}

type poolFixture struct {
	server   *Server
	store    *store.Store
	accounts []*store.Account
}

// newPoolServer builds a Server whose accounts each point at their own
// upstream, in the given order (account i uses upstreams[i]).
func newPoolServer(t *testing.T, maxAttempts int, upstreams ...*scriptedUpstream) *poolFixture {
	t.Helper()
	cfg := config.Default()
	cfgPtr := &cfg
	cfg.APIKeys = nil
	cfg.SessionReuse = false
	cfg.KeepSessions = false
	cfg.MaxAttempts = maxAttempts
	cfg.RequestTimeout = config.Duration(30 * time.Second)
	cfg.ProxyPool.Enabled = false
	cfg.UsageLimitCooldown = config.Duration(10 * time.Minute)

	st, err := store.Open(filepath.Join(t.TempDir(), "quickwork.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	fx := &poolFixture{store: st}
	for i, upstream := range upstreams {
		account := &store.Account{
			Email:        []string{"first.user@gmail.com", "second@example.com", "third@example.com"}[i],
			Provider:     "social",
			TenantURL:    "https://tenant.example",
			WSHost:       "ws://" + strings.TrimPrefix(upstream.srv.URL, "http://"),
			WSPath:       "/ws",
			AccessToken:  "test-token",
			RefreshToken: "refresh",
			ExpiresAt:    time.Now().Add(2 * time.Hour).Unix(),
			ProxyMode:    store.ProxyModeDirect,
		}
		if err := st.Save(context.Background(), account); err != nil {
			t.Fatalf("save account: %v", err)
		}
		fx.accounts = append(fx.accounts, account)
	}
	fx.server = NewServer(cfgPtr, accounts.New(st, cfgPtr))
	return fx
}

func serveWithHeaders(t *testing.T, handler http.HandlerFunc, path, body string, headers map[string]string) *httptest.ResponseRecorder {
	t.Helper()
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, path, strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	handler(rec, req)
	return rec
}

func (fx *poolFixture) account(t *testing.T, i int) *store.Account {
	t.Helper()
	a, err := fx.store.Get(context.Background(), fx.accounts[i].ID)
	if err != nil {
		t.Fatalf("get account: %v", err)
	}
	return a
}

const chatStreamBody = `{"model":"smart","stream":true,"messages":[{"role":"user","content":"hi"}]}`
const chatBody = `{"model":"smart","messages":[{"role":"user","content":"hi"}]}`

func TestUsageLimitReplyFailsOverAndCoolsDown(t *testing.T) {
	exhausted := newScriptedUpstream(t, textFrames("You've reached your ", "usage limit. Check your ", "profile for details."))
	healthy := newScriptedUpstream(t, textFrames("hel", "lo"))
	fx := newPoolServer(t, 3, exhausted, healthy)

	rec := serve(t, fx.server, fx.server.handleChat, "/v1/chat/completions", chatStreamBody)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d body=%s", rec.Code, rec.Body.String())
	}
	body := rec.Body.String()
	if strings.Contains(strings.ToLower(body), "usage limit") {
		t.Fatalf("usage-limit sentence leaked to the client: %s", body)
	}
	var text strings.Builder
	for _, chunk := range parseSSE(t, body) {
		choices, _ := chunk["choices"].([]any)
		for _, c := range choices {
			delta, _ := c.(map[string]any)["delta"].(map[string]any)
			if s, ok := delta["content"].(string); ok {
				text.WriteString(s)
			}
		}
	}
	if text.String() != "hello" {
		t.Fatalf("streamed text = %q, want hello", text.String())
	}

	if left := fx.server.accounts.CooldownRemaining(fx.accounts[0].ID); left <= 0 {
		t.Fatalf("exhausted account is not cooling down")
	}
	if fx.account(t, 0).Disabled {
		t.Fatalf("usage limit must never disable the account")
	}

	// While cooling down the exhausted account receives no traffic.
	for range 3 {
		rec = serve(t, fx.server, fx.server.handleChat, "/v1/chat/completions", chatBody)
		if rec.Code != http.StatusOK {
			t.Fatalf("follow-up status = %d body=%s", rec.Code, rec.Body.String())
		}
	}
	if got := exhausted.turns.Load(); got != 1 {
		t.Fatalf("exhausted upstream turns = %d, want 1", got)
	}
}

func TestUsageLimitOnLastAccountReturns429(t *testing.T) {
	exhausted := newScriptedUpstream(t, textFrames(usageLimitSentence))
	fx := newPoolServer(t, 3, exhausted)

	rec := serve(t, fx.server, fx.server.handleMessages, "/v1/messages",
		`{"model":"smart","max_tokens":64,"messages":[{"role":"user","content":"hi"}]}`)
	if rec.Code != http.StatusTooManyRequests {
		t.Fatalf("status = %d body=%s", rec.Code, rec.Body.String())
	}
	if rec.Header().Get("Retry-After") == "" {
		t.Fatalf("missing Retry-After header")
	}
	if !strings.Contains(rec.Body.String(), `"rate_limit_error"`) {
		t.Fatalf("body is not an Anthropic rate_limit_error: %s", rec.Body.String())
	}

	// A second request fails fast without spending another upstream turn.
	rec = serve(t, fx.server, fx.server.handleChat, "/v1/chat/completions", chatBody)
	if rec.Code != http.StatusTooManyRequests {
		t.Fatalf("second status = %d body=%s", rec.Code, rec.Body.String())
	}
	if got := exhausted.turns.Load(); got != 1 {
		t.Fatalf("upstream turns = %d, want 1", got)
	}
	if fx.account(t, 0).Disabled {
		t.Fatalf("usage limit must never disable the account")
	}

	// Once the cooldown ends the account serves again.
	fx.server.accounts.ClearCooldown(fx.accounts[0].ID)
	_ = serve(t, fx.server, fx.server.handleChat, "/v1/chat/completions", chatBody)
	if got := exhausted.turns.Load(); got != 2 {
		t.Fatalf("upstream turns after cooldown = %d, want 2", got)
	}
}

func TestGuardrailBlockedReturns400WithoutFailover(t *testing.T) {
	blocked := newScriptedUpstream(t, []map[string]any{{
		"type":    "guardrail_blocked",
		"payload": map[string]any{"message": "That content did not pass our automated check."},
	}})
	healthy := newScriptedUpstream(t, textFrames("hello"))
	fx := newPoolServer(t, 3, blocked, healthy)

	rec := serve(t, fx.server, fx.server.handleChat, "/v1/chat/completions", chatBody)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status = %d body=%s", rec.Code, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), `"content_filter"`) {
		t.Fatalf("missing content_filter code: %s", rec.Body.String())
	}
	if got := healthy.turns.Load(); got != 0 {
		t.Fatalf("content rejection switched accounts (%d turns on the second account)", got)
	}
	acct := fx.account(t, 0)
	if acct.LastError != "" || acct.Disabled {
		t.Fatalf("content rejection was recorded against the account: last_error=%q disabled=%t", acct.LastError, acct.Disabled)
	}
	if fx.server.accounts.CooldownRemaining(acct.ID) > 0 {
		t.Fatalf("content rejection must not cool the account down")
	}
}

func TestContentRejectionReplyTextReturns400(t *testing.T) {
	blocked := newScriptedUpstream(t, textFrames("That content did not pass our automated check."))
	healthy := newScriptedUpstream(t, textFrames("hello"))
	fx := newPoolServer(t, 3, blocked, healthy)

	rec := serve(t, fx.server, fx.server.handleChat, "/v1/chat/completions", chatStreamBody)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status = %d body=%s", rec.Code, rec.Body.String())
	}
	if got := healthy.turns.Load(); got != 0 {
		t.Fatalf("content rejection switched accounts")
	}
}

func TestReplyQuotingUsageLimitPassesThrough(t *testing.T) {
	reply := usageLimitSentence + " That is what the app showed you."
	upstream := newScriptedUpstream(t, textFrames("You've reached your usage limit.", " Check your profile for details.", " That is what the app showed you."))
	fx := newPoolServer(t, 1, upstream)

	rec := serve(t, fx.server, fx.server.handleChat, "/v1/chat/completions", chatBody)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "That is what the app showed you.") {
		t.Fatalf("status = %d body=%s", rec.Code, rec.Body.String())
	}
	if fx.server.accounts.CooldownRemaining(fx.accounts[0].ID) > 0 {
		t.Fatalf("a quoted sentence must not trigger a cooldown")
	}

	// Streaming: held-back text is flushed once the reply diverges.
	upstream2 := newScriptedUpstream(t, textFrames("You've reached your usage limit.", " Check your profile for details.", " That is what the app showed you."))
	fx2 := newPoolServer(t, 1, upstream2)
	rec = serve(t, fx2.server, fx2.server.handleChat, "/v1/chat/completions", chatStreamBody)
	var text strings.Builder
	for _, chunk := range parseSSE(t, rec.Body.String()) {
		choices, _ := chunk["choices"].([]any)
		for _, c := range choices {
			delta, _ := c.(map[string]any)["delta"].(map[string]any)
			if s, ok := delta["content"].(string); ok {
				text.WriteString(s)
			}
		}
	}
	if text.String() != reply {
		t.Fatalf("streamed text = %q, want %q", text.String(), reply)
	}
}

func TestShortReplyThatPrefixesSentenceIsFlushed(t *testing.T) {
	upstream := newScriptedUpstream(t, textFrames("You"))
	fx := newPoolServer(t, 1, upstream)
	rec := serve(t, fx.server, fx.server.handleChat, "/v1/chat/completions", chatStreamBody)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"content":"You"`) {
		t.Fatalf("status = %d body=%s", rec.Code, rec.Body.String())
	}
}

func TestPinnedAccountHeader(t *testing.T) {
	first := newScriptedUpstream(t, textFrames("from-first"))
	second := newScriptedUpstream(t, textFrames("from-second"))
	fx := newPoolServer(t, 3, first, second)
	h := fx.server.handleChat

	rec := serveWithHeaders(t, h, "/v1/chat/completions", chatBody, map[string]string{"X-QuickWork-Account": "SECOND@example.com"})
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "from-second") {
		t.Fatalf("pin by email: status = %d body=%s", rec.Code, rec.Body.String())
	}
	if first.turns.Load() != 0 {
		t.Fatalf("pinned request reached another account")
	}

	// Gmail canonical form (dots ignored) finds the stored dotted address.
	rec = serveWithHeaders(t, h, "/v1/chat/completions", chatBody, map[string]string{"X-QuickWork-Account": "firstuser@gmail.com"})
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "from-first") {
		t.Fatalf("pin by canonical email: status = %d body=%s", rec.Code, rec.Body.String())
	}

	for name, headers := range map[string]map[string]string{
		"unknown email": {"X-QuickWork-Account": "nobody@example.com"},
		"bad id":        {"X-QuickWork-Account-Id": "abc"},
		"unknown id":    {"X-QuickWork-Account-Id": "999"},
	} {
		rec = serveWithHeaders(t, h, "/v1/chat/completions", chatBody, headers)
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("%s: status = %d, want 400", name, rec.Code)
		}
	}

	if err := fx.store.SetDisabled(context.Background(), fx.accounts[1].ID, true); err != nil {
		t.Fatal(err)
	}
	rec = serveWithHeaders(t, h, "/v1/chat/completions", chatBody, map[string]string{"X-QuickWork-Account": "second@example.com"})
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("disabled pin: status = %d, want 400", rec.Code)
	}

	// A cooling pinned account answers 429 and never falls back.
	fx.server.accounts.CoolDown(fx.accounts[0].ID, time.Minute)
	turnsBefore := second.turns.Load()
	rec = serveWithHeaders(t, h, "/v1/chat/completions", chatBody, map[string]string{"X-QuickWork-Account-Id": "1"})
	if rec.Code != http.StatusTooManyRequests || rec.Header().Get("Retry-After") == "" {
		t.Fatalf("cooling pin: status = %d retry-after=%q body=%s", rec.Code, rec.Header().Get("Retry-After"), rec.Body.String())
	}
	if second.turns.Load() != turnsBefore {
		t.Fatalf("cooling pin fell back to another account")
	}
}

func TestPinnedAccountUsageLimitDoesNotFallBack(t *testing.T) {
	exhausted := newScriptedUpstream(t, textFrames(usageLimitSentence))
	healthy := newScriptedUpstream(t, textFrames("hello"))
	fx := newPoolServer(t, 3, exhausted, healthy)

	rec := serveWithHeaders(t, fx.server.handleChat, "/v1/chat/completions", chatBody,
		map[string]string{"X-QuickWork-Account-Id": "1"})
	if rec.Code != http.StatusTooManyRequests {
		t.Fatalf("status = %d body=%s", rec.Code, rec.Body.String())
	}
	if healthy.turns.Load() != 0 {
		t.Fatalf("pinned request fell back to another account")
	}
}

func TestRejectionMatchers(t *testing.T) {
	for _, text := range []string{
		usageLimitSentence,
		"  you have reached your usage limit.  check your profile for details ",
		"You’ve reached your usage limit. Check your profile for details.",
	} {
		if !isUsageLimitReply(text) {
			t.Errorf("isUsageLimitReply(%q) = false", text)
		}
	}
	for _, text := range []string{"", "You've reached your usage limit.", usageLimitSentence + " More text."} {
		if isUsageLimitReply(text) {
			t.Errorf("isUsageLimitReply(%q) = true", text)
		}
	}
	for text, want := range map[string]bool{
		"":                       true,
		"You've":                 true,
		"  That content did":     true,
		"Hello":                  false,
		usageLimitSentence:       true,
		usageLimitSentence + "x": false,
	} {
		if got := mayBecomeRejectionReply(text); got != want {
			t.Errorf("mayBecomeRejectionReply(%q) = %t, want %t", text, got, want)
		}
	}
	if !isContentRejectionReply("That content did not pass our automated check. Try asking again - a small rephrase usually helps.") {
		t.Errorf("long content rejection not matched")
	}
}

// With client tools the stream sends headers early for heartbeats, so the
// error arrives in-stream; it must still carry the rate-limit type.
func TestUsageLimitInToolStreamReportsRateLimitType(t *testing.T) {
	exhausted := newScriptedUpstream(t, textFrames(usageLimitSentence))
	healthy := newScriptedUpstream(t, textFrames(`<client_tool_call>{"name":"read","arguments":{"path":"a.txt"}}</client_tool_call>`))
	body := `{"model":"smart","max_tokens":128,"stream":true,
	  "messages":[{"role":"user","content":"read a.txt"}],
	  "tools":[{"name":"read","description":"read a file","input_schema":{"type":"object"}}],
	  "tool_choice":{"type":"any"}}`

	// Two accounts: the exhausted one fails over and the tool call still arrives.
	fx := newPoolServer(t, 3, exhausted, healthy)
	rec := serve(t, fx.server, fx.server.handleMessages, "/v1/messages", body)
	out := rec.Body.String()
	if strings.Contains(strings.ToLower(out), "usage limit") || !strings.Contains(out, `"tool_use"`) {
		t.Fatalf("failover stream body=%s", out)
	}

	// One exhausted account: the in-stream error says rate_limit_error.
	solo := newPoolServer(t, 3, newScriptedUpstream(t, textFrames(usageLimitSentence)))
	rec = serve(t, solo.server, solo.server.handleMessages, "/v1/messages", body)
	out = rec.Body.String()
	if !strings.Contains(out, "event: error") || !strings.Contains(out, `"rate_limit_error"`) {
		t.Fatalf("in-stream error body=%s", out)
	}
}

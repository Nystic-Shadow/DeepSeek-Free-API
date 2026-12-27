package dsproxy

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"
)

// ProxyServer handles a single authenticated client.
type ProxyServer struct {
	log        *log.Logger
	keyHash    [32]byte
	hasKey     bool
	token      string
	cookieFile string

	mu     sync.Mutex
	api    *DeepSeekAPI
	apiErr error
	apiSet bool
	tokens *tokenPool

	hl           sync.Mutex
	histChatID   string
	histParID    any
	histTokenIdx int
	useHistory   bool

	// sessionFlow selects how stateless (history=false) requests get a chat
	// session upstream. Exactly one of the three mode handles is non-nil.
	sessionFlow SessionFlow

	files       fileStore
	stats       *usageStats
	historySlot chan struct{}
	work        chan struct{}
	cleanup     sync.WaitGroup

	// poolWait bounds how long a request waits for a pooled session before
	// falling back to creating one directly (0 waits forever). Legacy pool
	// flow only.
	poolWait time.Duration
}

// SessionFlow is the per-mode state for stateless session handling.
type SessionFlow struct {
	// Stealth is the anti-detection reuse flow (default): one lazily created
	// session, reused via /chat/edit_message, rotated after the edit budget.
	Stealth *ReuseManager
	// Pool is the legacy pre-warmed session pool (--legacy-pool).
	Pool *SessionPool
	// Sync is the legacy one-session-per-request flow (--sync-mode).
	Sync bool
}

// NewProxyServer builds the server; AttachReuseManager / AttachSessionPool
// select the stateless flow afterwards (exactly one, set once by Run).
func NewProxyServer(logger *log.Logger, proxyKey string) *ProxyServer {
	return &ProxyServer{
		log:         logger,
		keyHash:     sha256.Sum256([]byte(strings.TrimSpace(proxyKey))),
		hasKey:      strings.TrimSpace(proxyKey) != "",
		token:       strings.TrimSpace(os.Getenv("DEEPSEEK_TOKEN")),
		cookieFile:  "cookies.json",
		stats:       &usageStats{},
		poolWait:    defaultPoolWait,
		historySlot: make(chan struct{}, 1),
		work:        make(chan struct{}, 12),
	}
}

// AttachReuseManager switches the history=false path to the stealth reuse
// flow. Must be called before the server starts serving.
func (s *ProxyServer) AttachReuseManager(m *ReuseManager) {
	s.sessionFlow.Stealth = m
}

// AttachSessionPool switches the history=false path to the legacy pre-warmed
// session-pool flow. Must be called before the server starts serving.
func (s *ProxyServer) AttachSessionPool(p *SessionPool) {
	s.sessionFlow.Pool = p
}

// EnableSyncFlow restores the legacy synchronous per-request flow.
func (s *ProxyServer) EnableSyncFlow() {
	s.sessionFlow.Sync = true
}

func (s *ProxyServer) getAPI() (*DeepSeekAPI, error) {
	if s.tokens != nil && s.tokens.hasTokens() {
		_, api, err := s.tokens.pick(nil)
		return api, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.apiSet {
		return s.api, s.apiErr
	}
	token := s.token
	if token == "" {
		s.apiErr = errors.New("DeepSeek backend is not configured")
	} else {
		s.api, s.apiErr = newDeepSeekAPI(token, s.cookieFile)
		if s.apiErr == nil {
			s.log.Printf("DeepSeekAPI ready")
		}
	}
	s.apiSet = true
	return s.api, s.apiErr
}

func (s *ProxyServer) newHist(ctx context.Context) (string, error) {
	var (
		api *DeepSeekAPI
		idx int
		err error
	)
	if s.tokens != nil && s.tokens.hasTokens() {
		idx, api, err = s.tokens.pick(nil)
	} else {
		api, err = s.getAPI()
	}
	if err != nil {
		return "", err
	}
	cid, err := api.CreateChatSession(ctx)
	if err != nil {
		return "", err
	}
	s.hl.Lock()
	old := s.histChatID
	oldIdx := s.histTokenIdx
	s.histChatID, s.histParID, s.histTokenIdx = cid, nil, idx
	s.hl.Unlock()
	// The replaced history session is no longer referenced anywhere; collect
	// it so /new rotations don't leak sessions server-side either.
	if old != "" && old != cid {
		if s.tokens != nil && s.tokens.hasTokens() {
			if oldAPI, oerr := s.tokens.apiAt(oldIdx); oerr == nil {
				s.gcSessionsWithAPI(oldAPI, "rotated-out-history", old)
			}
		} else {
			s.gcSessions("rotated-out-history", old)
		}
	}
	s.log.Printf("New history session: %s", cid)
	return cid, nil
}

func (s *ProxyServer) getHist() (string, any) {
	s.hl.Lock()
	defer s.hl.Unlock()
	return s.histChatID, s.histParID
}

func (s *ProxyServer) setHistPar(mid any) {
	s.hl.Lock()
	defer s.hl.Unlock()
	s.histParID = mid
}

func (s *ProxyServer) setUseHistory(v bool) {
	s.hl.Lock()
	defer s.hl.Unlock()
	s.useHistory = v
}

func (s *ProxyServer) getUseHistory() bool {
	s.hl.Lock()
	defer s.hl.Unlock()
	return s.useHistory
}

// gcSessions removes expired sessions asynchronously, even after client disconnect.
func (s *ProxyServer) gcSessions(reason string, sessionIDs ...string) {
	s.gcSessionsWithAPI(nil, reason, sessionIDs...)
}

func (s *ProxyServer) gcSessionsWithAPI(api *DeepSeekAPI, reason string, sessionIDs ...string) {
	ids := make([]string, 0, len(sessionIDs))
	for _, id := range sessionIDs {
		if id != "" {
			ids = append(ids, id)
		}
	}
	if len(ids) == 0 {
		return
	}
	s.cleanup.Add(1)
	go func() {
		defer s.cleanup.Done()
		var err error
		if api == nil {
			api, err = s.getAPI()
			if err != nil {
				s.log.Printf("[GC:%s] skip delete %v: %v", reason, ids, err)
				return
			}
		}
		// Own context: the triggering request may already be gone by now.
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		if err := api.DeleteChatSession(ctx, ids...); err != nil {
			s.log.Printf("[GC:%s] failed to delete session(s) %v: %v", reason, ids, err)
			return
		}
		s.log.Printf("[GC:%s] deleted chat session(s): %v", reason, ids)
	}()
}

func (s *ProxyServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	serverGroup{s}.ServeHTTP(w, r)
}

func (group serverGroup) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	cors := func() {
		w.Header().Set("Access-Control-Allow-Origin", "*")
		w.Header().Set("Access-Control-Allow-Methods", "GET, POST, DELETE, OPTIONS")
		w.Header().Set("Access-Control-Allow-Headers", "Content-Type, Authorization, X-Api-Key, Anthropic-Version, Anthropic-Beta, Anthropic-Dangerous-Direct-Browser-Access")
	}

	if r.Method == http.MethodOptions {
		cors()
		w.WriteHeader(200)
		return
	}
	cors()

	if debugMode {
		debugDumpClientRequest(r, nil)
	}

	path := r.URL.Path
	if r.Method == http.MethodGet {
		switch {
		case path == "/health" || path == "/healthz":
			writeJSON(w, http.StatusOK, object{"status": "ok"})
			return
		case path == "/v1/models" || path == "/models":
			listModels(w, r)
			return
		case strings.HasPrefix(path, "/v1/models/"):
			getModel(w, r, strings.TrimPrefix(path, "/v1/models/"))
			return
		case strings.HasPrefix(path, "/models/"):
			getModel(w, r, strings.TrimPrefix(path, "/models/"))
			return
		case path == "/v1/usage" || path == "/v1usage":
			group[0].stats.report(w)
			return
		}
	}
	if path == "/v1/messages" || path == "/messages" {
		w = &messagesWriter{w}
	}
	s := group.authenticate(r)
	if s == nil {
		writeError(w, "Missing or invalid API key", "authentication_error", "invalid_api_key", 401)
		return
	}
	if r.Method == http.MethodPost {
		select {
		case s.work <- struct{}{}:
			defer func() { <-s.work }()
		default:
			writeError(w, "Server busy, retry later", "rate_limit_error", nil, 429)
			return
		}
	}
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Minute)
	defer cancel()
	r = r.WithContext(ctx)
	if path == "/v1/files" || strings.HasPrefix(path, "/v1/files/") {
		s.files.serve(w, r)
		return
	}
	if r.Method == http.MethodGet {
		switch path {
		case "/history":
			q := r.URL.Query()
			v := q.Get("enable")
			if v == "" {
				v = q.Get("value")
			}
			enabled := strings.EqualFold(v, "true")
			s.setUseHistory(enabled)
			cid, _ := s.getHist()
			writeJSON(w, http.StatusOK, map[string]any{"use_history": enabled, "chat_id": cid})
			return
		}
		writeError(w, "Not Found", "invalid_request_error", "not_found", 404)
		return
	}

	if r.Method == http.MethodPost {
		switch path {
		case "/new":
			if !s.lockHistory(w, r) {
				return
			}
			defer func() { <-s.historySlot }()
			if _, err := s.getAPI(); err != nil {
				writeError(w, err.Error(), "api_error", "missing_token", 503)
				return
			}
			cid, err := s.newHist(r.Context())
			if err != nil {
				writeError(w, err.Error(), "upstream_error", nil, 502)
				return
			}
			writeJSON(w, http.StatusOK, map[string]any{"message": "New session", "chat_id": cid})
			return
		case "/history":
			var body map[string]any
			if err := decodeBody(w, r, &body); err != nil {
				return
			}
			var enabled bool
			if v, ok := body["enable"]; ok {
				enabled = toBool(v)
			} else if v, ok := body["value"]; ok {
				enabled = toBool(v)
			}
			s.setUseHistory(enabled)
			writeJSON(w, http.StatusOK, map[string]any{"use_history": enabled})
			return
		case "/v1/chat/completions", "/chat/completions", "/v1/messages", "/messages":
			s.handleChat(w, r)
			return
		}
		writeError(w, "Not Found", "invalid_request_error", "not_found", 404)
		return
	}

	writeError(w, "Not Found", "invalid_request_error", "not_found", 404)
}

// chatMessage is one OpenAI-style message. Content stays raw so both string
// and typed-part arrays are accepted.
type chatMessage struct {
	Role       string              `json:"role"`
	Content    json.RawMessage     `json:"content"`
	ToolCallID string              `json:"tool_call_id,omitempty"`
	ToolCalls  []assistantToolCall `json:"tool_calls,omitempty"`
	Name       string              `json:"name,omitempty"`
}

// reasoningOptions mirrors an OpenAI-style "reasoning" object; only
// "enabled": true toggles thinking.
type reasoningOptions struct {
	Enabled bool `json:"enabled"`
}

// ChatRequest holds the common fields used by both API formats.
type ChatRequest struct {
	System          json.RawMessage   `json:"system,omitempty"`
	MaxTokens       int               `json:"max_tokens,omitempty"`
	Thinking        json.RawMessage   `json:"thinking,omitempty"`
	Messages        []chatMessage     `json:"messages"`
	Model           string            `json:"model"`
	Stream          bool              `json:"stream"`
	Reasoning       *reasoningOptions `json:"reasoning,omitempty"`
	ReasoningEffort *string           `json:"reasoning_effort,omitempty"`
	Search          bool              `json:"search"`
	Tools           []openAITool      `json:"tools,omitempty"`
}

// ThinkingRequested reports whether the client payload opted into thinking:
// "reasoning": {"enabled": true} or any "reasoning_effort": "<string>".
func ThinkingRequested(req ChatRequest) bool {
	if req.Reasoning != nil && req.Reasoning.Enabled {
		return true
	}
	return req.ReasoningEffort != nil
}

func (s *ProxyServer) handleChat(w http.ResponseWriter, r *http.Request) {
	var body ChatRequest
	err := decodeBody(w, r, &body)
	if err != nil {
		return
	}
	_, messages := w.(*messagesWriter)
	stream := body.Stream
	if stream {
		if _, ok := unwrap(w).(http.Flusher); !ok {
			writeError(w, "Streaming unsupported", "server_error", nil, 500)
			return
		}
	}
	if len(body.Messages) == 0 || body.MaxTokens < 0 {
		writeError(w, "messages required and max_tokens must be positive if supplied", "invalid_request_error", nil, 400)
		return
	}
	model, resErr := ResolveModel(body.Model)
	if resErr != nil {
		writeError(w, resErr.Error(), "invalid_request_error", "model_not_found", 400)
		return
	}
	pendingFiles, err := s.files.prepareWithFiles(r.Context(), &body)
	if err != nil {
		writeError(w, err.Error(), "invalid_request_error", nil, 400)
		return
	}
	thinking := model.DefaultThink || ThinkingRequested(body)
	var opt struct {
		Type string `json:"type"`
	}
	if len(body.Thinking) > 0 && string(body.Thinking) != "null" {
		if json.Unmarshal(body.Thinking, &opt) != nil {
			writeError(w, "expected a thinking object", "invalid_request_error", nil, 400)
			return
		}
		switch opt.Type {
		case "enabled", "adaptive":
			thinking = true
		case "disabled":
			thinking = false
		default:
			writeError(w, "invalid thinking type", "invalid_request_error", nil, 400)
			return
		}
	}
	if messages && len(body.Tools) > 0 && !agentMode {
		writeError(w, "Enable AGENT_MODE for DeepSeek tools", "invalid_request_error", nil, 400)
		return
	}
	useAgent := agentMode && requestUsesTools(body)
	search := model.DefaultSearch || body.Search
	prompt := conversationPrompt(body.Messages)
	if useAgent {
		prompt = buildAgentPrompt(body.Messages, body.Tools)
		search = false
	}
	if strings.TrimSpace(prompt) == "" {
		if len(pendingFiles) == 0 {
			writeError(w, "Empty prompt", "invalid_request_error", nil, 400)
			return
		}
		prompt = "Please analyze the attached file(s)."
	}

	// Capability gate: reject feature combinations the model does not support
	// before any upstream session or PoW work is spent.
	if capErr := model.ValidateCapabilities(search); capErr != nil {
		writeError(w, capErr.Error(), "invalid_request_error", "model_capability", 400)
		return
	}

	meter := s.stats.begin()
	defer meter.end()
	useHistory := s.getUseHistory()

	// Multi-token rotating/fallback path for stateless requests: every client
	// key in the account shares the same DEEPSEEK_TOKEN pool. Each request
	// rotates round-robin and fails over seamlessly if a token errors before
	// any response text is emitted.
	if !useHistory && s.tokens != nil && s.tokens.len() > 1 {
		s.handleMultiTokenChat(w, r, model, prompt, pendingFiles, thinking, search, stream, messages, useAgent, meter)
		return
	}

	var api *DeepSeekAPI
	if useHistory && s.tokens != nil && s.tokens.hasTokens() {
		s.hl.Lock()
		hIdx := s.histTokenIdx
		hID := s.histChatID
		s.hl.Unlock()
		if hID != "" {
			api, err = s.tokens.apiAt(hIdx)
		} else {
			_, api, err = s.tokens.pick(nil)
		}
	} else {
		api, err = s.getAPI()
	}
	if err != nil {
		writeError(w, err.Error(), "api_error", "missing_token", 503)
		return
	}

	// ── session acquisition (history=false path picks a flow) ──────────────
	var (
		chatID        string
		parID         any
		reuseLease    *Lease // stealth flow: the checked-out reusable session
		reuseIsEdit   bool   // stealth flow: true when the request rides an edit
		reusePromptID any    // stealth flow: message_id the edit targets
		pooled        bool   // legacy pool flow: retire via pool.Release
	)
	switch {
	case useHistory:
		if !s.lockHistory(w, r) {
			return
		}
		defer func() { <-s.historySlot }()
		chatID, parID = s.getHist()
		if chatID == "" {
			chatID, err = s.newHist(r.Context())
			parID = nil
			if err != nil {
				writeError(w, err.Error(), "upstream_error", nil, 502)
				return
			}
		}
	case s.sessionFlow.Stealth != nil:
		lease, acqErr := s.sessionFlow.Stealth.Begin(r.Context())
		if acqErr != nil {
			if errors.Is(acqErr, ErrReuseShuttingDown) {
				writeError(w, "server is shutting down", "server_error", "shutting_down", 503)
				return
			}
			if errors.Is(r.Context().Err(), context.DeadlineExceeded) {
				writeError(w, "Request timed out", "api_error", nil, 504)
				return
			}
			if r.Context().Err() != nil {
				return // client gone; nothing to answer
			}
			writeError(w, acqErr.Error(), "upstream_error", nil, 502)
			return
		}
		chatID = lease.SessionID()
		reuseLease = lease
		if mid := lease.MessageIDForEdit(); mid != nil {
			// The session already carries the first user message: this
			// request re-edits it instead of appending (the anti-bot reuse
			// path — no context accumulates, no session churn).
			reuseIsEdit = true
			reusePromptID = mid
		}
		// else: brand-new session — its first message rides /chat/completion
		// like a human opening a chat.
		parID = nil
	case s.sessionFlow.Pool != nil:
		// Legacy pool flow: take a pre-made session from the standing batch.
		id, acqErr := s.sessionFlow.Pool.Acquire(r.Context(), s.poolWait)
		switch {
		case acqErr == nil:
			chatID, pooled = id, true
			s.log.Printf("Pooled stateless session: %s (%d/%d ready)", chatID, len(s.sessionFlow.Pool.ready), s.sessionFlow.Pool.size)
		case errors.Is(acqErr, ErrPoolTimeout):
			chatID, err = api.CreateChatSession(r.Context())
			if err != nil {
				writeError(w, err.Error(), "upstream_error", nil, 502)
				return
			}
			s.log.Printf("Stateless session (pool busy, created on demand): %s", chatID)
		default: // ErrPoolClosing, or the request's client went away
			if errors.Is(r.Context().Err(), context.DeadlineExceeded) {
				writeError(w, "Request timed out", "api_error", nil, 504)
				return
			}
			if errors.Is(acqErr, context.Canceled) || r.Context().Err() != nil {
				return // client gone; nothing to answer
			}
			writeError(w, "server is shutting down", "server_error", "shutting_down", 503)
			return
		}
		parID = nil
	default:
		chatID, err = api.CreateChatSession(r.Context())
		parID = nil
		if err != nil {
			writeError(w, err.Error(), "upstream_error", nil, 502)
			return
		}
		s.log.Printf("Stateless session: %s", chatID)
	}

	s.log.Printf("-> model=%-18s type=%-7s think=%-5v search=%-5v history=%-5v agent=%v",
		model.ID, model.Type, thinking, search, useHistory, useAgent)
	if reuseLease != nil {
		mode := "first completion"
		if reuseIsEdit {
			mode = "edit_message"
		}
		s.log.Printf("   reuse session %s: %s (edits left: %d)",
			chatID, mode, reuseLease.EditsRemaining())
	}

	// ── upload any native image/PDF attachments on this token ──────────
	var refFileIDs []string
	if len(pendingFiles) > 0 {
		refFileIDs, err = uploadPendingFiles(r.Context(), api, pendingFiles)
		if err != nil {
			kind, status := errorType(err)
			writeError(w, err.Error(), kind, nil, status)
			return
		}
	}

	// ── run the completion ─────────────────────────────────────────────
	// The wire-format writers below are shared by every flow; the runner
	// closure picks the upstream call (completion vs edit_message).
	var run upstreamRunner
	if reuseLease != nil {
		runner, err2 := s.reuseRunner(api, reuseLease, reuseIsEdit, reusePromptID, prompt, refFileIDs, thinking, search, model)
		if err2 != nil {
			reuseLease.Abort()
			writeError(w, err2.Error(), "upstream_error", nil, 502)
			return
		}
		run = runner

	} else {
		params := ChatParams{
			ChatSessionID:   chatID,
			Prompt:          prompt,
			ParentMessageID: parID,
			RefFileIDs:      refFileIDs,
			ThinkingEnabled: thinking,
			SearchEnabled:   search,
			ModelType:       string(model.Type),
		}
		run = func(ctx context.Context, onChunk func(Chunk) bool) error {
			return api.ChatCompletion(ctx, params, onChunk)
		}
	}

	// Keep readiness and session events scoped to this request, even if
	// another client switches history modes while this stream is in flight.
	observed := func(ctx context.Context, emit func(Chunk) bool) error {
		return run(ctx, func(ch Chunk) bool {
			switch ch.Type {
			case "ready":
				if useHistory && ch.ResponseMessageID != nil {
					s.setHistPar(ch.ResponseMessageID)
				}
				if reuseLease != nil {
					reuseLease.ObserveReady(ch.RequestMessageID, ch.ResponseMessageID)
				}
			case "ban_edit":
				if reuseLease != nil {
					reuseLease.ObserveBanEdit()
				}
			}
			return emit(ch)
		})
	}
	streamErr := respond(w, r, observed, model.ID, stream, messages, useAgent, meter, countWords(prompt))
	// ── session retirement ──────────────────────────────────────────────
	// Stealth flow: Complete on success (consume one edit; rotate if the
	// budget is exhausted or the stream reported ban_edit), Abort otherwise.
	// A mid-stream client hangup (errWriteFailed) still counts as success —
	// the upstream edit completed; only its relay to the client died.
	// Legacy pool flow: pool-owned sessions are retired through the pool;
	// sessions created on demand and sync-mode sessions keep the legacy GC.
	if reuseLease != nil {
		switch {
		case streamErr == nil, errors.Is(streamErr, errWriteFailed):
			reuseLease.Complete()
		default:
			reuseLease.Abort()
		}
		return
	}
	if !useHistory && chatID != "" {
		if pooled {
			s.sessionFlow.Pool.Release(chatID)
		} else {
			s.gcSessions("stateless", chatID)
		}
	}
}

// upstreamRunner is one stateless completion against the DeepSeek backend:
// it streams chunks to onChunk (which returns true to stop early) and
// reports the terminal error. Both /chat/completion and /chat/edit_message
// implement it, so the OpenAI wire-format writers stay flow-agnostic.
type upstreamRunner func(ctx context.Context, onChunk func(Chunk) bool) error

// reuseRunner builds the upstream runner for the stealth reuse flow. The
// very first request on a fresh session uses /chat/completion (a human's
// first message); every later request re-edits the root message through
// /chat/edit_message (a human editing their own message — the sanctioned
// way to reuse a session without persisting context).
func (s *ProxyServer) reuseRunner(api *DeepSeekAPI, lease *Lease, isEdit bool, msgID any, prompt string, refFileIDs []string, thinking, search bool, model Model) (upstreamRunner, error) {
	if !isEdit {
		params := ChatParams{
			ChatSessionID:   lease.SessionID(),
			Prompt:          prompt,
			ParentMessageID: nil,
			RefFileIDs:      refFileIDs,
			ThinkingEnabled: thinking,
			SearchEnabled:   search,
			ModelType:       string(model.Type),
		}
		return func(ctx context.Context, onChunk func(Chunk) bool) error {
			err := api.ChatCompletion(ctx, params, onChunk)
			if isSessionDeadError(err) {
				lease.MarkDead()
			}
			return err
		}, nil
	}
	if msgID == nil {
		return nil, APIError{Msg: "reuse: no message id to edit"}
	}
	params := EditChatParams{
		ChatSessionID:   lease.SessionID(),
		MessageID:       msgID,
		Prompt:          prompt,
		RefFileIDs:      refFileIDs,
		ThinkingEnabled: thinking,
		SearchEnabled:   search,
	}
	return func(ctx context.Context, onChunk func(Chunk) bool) error {
		err := api.EditChatMessage(ctx, params, onChunk)
		if isSessionDeadError(err) {
			lease.MarkDead()
		}
		return err
	}, nil
}

// handleMultiTokenChat handles stateless requests when multiple DeepSeek
// tokens are configured in DEEPSEEK_TOKEN=tok1,tok2,... It picks an idle
// token round-robin, reuses its stateless session via /chat/edit_message
// (skipping CreateChatSession on hits 2..6), overlaps CreateChatSession with
// PoW solving whenever a fresh session is needed, and fails over cleanly to
// the next token if an attempt fails before emitting any response chunks.
func (s *ProxyServer) handleMultiTokenChat(w http.ResponseWriter, r *http.Request, model Model, prompt string, pendingFiles []pendingFile, thinking, search, stream, messages, useAgent bool, meter *usageMeter) {
	run := func(ctx context.Context, emit func(Chunk) bool) error {
		tried := make(map[int]bool, s.tokens.len())
		var lastErr error
		for attempt := 0; attempt < s.tokens.len(); attempt++ {
			idx, api, err := s.tokens.pick(tried)
			if idx >= 0 {
				tried[idx] = true
			}
			if err != nil {
				lastErr = err
				if isRetryableTokenError(err) && ctx.Err() == nil {
					s.tokens.markBad(idx, err)
					continue
				}
				return err
			}

			// Non-blocking checkout of this token's reusable stateless session.
			slotSessID, editMsgID, hasSlot := s.tokens.acquireSlot(idx)
			chatID := slotSessID
			isEdit := hasSlot && slotSessID != "" && editMsgID != nil
			powHeader := ""
			var refFileIDs []string

			if !isEdit {
				// Overlap CreateChatSession with PoW solve (and native file
				// uploads if any) to shave latency off TTFT.
				var upErr error
				var upWg sync.WaitGroup
				if len(pendingFiles) > 0 {
					upWg.Add(1)
					go func() {
						defer upWg.Done()
						refFileIDs, upErr = uploadPendingFiles(ctx, api, pendingFiles)
					}()
				}
				chatID, powHeader, err = createSessionWithPow(ctx, api)
				upWg.Wait()
				if err == nil && upErr != nil {
					err = upErr
				}
				if err != nil {
					if hasSlot {
						if rid := s.tokens.releaseSlot(idx, slotSessID, nil, false, slotSessID != ""); rid != "" {
							s.gcSessionsWithAPI(api, "stateless-slot", rid)
						}
					}
					if chatID != "" {
						s.gcSessionsWithAPI(api, "stateless-pow-err", chatID)
					}
					lastErr = err
					if isRetryableTokenError(err) && ctx.Err() == nil {
						s.tokens.markBad(idx, err)
						s.log.Printf("[tokens] token #%d setup failed (%v); rotating", idx+1, err)
						continue
					}
					return err
				}
			} else if len(pendingFiles) > 0 {
				refFileIDs, err = uploadPendingFiles(ctx, api, pendingFiles)
				if err != nil {
					if rid := s.tokens.releaseSlot(idx, chatID, editMsgID, false, false); rid != "" {
						s.gcSessionsWithAPI(api, "stateless-slot", rid)
					}
					lastErr = err
					if isRetryableTokenError(err) && ctx.Err() == nil {
						s.tokens.markBad(idx, err)
						s.log.Printf("[tokens] token #%d file upload failed (%v); rotating", idx+1, err)
						continue
					}
					return err
				}
			}

			mode := "new+pow"
			if isEdit {
				mode = "reuse-edit"
			}
			s.log.Printf("-> token=%d/%d (%s) model=%-18s type=%-7s think=%-5v search=%-5v files=%d agent=%v",
				idx+1, s.tokens.len(), mode, model.ID, model.Type, thinking, search, len(refFileIDs), useAgent)

			var (
				emitted  bool
				banEdit  bool
				nextEdit any = editMsgID
			)
			onChunk := func(ch Chunk) bool {
				switch ch.Type {
				case "ready":
					if ch.RequestMessageID != nil {
						nextEdit = ch.RequestMessageID
					}
				case "ban_edit":
					banEdit = true
				case "content", "reasoning":
					emitted = true
				}
				return emit(ch)
			}

			if isEdit {
				err = api.EditChatMessage(ctx, EditChatParams{
					ChatSessionID:   chatID,
					MessageID:       editMsgID,
					Prompt:          prompt,
					RefFileIDs:      refFileIDs,
					ThinkingEnabled: thinking,
					SearchEnabled:   search,
				}, onChunk)
			} else {
				err = api.ChatCompletionWithPow(ctx, ChatParams{
					ChatSessionID:   chatID,
					Prompt:          prompt,
					ParentMessageID: nil,
					RefFileIDs:      refFileIDs,
					ThinkingEnabled: thinking,
					SearchEnabled:   search,
					ModelType:       string(model.Type),
				}, powHeader, onChunk)
			}

			okDone := err == nil || errors.Is(err, errWriteFailed)
			deadSess := isSessionDeadError(err)
			if hasSlot {
				rotate := banEdit || deadSess || (!okDone && !isEdit)
				if rid := s.tokens.releaseSlot(idx, chatID, nextEdit, okDone, rotate); rid != "" {
					s.gcSessionsWithAPI(api, "reuse-rotate", rid)
				}
			} else {
				s.gcSessionsWithAPI(api, "stateless", chatID)
			}

			if err == nil {
				return nil
			}
			lastErr = err
			if !emitted && (isRetryableTokenError(err) || deadSess) && ctx.Err() == nil {
				if !deadSess {
					s.tokens.markBad(idx, err)
				}
				s.log.Printf("[tokens] token #%d failed (%v); falling back to next token", idx+1, err)
				continue
			}
			return err
		}
		return lastErr
	}
	respond(w, r, run, model.ID, stream, messages, useAgent, meter, countWords(prompt))
}

// createSessionWithPow runs CreateChatSession and /chat/completion PoW
// challenge+solve concurrently. If PoW fails after the session is created,
// chatID is still returned so the caller can delete it without leaking.
func createSessionWithPow(ctx context.Context, api *DeepSeekAPI) (chatID, powHeader string, err error) {
	pctx, cancel := context.WithCancel(ctx)
	defer cancel()

	type powRes struct {
		header string
		err    error
	}
	powCh := make(chan powRes, 1)
	go func() {
		h, perr := api.solvePowFor(pctx, "/chat/completion")
		powCh <- powRes{header: h, err: perr}
	}()

	chatID, sessErr := api.CreateChatSession(pctx)
	if sessErr != nil {
		cancel()
		<-powCh
		return "", "", sessErr
	}
	pr := <-powCh
	if pr.err != nil {
		return chatID, "", pr.err
	}
	return chatID, pr.header, nil
}

// uploadPendingFiles uploads image/PDF attachments concurrently on the given
// DeepSeek token so their file IDs can be attached via ref_file_ids.
func uploadPendingFiles(ctx context.Context, api *DeepSeekAPI, files []pendingFile) ([]string, error) {
	if len(files) == 0 {
		return nil, nil
	}
	pctx, cancel := context.WithCancel(ctx)
	defer cancel()

	ids := make([]string, len(files))
	errs := make([]error, len(files))
	var wg sync.WaitGroup
	for i, pf := range files {
		wg.Add(1)
		go func(i int, pf pendingFile) {
			defer wg.Done()
			id, err := api.UploadFile(pctx, pf.Name, pf.Mime, pf.Data)
			if err != nil {
				errs[i] = err
				cancel()
				return
			}
			ids[i] = id
		}(i, pf)
	}
	wg.Wait()
	for _, err := range errs {
		if err != nil {
			return nil, err
		}
	}
	return ids, nil
}

func requestUsesTools(body ChatRequest) bool {
	if len(body.Tools) > 0 {
		return true
	}
	for _, m := range body.Messages {
		if m.Role == "tool" || len(m.ToolCalls) > 0 {
			return true
		}
	}
	return false
}

// ── helpers ──────────────────────────────────────────────────────────────────

// errWriteFailed marks a client-side write failure mid-stream (the client
// hung up): the response is unrecoverable, but the upstream run was healthy.
var errWriteFailed = errors.New("client went away mid-stream")

func (s *ProxyServer) lockHistory(w http.ResponseWriter, r *http.Request) bool {
	select {
	case s.historySlot <- struct{}{}:
		return true
	case <-r.Context().Done():
		writeError(w, "History queue timed out", "api_error", nil, 504)
		return false
	}
}

// ── helpers ──────────────────────────────────────────────────────────────────

func writeJSON(w http.ResponseWriter, status int, data any) {
	raw, err := json.Marshal(data)
	if err != nil {
		writeError(w, "Internal error", "server_error", nil, 500)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	if debugMode {
		debugDumpClientResponse(status, w.Header())

	}
	w.WriteHeader(status)
	w.Write(raw)
}

func writeError(w http.ResponseWriter, msg, etype string, code any, status int) {
	if debugMode {
		debugf("error %d (%s): %s", status, etype, msg)
	}
	if _, ok := w.(*messagesWriter); ok {
		writeJSON(w, status, messageError(msg, etype))
		return
	}
	writeJSON(w, status, map[string]any{
		"error": map[string]any{
			"message": msg,
			"type":    etype,
			"param":   nil,
			"code":    code,
		},
	})
}

func decodeBody(w http.ResponseWriter, r *http.Request, dst any) error {
	r.Body = http.MaxBytesReader(w, r.Body, 16<<20)
	raw, err := io.ReadAll(r.Body)
	if err != nil {
		var large *http.MaxBytesError
		if errors.As(err, &large) {
			writeError(w, "Request exceeds 16 MiB", "request_too_large", nil, 413)
			return err
		}
		writeError(w, fmt.Sprintf("Invalid JSON body: %v", err), "invalid_request_error", "invalid_json", 400)
		return err
	}
	if err := json.Unmarshal(raw, dst); err != nil {
		writeError(w, fmt.Sprintf("Invalid JSON body: %v", err), "invalid_request_error", "invalid_json", 400)
		return err
	}
	return nil
}

func toBool(v any) bool {
	switch t := v.(type) {
	case bool:
		return t
	case string:
		b, _ := strconv.ParseBool(t)
		return b
	}
	return false
}

func countWords(s string) int {
	return len(strings.Fields(s))
}

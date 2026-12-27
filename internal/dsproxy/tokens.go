package dsproxy

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"
)

// parseTokens splits a comma-separated DEEPSEEK_TOKEN value into individual
// tokens. Empty raw values return nil (public-only mode). Empty entries such
// as "tok1,,tok2" return an error without echoing secret values.
func parseTokens(raw, prefix string) ([]string, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil, nil
	}
	parts := strings.Split(raw, ",")
	tokens := make([]string, 0, len(parts))
	for _, part := range parts {
		tok := strings.TrimSpace(part)
		if tok == "" {
			return nil, fmt.Errorf("%sDEEPSEEK_TOKEN has an empty entry", prefix)
		}
		if strings.ContainsAny(tok, " \t\r\n") {
			return nil, fmt.Errorf("%sDEEPSEEK_TOKEN entries must not contain whitespace", prefix)
		}
		tokens = append(tokens, tok)
	}
	return tokens, nil
}

// tokenSlot tracks one reusable stateless session per token so repeated
// requests skip CreateChatSession (and avoid create/delete churn) while
// remaining 100% stateless via /chat/edit_message.
type tokenSlot struct {
	mu             sync.Mutex
	busy           bool
	sessionID      string
	rootMessageID  any
	editsRemaining int
}

// tokenPool holds one or more DeepSeek web tokens shared by every client key
// belonging to the same account. Requests rotate round-robin across healthy
// tokens; tokens returning 429/401/Cloudflare errors enter a short cooldown
// so subsequent requests automatically skip them.
type tokenPool struct {
	mu         sync.Mutex
	tokens     []string
	cookieFile string
	apis       []*DeepSeekAPI
	apiErrs    []error
	apiSet     []bool
	cooldowns  []time.Time
	slots      []*tokenSlot
	next       int
}

func newTokenPool(tokens []string, cookieFile string) *tokenPool {
	n := len(tokens)
	slots := make([]*tokenSlot, n)
	for i := range slots {
		slots[i] = &tokenSlot{}
	}
	return &tokenPool{
		tokens:     tokens,
		cookieFile: cookieFile,
		apis:       make([]*DeepSeekAPI, n),
		apiErrs:    make([]error, n),
		apiSet:     make([]bool, n),
		cooldowns:  make([]time.Time, n),
		slots:      slots,
	}
}

func (p *tokenPool) hasTokens() bool { return p != nil && len(p.tokens) > 0 }
func (p *tokenPool) len() int {
	if p == nil {
		return 0
	}
	return len(p.tokens)
}

// apiAt lazily initializes and returns the DeepSeekAPI client for slot idx.
func (p *tokenPool) apiAt(idx int) (*DeepSeekAPI, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if idx < 0 || idx >= len(p.tokens) {
		return nil, errors.New("DeepSeek backend is not configured")
	}
	if !p.apiSet[idx] {
		p.apis[idx], p.apiErrs[idx] = newDeepSeekAPI(p.tokens[idx], p.cookieFile)
		p.apiSet[idx] = true
	}
	return p.apis[idx], p.apiErrs[idx]
}

// pick selects the next available token index in round-robin order, skipping
// slots currently on cooldown. If preferIdle is true, non-busy slots are
// preferred so concurrent requests fan out across tokens with zero blocking.
// If every slot is cooling down, it returns the one expiring soonest.
func (p *tokenPool) pick(exclude map[int]bool) (int, *DeepSeekAPI, error) {
	p.mu.Lock()
	n := len(p.tokens)
	if n == 0 {
		p.mu.Unlock()
		return -1, nil, errors.New("DeepSeek backend is not configured")
	}
	now := time.Now()
	chosen := -1
	for pass := 0; pass < 2 && chosen == -1; pass++ {
		for i := 0; i < n; i++ {
			idx := (p.next + i) % n
			if exclude[idx] {
				continue
			}
			if now.Before(p.cooldowns[idx]) {
				continue
			}
			if pass == 0 && p.slotBusy(idx) {
				continue
			}
			chosen = idx
			p.next = (idx + 1) % n
			break
		}
	}
	if chosen == -1 {
		// All eligible tokens are on cooldown; pick the one expiring soonest.
		var soonest time.Time
		for i := 0; i < n; i++ {
			idx := (p.next + i) % n
			if exclude[idx] {
				continue
			}
			if chosen == -1 || p.cooldowns[idx].Before(soonest) {
				chosen = idx
				soonest = p.cooldowns[idx]
			}
		}
		if chosen == -1 {
			p.mu.Unlock()
			return -1, nil, errors.New("all DeepSeek tokens failed")
		}
		p.next = (chosen + 1) % n
	}
	p.mu.Unlock()

	api, err := p.apiAt(chosen)
	return chosen, api, err
}

func (p *tokenPool) slotBusy(idx int) bool {
	if idx < 0 || idx >= len(p.slots) {
		return false
	}
	s := p.slots[idx]
	s.mu.Lock()
	busy := s.busy
	s.mu.Unlock()
	return busy
}

// acquireSlot tries to check out the reusable stateless session for token idx
// without blocking. If another request is already using that slot, it returns
// ok=false so the caller can use a fresh ephemeral session without waiting.
func (p *tokenPool) acquireSlot(idx int) (sessionID string, editMsgID any, ok bool) {
	if idx < 0 || idx >= len(p.slots) {
		return "", nil, false
	}
	s := p.slots[idx]
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.busy {
		return "", nil, false
	}
	s.busy = true
	return s.sessionID, s.rootMessageID, true
}

// releaseSlot updates or retires the reusable session for token idx. It returns
// any retired session ID that the caller should delete upstream off-path.
func (p *tokenPool) releaseSlot(idx int, sessionID string, nextEditMsgID any, success, rotate bool) (retireID string) {
	if idx < 0 || idx >= len(p.slots) {
		return ""
	}
	s := p.slots[idx]
	s.mu.Lock()
	defer s.mu.Unlock()
	s.busy = false
	if rotate || sessionID == "" {
		retireID = s.sessionID
		if retireID == "" {
			retireID = sessionID
		}
		s.sessionID = ""
		s.rootMessageID = nil
		s.editsRemaining = 0
		return retireID
	}
	if s.sessionID != sessionID {
		// Newly created session for this slot.
		s.sessionID = sessionID
		s.editsRemaining = reuseEditBudget
	}
	if nextEditMsgID != nil {
		s.rootMessageID = nextEditMsgID
	}
	if success {
		s.editsRemaining--
	}
	if s.editsRemaining <= 0 {
		retireID = s.sessionID
		s.sessionID = ""
		s.rootMessageID = nil
		s.editsRemaining = 0
	}
	return retireID
}

// shutdown deletes any idle reusable sessions across all token slots.
func (p *tokenPool) shutdown() {
	if p == nil {
		return
	}
	for idx, s := range p.slots {
		s.mu.Lock()
		id := s.sessionID
		s.sessionID = ""
		s.rootMessageID = nil
		s.editsRemaining = 0
		s.mu.Unlock()
		if id == "" {
			continue
		}
		if api, err := p.apiAt(idx); err == nil {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			_ = api.DeleteChatSession(ctx, id)
			cancel()
		}
	}
}

// markBad puts slot idx on a temporary cooldown based on the failure type.
func (p *tokenPool) markBad(idx int, err error) {
	if idx < 0 || err == nil {
		return
	}
	d := 15 * time.Second
	var auth AuthenticationError
	var rate RateLimitError
	var cf CloudflareError
	switch {
	case errors.As(err, &auth):
		d = 5 * time.Minute
	case errors.As(err, &rate):
		d = 60 * time.Second
	case errors.As(err, &cf):
		d = 30 * time.Second
	}
	p.mu.Lock()
	if idx < len(p.cooldowns) {
		p.cooldowns[idx] = time.Now().Add(d)
	}
	p.mu.Unlock()
}

// isRetryableTokenError reports whether failing over to a different DeepSeek
// token may succeed.
func isRetryableTokenError(err error) bool {
	if err == nil {
		return false
	}
	var auth AuthenticationError
	var rate RateLimitError
	var cf CloudflareError
	var netErr NetworkError
	var apiErr APIError
	switch {
	case errors.As(err, &auth), errors.As(err, &rate), errors.As(err, &cf), errors.As(err, &netErr):
		return true
	case errors.As(err, &apiErr):
		if apiErr.StatusCode == 401 || apiErr.StatusCode == 403 || apiErr.StatusCode == 429 || apiErr.StatusCode >= 500 {
			return true
		}
		if apiErr.StatusCode == 0 {
			msg := strings.ToLower(apiErr.Msg)
			return strings.Contains(msg, "session") || strings.Contains(msg, "challenge") || strings.Contains(msg, "token") || strings.Contains(msg, "invalid json")
		}
		return false
	default:
		return false
	}
}


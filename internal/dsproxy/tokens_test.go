package dsproxy

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
)

func TestParseTokens(t *testing.T) {
	got, err := parseTokens(" tok1 , tok2 , tok3 ", "")
	if err != nil || len(got) != 3 || got[0] != "tok1" || got[1] != "tok2" || got[2] != "tok3" {
		t.Fatalf("unexpected parseTokens result: %v %v", got, err)
	}
	if _, err := parseTokens("tok1,,tok2", ""); err == nil || strings.Contains(err.Error(), "tok1") {
		t.Fatalf("expected safe empty-entry error, got %v", err)
	}
	if _, err := parseTokens("tok 1", ""); err == nil {
		t.Fatal("expected whitespace error")
	}
	if empty, err := parseTokens("   ", ""); err != nil || len(empty) != 0 {
		t.Fatalf("expected empty list, got %v %v", empty, err)
	}
}

func TestMultiTokenRotationAndFallback(t *testing.T) {
	resetAccounts(t)
	t.Setenv("PROXY_API_KEY", "admin")
	t.Setenv("PROXY_API_KEYS", "user1,user2")
	t.Setenv("DEEPSEEK_TOKEN", "tokA,tokB,tokC")

	var mu sync.Mutex
	seen := []string{}
	failTokA := false

	upstream := newFakeUpstream()
	var createCount int
	var editCount int
	upstream.custom = func(_ *fakeUpstream, w http.ResponseWriter, r *http.Request) bool {
		if r.URL.Path == "/api/v0/chat_session/create" {
			mu.Lock()
			createCount++
			mu.Unlock()
			return false
		}
		if r.URL.Path != "/api/v0/chat/completion" && r.URL.Path != "/api/v0/chat/edit_message" {
			return false
		}
		tok := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
		mu.Lock()
		seen = append(seen, tok)
		if r.URL.Path == "/api/v0/chat/edit_message" {
			editCount++
		}
		shouldFail := failTokA && tok == "tokA"
		mu.Unlock()
		if shouldFail {
			w.WriteHeader(http.StatusTooManyRequests)
			fmt.Fprint(w, `{"error":"rate limited"}`)
			return true
		}
		fmt.Fprintf(w, `data: {"request_message_id":1,"response_message_id":2}

data: {"p":"response/content","o":"APPEND","v":%q}

data: {"p":"response/status","v":"FINISHED"}

`, "reply-from-"+tok)
		return true
	}
	server := httptest.NewServer(upstream)
	defer server.Close()
	old := swapBaseURL(server.URL + "/api/v0")
	defer swapBaseURL(old)

	group, err := serversFromEnv(testLogger())
	if err != nil {
		t.Fatal(err)
	}
	if len(group) != 3 {
		t.Fatalf("expected 3 client servers, got %d", len(group))
	}
	if group[0].tokens != group[1].tokens || group[1].tokens != group[2].tokens {
		t.Fatal("all client keys must share the same token pool")
	}

	const body = `{"model":"deepseek-v4.1-flash","messages":[{"role":"user","content":"hi"}]}`

	// Round-robin rotation across admin, user1, user2.
	for i, key := range []string{"admin", "user1", "user2"} {
		w := request(group, "POST", "/v1/chat/completions", body, key)
		want := fmt.Sprintf("reply-from-tok%c", 'A'+i)
		if w.Code != 200 || !strings.Contains(w.Body.String(), want) {
			t.Fatalf("req %d (%s): want %s, got %d %s", i, key, want, w.Code, w.Body.String())
		}
	}

	// Fallback when tokA hits 429: should transparently succeed on tokB.
	mu.Lock()
	failTokA = true
	seen = nil
	mu.Unlock()

	w := request(group, "POST", "/v1/chat/completions", body, "user1")
	if w.Code != 200 || !strings.Contains(w.Body.String(), "reply-from-tokB") {
		t.Fatalf("expected transparent fallback to tokB, got %d %s", w.Code, w.Body.String())
	}

	// Next request should skip tokA (on cooldown) and go straight to tokC via reused edit_message.
	w2 := request(group, "POST", "/v1/chat/completions", body, "user2")
	if w2.Code != 200 || !strings.Contains(w2.Body.String(), "reply-from-tokC") {
		t.Fatalf("expected tokA cooldown skip to tokC, got %d %s", w2.Code, w2.Body.String())
	}
	mu.Lock()
	cc, ec := createCount, editCount
	mu.Unlock()
	if cc != 3 || ec < 2 {
		t.Fatalf("expected 3 session creates and >=2 reused edits, got creates=%d edits=%d", cc, ec)
	}
	group.shutdown(true)
}

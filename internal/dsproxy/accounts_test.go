package dsproxy

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
)

func resetAccounts(t *testing.T) {
	t.Helper()
	for _, prefix := range []string{"", "A_", "B_"} {
		for _, v := range []string{"PROXY_API_KEY", "PROXY_API_KEYS", "DEEPSEEK_TOKEN"} {
			t.Setenv(prefix+v, "")
		}
	}
	t.Setenv("API_KEY", "")
	t.Setenv("PROXY_ACCOUNTS", "")
}
func TestKeyIsolation(t *testing.T) {
	resetAccounts(t)
	t.Setenv("PROXY_API_KEY", "test-proxy")
	t.Setenv("PROXY_API_KEYS", " second, third ")
	t.Setenv("DEEPSEEK_TOKEN", "shared-token")
	t.Setenv("PROXY_ACCOUNTS", "A")
	t.Setenv("A_PROXY_API_KEY", "other")
	t.Setenv("A_DEEPSEEK_TOKEN", "other-token")
	group, err := serversFromEnv(testLogger())
	if err != nil || len(group) != 4 {
		t.Fatal(err, len(group))
	}
	group.start(false, false)
	defer group.shutdown(true)
	if group[1].sessionFlow.Stealth == group[0].sessionFlow.Stealth {
		t.Fatal("client session state was shared")
	}
	if w := request(group, "POST", "/history", `{"enable":true}`, "test-proxy"); w.Code != 200 {
		t.Fatal(w.Body)
	}
	id := uploadFile(t, group, []byte("private"), 200)
	for i, key := range []string{"second", "third", "other"} {
		if group[i+1].getUseHistory() {
			t.Fatal("history toggle leaked")
		}
		if w := request(group, "POST", "/history", `{"enable":false}`, key); w.Code != 200 {
			t.Fatal(w.Body)
		}
		for _, method := range []string{"GET", "DELETE"} {
			if w := request(group, method, "/v1/files/"+id, "", key); w.Code != 404 {
				t.Fatal("file crossed key boundary", w.Code)
			}
		}
	}
	if !group[0].getUseHistory() || request(group, "GET", "/v1/files/"+id, "", "test-proxy").Code != 200 {
		t.Fatal("owner state changed")
	}
	for i, p := range group {
		api, err := p.getAPI()
		if err != nil {
			t.Fatal(err)
		}
		if i == 3 {
			if api.authToken != "other-token" || api.cookieFile != "cookies.A.json" {
				t.Fatal("wrong named credentials")
			}
		} else if api.authToken != "shared-token" || api.cookieFile != "cookies.json" {
			t.Fatal("wrong default credentials")
		}
	}
	r := httptest.NewRequest("POST", "/history", nil)
	r.Header.Set("Authorization", "Bearer second")
	r.Header.Set("X-Api-Key", "third")
	if group.authenticate(r) != nil {
		t.Fatal("accepted conflicting headers")
	}
	r.Header.Del("X-Api-Key")
	r.Header.Add("Authorization", "Bearer third")
	if group.authenticate(r) != nil {
		t.Fatal("accepted duplicate headers")
	}
}

func TestAccountRoutingAndDiscovery(t *testing.T) {
	resetAccounts(t)
	t.Setenv("PROXY_ACCOUNTS", "A,B")

	for _, name := range []string{"A", "B"} {
		t.Setenv(name+"_PROXY_API_KEYS", "client-"+name)
		t.Setenv(name+"_DEEPSEEK_TOKEN", "backend-"+name)
	}
	upstream := newFakeUpstream()
	upstream.custom = func(_ *fakeUpstream, w http.ResponseWriter, r *http.Request) bool {
		if !strings.HasPrefix(r.URL.Path, "/api/v0/") || r.Header.Get("X-Api-Key") != "" {
			t.Error("unexpected route or leaked client key")
		}
		if r.URL.Path != "/api/v0/chat/completion" && r.URL.Path != "/api/v0/chat/edit_message" {
			return false
		}
		name := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer backend-")
		if name != "A" && name != "B" {
			t.Error("missing DeepSeek credential")
		}
		fmt.Fprintf(w, `data: {"request_message_id":1,"response_message_id":2}

data: {"p":"response/content","o":"APPEND","v":%q}

data: {"p":"response/status","v":"FINISHED"}

`, name)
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
	group.start(false, false)
	defer group.shutdown(true)
	models := request(group, "GET", "/v1/models", "", "").Body.String()

	if strings.Count(models, `"id":"deepseek-v4.1-flash"`) != 1 {
		t.Fatal(models)
	}
	const body = `{"model":"deepseek-v4.1-flash","messages":[{"role":"user","content":"private prompt"}]}`
	var wg sync.WaitGroup
	for _, name := range []string{"A", "B"} {
		for _, path := range []string{"/v1/chat/completions", "/v1/messages"} {
			wg.Go(func() {
				w := request(group, "POST", path, body, "client-"+name)
				if w.Code != 200 || !strings.Contains(w.Body.String(), fmt.Sprintf("%q", name)) {
					t.Error(w.Code, w.Body)
				}
			})
		}
	}
	wg.Wait()
	if w := request(group, "POST", "/v1/messages", strings.Replace(body, "deepseek-v4.1-flash", "unconfigured", 1), "client-A"); w.Code != 400 {
		t.Fatal("unexpected model accepted", w.Code)
	}
	for _, path := range []string{"/v1/usage", "/v1usage"} {
		w := request(group, "GET", path, "", "")
		var data object
		if json.Unmarshal(w.Body.Bytes(), &data) != nil || data["completed"] != float64(4) || data["total_tokens"] != float64(12) {
			t.Fatal(w.Body)
		}
		for _, secret := range []string{"backend-", "client-", "private prompt", "127.0.0.1"} {
			if strings.Contains(models+w.Body.String(), secret) {
				t.Fatal("private information in public metadata")
			}
		}
	}
}

func TestAccountValidation(t *testing.T) {
	for _, tc := range []struct {
		name string
		env  map[string]string
	}{
		{"duplicate", map[string]string{"PROXY_API_KEYS": "hidden,hidden"}},
		{"empty key", map[string]string{"PROXY_API_KEYS": "hidden,,test"}},
		{"across accounts", map[string]string{"PROXY_API_KEY": "hidden", "PROXY_ACCOUNTS": "A", "A_PROXY_API_KEY": "hidden", "A_DEEPSEEK_TOKEN": "secret"}},
		{"missing token", map[string]string{"PROXY_ACCOUNTS": "A", "A_PROXY_API_KEY": "hidden", "DEEPSEEK_TOKEN": "default"}},
		{"unknown account", map[string]string{"PROXY_ACCOUNTS": "../A"}},
		{"missing key", map[string]string{"PROXY_ACCOUNTS": "B", "B_DEEPSEEK_TOKEN": "secret"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			resetAccounts(t)
			for k, v := range tc.env {
				t.Setenv(k, v)
			}
			if _, err := serversFromEnv(testLogger()); err == nil || strings.Contains(err.Error(), "hidden") {
				t.Fatalf("unsafe validation result %v", err)
			}
		})
	}
}
func TestEmptyAccountConfig(t *testing.T) {
	resetAccounts(t)
	group, err := serversFromEnv(testLogger())
	if err != nil {
		t.Fatal(err)
	}
	if request(group, "GET", "/v1/models", "", "").Code != 200 || request(group, "POST", "/history", "{}", "").Code != 401 {
		t.Fatal("incorrect public-only mode")
	}
}

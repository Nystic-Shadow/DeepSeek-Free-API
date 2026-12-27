package dsproxy

import (
	"bufio"
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

func request(p http.Handler, method, path, body, key string) *httptest.ResponseRecorder {
	r := httptest.NewRequest(method, path, strings.NewReader(body))
	if key != "" {
		r.Header.Set("X-Api-Key", key)
	}
	w := httptest.NewRecorder()
	p.ServeHTTP(w, r)
	return w
}

func TestPrivateByDefault(t *testing.T) {
	for _, key := range []string{"", "secret"} {
		p := NewProxyServer(testLogger(), key)
		for _, path := range []string{"/v1/models", "/v1usage", "/v1/usage"} {
			w := request(p, "GET", path, "", "")
			if w.Code != 200 || strings.Contains(w.Body.String(), "secret") {
				t.Fatal(path, w.Code, w.Body.String())
			}
		}
		for _, path := range []string{"/history", "/new", "/v1/files", "/v1/files/file-test", "/v1/messages", "/v1/chat/completions", "/v1/models", "/v1usage"} {
			for _, wrong := range []string{"", "incorrect"} {
				w := request(p, "POST", path, "{}", wrong)
				if w.Code != 401 {
					t.Fatal(path, w.Code)
				}
				if path == "/v1/messages" && !strings.Contains(w.Body.String(), `"type":"error"`) {
					t.Fatal(w.Body.String())
				}
			}
		}
	}
}

func uploadFile(t *testing.T, p http.Handler, raw []byte, want int) string {
	t.Helper()
	var b bytes.Buffer
	mw := multipart.NewWriter(&b)
	part, err := mw.CreateFormFile("file", "report.bin")
	if err != nil {
		t.Fatal(err)
	}
	part.Write(raw)
	mw.Close()
	r := httptest.NewRequest("POST", "/v1/files", &b)
	r.Header.Set("Content-Type", mw.FormDataContentType())
	r.Header.Set("Authorization", "Bearer test-proxy")
	w := httptest.NewRecorder()
	p.ServeHTTP(w, r)
	if w.Code != want {
		t.Fatalf("upload status %d %s", w.Code, w.Body.String())
	}
	var u upload
	if err := json.Unmarshal(w.Body.Bytes(), &u); err != nil {
		t.Fatal(err)
	}
	if want == 200 && (!strings.HasPrefix(u.ID, "file-") || u.Bytes != len(raw)) {
		t.Fatal(u)
	}
	return u.ID
}

func TestFileLifecycle(t *testing.T) {
	_, p, u := newReuseTestProxy(t)
	id := uploadFile(t, p, []byte("private document"), 200)
	path := "/v1/files/" + id
	if w := request(p, "GET", path, "", ""); w.Code != 401 {
		t.Fatal(w.Code)
	}
	if w := request(p, "GET", path, "", "test-proxy"); w.Code != 200 || strings.Contains(w.Body.String(), "private document") {
		t.Fatal(w.Code, w.Body)
	}
	for _, endpoint := range []string{"/v1/chat/completions", "/v1/messages"} {
		block := object{"type": "file", "file": object{"file_id": id}}
		if endpoint == "/v1/messages" {
			block = object{"type": "document", "source": object{"type": "file", "file_id": id}}
		}
		data := rawJSON(object{"system": "summarize", "messages": []object{{"role": "user", "content": []object{block, object{"type": "text", "text": "read"}}}}})
		w := request(p, "POST", endpoint, string(data), "test-proxy")
		if w.Code != 200 || !strings.Contains(w.Body.String(), "Hi there") {
			t.Fatal(w.Code, w.Body)
		}
		u.mu.Lock()
		prompt := u.chatCalls[len(u.chatCalls)-1].prompt
		u.mu.Unlock()
		if !strings.Contains(prompt, "private document") || !strings.Contains(prompt, "summarize") {
			t.Fatal(prompt)
		}
	}
	if w := request(p, "DELETE", path, "", "test-proxy"); w.Code != 200 {
		t.Fatal(w.Code)
	}
	if w := request(p, "GET", path, "", "test-proxy"); w.Code != 404 {
		t.Fatal(w.Code)
	}
	uploadFile(t, p, []byte{0, 1, 2}, 400)
	uploadFile(t, p, make([]byte, maxFile+1), 413)
	w := request(p, "GET", "/v1usage", "", "")
	if !strings.Contains(w.Body.String(), `"completed":2`) || strings.Contains(w.Body.String(), id) || strings.Contains(w.Body.String(), "private") {
		t.Fatal(w.Body)
	}
}

func TestThinkingAndStreamFormats(t *testing.T) {
	_, p, u := newReuseTestProxy(t)
	u.custom = func(_ *fakeUpstream, w http.ResponseWriter, r *http.Request) bool {
		if !strings.Contains(r.URL.Path, "/chat/") || strings.Contains(r.URL.Path, "challenge") {
			return false
		}
		var payload object
		json.NewDecoder(r.Body).Decode(&payload)
		if payload["thinking_enabled"] != true {
			t.Error("missing thinking flag")
		}
		fmt.Fprint(w, `data: {"request_message_id":1,"response_message_id":2}

data: {"v":{"response":{"fragments":[{"type":"THINK","content":"abc"}]}}}

data: {"p":"response/fragments","o":"APPEND","v":[{"type":"RESPONSE","content":"你好"}]}

data: {"p":"response/status","v":"FINISHED"}

`)
		return true
	}
	for _, endpoint := range []string{"/v1/chat/completions", "/v1/messages"} {
		for _, stream := range []bool{false, true} {
			body := fmt.Sprintf(`{"stream":%t,"thinking":{"type":"enabled"},"messages":[{"role":"user","content":"hello"}]}`, stream)
			w := request(p, "POST", endpoint, body, "test-proxy")
			text := w.Body.String()
			if w.Code != 200 || !strings.Contains(text, "你好") {
				t.Fatal(w.Code, text)
			}
			if endpoint == "/v1/messages" {
				if !strings.Contains(text, `"thinking":"abc"`) {
					t.Fatal(text)
				}
				if stream {
					pos := 0
					for _, name := range []string{"message_start", "content_block_start", "content_block_delta", "content_block_stop", "content_block_start", "content_block_delta", "content_block_stop", "message_delta", "message_stop"} {
						idx := strings.Index(text[pos:], "event: "+name+"\n")
						if idx < 0 {
							t.Fatal(text)
						}
						pos += idx + 1
					}
				}
			} else if !strings.Contains(text, `"reasoning_content":"abc"`) || !strings.Contains(text, `"thinking_content":"abc"`) || stream != strings.Contains(text, "data: [DONE]") {
				t.Fatal(text)
			}
		}
	}
}

func TestNoFalseSuccessOnTruncation(t *testing.T) {
	for _, native := range []bool{false, true} {
		w := httptest.NewRecorder()
		m := new(usageStats).begin()
		run := func(ctx context.Context, emit func(Chunk) bool) error {
			return consumeDeepSeek(strings.NewReader("data: {\"v\":\"partial\"}\n\n"), emit)
		}
		err := respond(w, httptest.NewRequest("POST", "/", nil), run, "test", true, native, false, m, 1)
		got := w.Body.String()
		if err == nil || m.success || !strings.Contains(got, "partial") || !strings.Contains(got, "error") || strings.Contains(got, "[DONE]") || strings.Contains(got, "message_stop") {
			t.Fatal(got)
		}
	}
}

func TestNativeImageUploadAndVisionRef(t *testing.T) {
	t.Setenv("LOCAL_EXTRACT", "false")
	_, p, upstream := newReuseTestProxy(t)
	var uploaded, sawRef int
	upstream.custom = func(_ *fakeUpstream, w http.ResponseWriter, r *http.Request) bool {
		switch r.URL.Path {
		case "/api/v0/file/upload_file":
			uploaded++
			fmt.Fprint(w, `{"code":0,"msg":"","data":{"biz_code":0,"biz_msg":"","biz_data":{"id":"file-vision-1","status":"PENDING"}}}`)
			return true
		case "/api/v0/file/fetch_files":
			fmt.Fprint(w, `{"code":0,"msg":"","data":{"biz_code":0,"biz_msg":"","biz_data":{"files":[{"id":"file-vision-1","status":"SUCCESS"}]}}}`)
			return true
		case "/api/v0/chat/completion", "/api/v0/chat/edit_message":
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			if refs, ok := body["ref_file_ids"].([]any); ok && len(refs) == 1 && refs[0] == "file-vision-1" {
				sawRef++
			}
			fmt.Fprint(w, "data: {\"request_message_id\":1,\"response_message_id\":2}\n\ndata: {\"p\":\"response/content\",\"o\":\"APPEND\",\"v\":\"seen image\"}\n\ndata: {\"p\":\"response/status\",\"v\":\"FINISHED\"}\n\n")
			return true
		}
		return false
	}
	const png = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNk+A8AAQUBAScY42YAAAAASUVORK5CYII="
	data, _ := base64.StdEncoding.DecodeString(png)
	id := uploadFile(t, p, data, 200)
	for _, tc := range []struct{ path, part string }{
		{"/v1/messages", `{"type":"image","source":{"type":"file","file_id":"` + id + `"}}`},
		{"/v1/chat/completions", `{"type":"image_url","image_url":{"url":"data:image/png;base64,` + png + `"}}`},
	} {
		w := request(p, "POST", tc.path, `{"messages":[{"role":"user","content":[`+tc.part+`]}]}`, "test-proxy")
		if w.Code != 200 || !strings.Contains(w.Body.String(), "seen image") {
			t.Fatal(tc.path, w.Code, w.Body.String())
		}
	}
	if uploaded != 2 || sawRef != 2 {
		t.Fatalf("expected 2 uploads and 2 ref_file_ids completions, got uploaded=%d sawRef=%d", uploaded, sawRef)
	}
}

func TestMessagesModelDiscovery(t *testing.T) {
	p := NewProxyServer(testLogger(), "")
	req := httptest.NewRequest("GET", "/v1/models", nil)
	req.Header.Set("anthropic-version", "2023-06-01")
	w := httptest.NewRecorder()
	p.ServeHTTP(w, req)
	var result struct {
		Data  []object `json:"data"`
		First string   `json:"first_id"`
		Last  string   `json:"last_id"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &result); err != nil || w.Code != 200 || len(result.Data) != len(modelRegistry) || result.First != DefaultModel().ID || result.Last != modelRegistry[len(modelRegistry)-1].ID || result.Data[0]["id"] != result.First || result.Data[0]["type"] != "model" {
		t.Fatal(w.Code, w.Body)
	}
}

func TestRealtimeDeepSeek(t *testing.T) {
	for _, endpoint := range []string{"/v1/chat/completions", "/v1/messages"} {
		t.Run(endpoint, func(t *testing.T) {
			release := make(chan struct{})
			var once sync.Once
			finish := func() { once.Do(func() { close(release) }) }

			ts, _, upstream := newReuseTestProxy(t)
			upstream.custom = func(_ *fakeUpstream, w http.ResponseWriter, r *http.Request) bool {
				if r.URL.Path != "/api/v0/chat/completion" {
					return false
				}
				fmt.Fprint(w, `data: {"p":"response/content","o":"APPEND","v":"first"}

`)
				w.(http.Flusher).Flush()
				select {
				case <-release:
				case <-r.Context().Done():
					return true
				}
				fmt.Fprint(w, `data: {"p":"response/status","v":"FINISHED"}

`)
				return true
			}
			defer finish()
			req, _ := http.NewRequest("POST", ts.URL+endpoint, strings.NewReader(`{"model":"deepseek-v4.1-flash","messages":[{"role":"user","content":"hello"}],"stream":true}`))
			req.Header.Set("X-Api-Key", "test-proxy")
			resp, err := (&http.Client{Timeout: 3 * time.Second}).Do(req)
			if err != nil {
				t.Fatal(err)
			}
			defer resp.Body.Close()
			if resp.Header.Get("X-Accel-Buffering") != "no" {
				t.Fatal(resp.Header)
			}
			s := bufio.NewScanner(resp.Body)
			flushed, done := false, false
			for s.Scan() {
				if strings.Contains(s.Text(), "first") {
					flushed = true
					finish()
				}
				if strings.Contains(s.Text(), "[DONE]") || strings.Contains(s.Text(), "event: message_stop") {
					done = true
				}
			}
			if !flushed || !done || s.Err() != nil {
				t.Fatalf("partial=%v done=%v err=%v", flushed, done, s.Err())
			}
		})
	}
}

func TestRejectInvalidAttachments(t *testing.T) {
	t.Setenv("LOCAL_EXTRACT", "false")
	p := NewProxyServer(testLogger(), "test-proxy")
	for _, part := range []string{
		`{"type":"image_url","image_url":{"url":"http://127.0.0.1/private"}}`,
		`{"type":"image","source":{"type":"base64","data":"YWJj","media_type":"image/png"}}`,
		`{"type":"file","file":{"file_id":"missing"}}`,
		`{"type":"audio"}`,
	} {
		w := request(p, "POST", "/v1/messages", `{"messages":[{"role":"user","content":[`+part+`]}]}`, "test-proxy")
		if w.Code != 400 {
			t.Fatal(part, w.Code, w.Body)
		}
	}
}

func TestConcurrentUsageAndAccess(t *testing.T) {
	_, p, _ := newReuseTestProxy(t)
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Go(func() {
			body := `{"model":"deepseek-v4.1-flash","messages":[{"role":"user","content":"hey"}]}`
			if w := request(p, "POST", "/v1/chat/completions", body, "test-proxy"); w.Code != 200 {
				t.Error(w.Code, w.Body)
			}
			if w := request(p, "GET", "/v1/usage", "", ""); w.Code != 200 {
				t.Error(w.Code)
			}
		})
	}
	wg.Wait()
	w := request(p, "GET", "/v1/usage", "", "")
	var data object
	if err := json.Unmarshal(w.Body.Bytes(), &data); err != nil || data["completed"] != float64(8) || data["total_tokens"] != float64(24) || data["in_flight"] != float64(0) {
		t.Fatal(w.Body)
	}
}

func TestMessagesAgentTool(t *testing.T) {
	for _, stream := range []bool{true, false} {
		w := httptest.NewRecorder()
		run := func(ctx context.Context, emit func(Chunk) bool) error {
			emit(Chunk{Type: "content", Content: `<<<TOOL_CALL>>>{"name":"lookup","arguments":{"city":"Delhi"}}<<<END_TOOL_CALL>>>`})
			return nil
		}
		meter := new(usageStats).begin()
		err := respond(w, httptest.NewRequest("POST", "/", nil), run, "test", stream, true, true, meter, 2)
		text := w.Body.String()
		if err != nil || !strings.Contains(text, `"stop_reason":"tool_use"`) || !strings.Contains(text, "Delhi") || strings.Contains(text, "TOOL_CALL") {
			t.Fatal(err, text)
		}
		if stream != strings.Contains(text, "input_json_delta") {
			t.Fatal(text)
		}
	}
}

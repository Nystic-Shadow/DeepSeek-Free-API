package dsproxy

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os/exec"
	"path"
	"strings"
	"sync"
	"time"
	"unicode/utf8"
)

const maxFile = 8 << 20

type upload struct {
	ID       string `json:"id"`
	Object   string `json:"object"`
	Filename string `json:"filename"`
	Mime     string `json:"mime_type"`
	Bytes    int    `json:"bytes"`
	Purpose  string `json:"purpose"`
	Created  int64  `json:"created_at"`
	Expires  int64  `json:"expires_at"`
	data     []byte
}
type fileStore struct {
	mu    sync.Mutex
	items map[string]*upload
	size  int
}

func (f *fileStore) remove(id string) {
	if item := f.items[id]; item != nil {
		f.size -= item.Bytes
		delete(f.items, id)
	}
}

func (f *fileStore) get(id string, del bool) *upload {
	f.mu.Lock()
	defer f.mu.Unlock()
	item := f.items[id]
	if item != nil && item.Expires <= time.Now().Unix() {
		f.remove(id)
		return nil
	}
	if del {
		f.remove(id)
	}
	return item
}

func (f *fileStore) save(item *upload) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.items) >= 128 || f.size+item.Bytes > 64<<20 {
		return false
	}
	if f.items == nil {
		f.items = make(map[string]*upload)
	}
	f.items[item.ID] = item
	f.size += item.Bytes
	id := item.ID
	time.AfterFunc(time.Hour, func() { f.get(id, true) })
	return true
}

func detect(data []byte) (string, error) {
	if len(data) == 0 || len(data) > maxFile {
		return "", errors.New("file must contain 1 byte to 8 MiB")
	}
	mime := http.DetectContentType(data)
	switch mime {
	case "image/jpeg", "image/png", "image/gif", "image/webp", "application/pdf":
		return mime, nil
	}
	if utf8.Valid(data) && !bytes.ContainsRune(data, 0) {
		return "text/plain", nil
	}
	return "", errors.New("unsupported file, use UTF-8 text, PDF, JPEG, PNG, GIF or WebP")
}

func (f *fileStore) serve(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	if r.URL.Path != "/v1/files" {
		if r.Method != "GET" && r.Method != "DELETE" {
			writeError(w, "Expected GET or DELETE", "invalid_request_error", nil, 405)
			return
		}
		id := strings.TrimPrefix(r.URL.Path, "/v1/files/")
		file := f.get(id, r.Method == "DELETE")
		if file == nil {
			writeError(w, "Unknown or expired file", "not_found_error", nil, 404)
			return
		}
		if r.Method == "DELETE" {
			writeJSON(w, 200, object{"id": id, "object": "file", "deleted": true})
			return
		}
		writeJSON(w, 200, file)
		return
	}
	if r.Method != "POST" {
		writeError(w, "Expected multipart POST", "invalid_request_error", nil, 405)
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, maxFile+(128<<10))
	if err := r.ParseMultipartForm(maxFile + (128 << 10)); err != nil {
		var large *http.MaxBytesError
		if errors.As(err, &large) {
			writeError(w, "File exceeds 8 MiB", "request_too_large", nil, 413)
		} else {
			writeError(w, "Invalid multipart body", "invalid_request_error", nil, 400)
		}
		return
	}
	defer r.MultipartForm.RemoveAll()
	if len(r.MultipartForm.File) != 1 || len(r.MultipartForm.File["file"]) != 1 {
		writeError(w, "Send one file field", "invalid_request_error", nil, 400)
		return
	}
	file, h, err := r.FormFile("file")
	if err != nil {
		writeError(w, "Missing file", "invalid_request_error", nil, 400)
		return
	}
	defer file.Close()
	if h.Size > maxFile {
		writeError(w, "File exceeds 8 MiB", "request_too_large", nil, 413)
		return
	}
	data, err := io.ReadAll(file)
	if err != nil {
		writeError(w, "Invalid upload", "invalid_request_error", nil, 400)
		return
	}
	mime, err := detect(data)
	if err != nil {
		writeError(w, err.Error(), "invalid_request_error", nil, 400)
		return
	}
	now := time.Now().Unix()
	purpose := r.PostForm.Get("purpose")
	if purpose == "" {
		purpose = "user_data"
	}
	item := &upload{ID: "file-" + randomHex(16), Object: "file", Filename: path.Base(strings.ReplaceAll(h.Filename, "\\", "/")), Mime: mime, Bytes: len(data), Purpose: purpose, Created: now, Expires: now + 3600, data: data}
	if !f.save(item) {
		writeError(w, "File storage full", "rate_limit_error", nil, 429)
		return
	}
	writeJSON(w, 200, item)
}

func conversationPrompt(messages []chatMessage) string {
	if len(messages) == 1 && messages[0].Role == "user" {
		return contentToText(messages[0].Content)
	}
	var b strings.Builder
	for _, m := range messages {
		fmt.Fprintf(&b, "[%s]\n%s\n", m.Role, contentToText(m.Content))
	}
	return b.String()
}

func rawJSON(v any) json.RawMessage { raw, _ := json.Marshal(v); return raw }
func asObject(v any) object         { obj, _ := v.(object); return obj }

type pendingFile struct {
	Name string
	Mime string
	Data []byte
}

func extForMime(mime string) string {
	switch mime {
	case "image/png":
		return ".png"
	case "image/jpeg":
		return ".jpg"
	case "image/gif":
		return ".gif"
	case "image/webp":
		return ".webp"
	case "application/pdf":
		return ".pdf"
	default:
		return ".bin"
	}
}

// prepare converts both protocols to DeepSeek text messages locally.
func (f *fileStore) prepare(ctx context.Context, body *ChatRequest) error {
	_, err := f.prepareWithFiles(ctx, body)
	return err
}

// prepareWithFiles converts both protocols to DeepSeek messages and returns
// binary image/PDF attachments to upload natively via DeepSeek's vision/file
// API (ref_file_ids). When LOCAL_EXTRACT=true, local OCR/pdftotext is used
// instead if explicitly preferred.
func (f *fileStore) prepareWithFiles(ctx context.Context, body *ChatRequest) ([]pendingFile, error) {
	if len(body.System) > 0 {
		body.Messages = append([]chatMessage{{Role: "system", Content: body.System}}, body.Messages...)
	}
	remaining := 16 << 20
	attachments := 0
	var pending []pendingFile
	var normalized []chatMessage
	for _, m := range body.Messages {
		switch m.Role {
		case "user", "assistant", "tool", "system", "developer":
		default:
			return nil, errors.New("invalid message role")
		}
		var plain string
		if json.Unmarshal(m.Content, &plain) == nil && (string(m.Content) != "null" || len(m.ToolCalls) > 0) {
			normalized = append(normalized, m)
			continue
		}
		var parts []object
		if json.Unmarshal(m.Content, &parts) != nil || len(parts) == 0 {
			return nil, errors.New("expected a string or nonempty array of content blocks")
		}
		var texts []string
		var results []chatMessage
		for _, part := range parts {
			kind := strVal(part, "type")
			switch kind {
			case "text", "input_text":
				text, ok := part["text"].(string)
				if !ok {
					return nil, errors.New("missing text")
				}
				texts = append(texts, text)
			case "image", "image_url", "input_image", "file", "input_file", "document":
				attachments++
				if attachments > 8 {
					return nil, errors.New("at most 8 attachments per request")
				}
				text, pf, err := f.attachment(ctx, part, &remaining)
				if err != nil {
					return nil, err
				}
				if pf != nil {
					pending = append(pending, *pf)
				}
				if text != "" {
					texts = append(texts, text)
				}
			case "thinking", "redacted_thinking":
				if m.Role != "assistant" {
					return nil, errors.New("thinking is only valid in assistant history")
				}
			case "tool_use":
				if !agentMode || m.Role != "assistant" {
					return nil, errors.New("unexpected tool_use block")
				}
				var call assistantToolCall
				call.ID = strVal(part, "id")
				call.Type = "function"
				call.Function.Name = strVal(part, "name")
				call.Function.Arguments = rawJSON(string(rawJSON(part["input"])))
				m.ToolCalls = append(m.ToolCalls, call)
			case "tool_result":
				if !agentMode || m.Role != "user" {
					return nil, errors.New("unexpected tool_result block")
				}
				results = append(results, chatMessage{Role: "tool", ToolCallID: strVal(part, "tool_use_id"), Content: rawJSON(part["content"])})
			default:
				return nil, fmt.Errorf("unsupported content block %q", kind)
			}
		}
		normalized = append(normalized, results...)
		if len(results) > 0 && len(texts) == 0 {
			continue
		}
		m.Content = rawJSON(strings.Join(texts, "\n"))
		normalized = append(normalized, m)
	}
	body.Messages = normalized
	return pending, nil
}

func (f *fileStore) attachment(ctx context.Context, p object, remaining *int) (string, *pendingFile, error) {
	kind := strVal(p, "type")
	image := strings.Contains(kind, "image")
	source := asObject(p["source"])
	if source == nil {
		source = asObject(p["file"])
	}
	if source == nil {
		source = p
	}
	id := strVal(source, "file_id")
	name := strVal(source, "filename")
	link := strVal(source, "url")
	if x, ok := p["image_url"].(string); ok {
		link = x
	} else if obj := asObject(p["image_url"]); obj != nil {
		link = strVal(obj, "url")
	}
	data := strVal(source, "data")
	if data == "" {
		data = strVal(source, "file_data")
	}
	if strings.HasPrefix(link, "data:") {
		data = link
		link = ""
	}
	declared := strVal(source, "media_type")
	var raw []byte
	switch {
	case id != "":
		file := f.get(id, false)
		if file == nil {
			return "", nil, errors.New("unknown or expired file_id")
		}
		if name == "" {
			name = file.Filename
		}
		raw = file.data
	case link != "":
		return "", nil, errors.New("remote URLs are unsupported. Upload the file or send base64 data")
	case strVal(source, "type") == "text":
		raw = []byte(data)
	default:
		if strings.HasPrefix(data, "data:") {
			header, b64, ok := strings.Cut(data[5:], ";base64,")
			if !ok {
				return "", nil, errors.New("expected a base64 data URL")
			}
			declared = header
			data = b64
		}
		var err error
		raw, err = base64.StdEncoding.DecodeString(data)
		if err != nil {
			return "", nil, errors.New("invalid base64 attachment")
		}
	}
	*remaining -= len(raw)
	if *remaining < 0 {
		return "", nil, errors.New("attachments exceed 16 MiB total")
	}
	mime, err := detect(raw)
	if err != nil {
		return "", nil, err
	}
	if image && !strings.HasPrefix(mime, "image/") {
		return "", nil, errors.New("expected image data")
	}
	if declared != "" && declared != mime && !(mime == "text/plain" && (strings.HasPrefix(declared, "text/") || declared == "application/json")) {
		return "", nil, errors.New("attachment media type mismatch")
	}
	if mime == "text/plain" {
		return string(raw), nil, nil
	}
	if boolEnv("LOCAL_EXTRACT") {
		text, err := extractText(ctx, mime, raw)
		return text, nil, err
	}
	if name == "" {
		name = "attachment" + extForMime(mime)
	}
	return "", &pendingFile{Name: path.Base(strings.ReplaceAll(name, "\\", "/")), Mime: mime, Data: raw}, nil
}

// Local extraction is opt-in because PDF and OCR utilities parse untrusted
// binary files. No filenames or arguments come from the client.
func extractText(ctx context.Context, mime string, data []byte) (string, error) {
	if !boolEnv("LOCAL_EXTRACT") {
		return "", errors.New("enable LOCAL_EXTRACT for image OCR and PDF text extraction")
	}
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, "tesseract", "stdin", "stdout")
	if mime == "application/pdf" {
		cmd = exec.CommandContext(ctx, "pdftotext", "-", "-")
	}
	cmd.Stdin = bytes.NewReader(data)
	stdout, err := cmd.StdoutPipe()
	if err != nil || cmd.Start() != nil {
		return "", errors.New("install tesseract for OCR or pdftotext for PDFs")
	}
	text, readErr := io.ReadAll(io.LimitReader(stdout, (1<<20)+1))
	if len(text) > 1<<20 || readErr != nil {
		cancel()
	}
	if err := cmd.Wait(); err != nil || ctx.Err() != nil || len(bytes.TrimSpace(text)) == 0 {
		return "", errors.New("no readable text extracted within the size and time limits")
	}
	return string(text), nil
}

package dsproxy

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"
	"unicode"
)

type object = map[string]any
type messagesWriter struct{ http.ResponseWriter }

func unwrap(w http.ResponseWriter) http.ResponseWriter {
	if m, ok := w.(*messagesWriter); ok {
		return m.ResponseWriter
	}
	return w
}

func messageError(msg, kind string) object {
	if kind == "server_error" || kind == "upstream_error" || kind == "cloudflare_error" {
		kind = "api_error"
	}
	return object{"type": "error", "error": object{"type": kind, "message": msg}}
}

// Public counters contain neither identifiers nor payloads. A request is
// counted once at admission, then finalized even if its client disconnects.
type usageStats struct {
	mu                                        sync.Mutex
	started, completed, failed, input, output int64
}
type usageMeter struct {
	stats         *usageStats
	input, output int
	success       bool
	inWord        bool
}

func (s *usageStats) begin() *usageMeter {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.started++
	return &usageMeter{stats: s}
}

func (m *usageMeter) end() {
	s := m.stats
	s.mu.Lock()
	defer s.mu.Unlock()
	if m.success {
		s.completed++
	} else {
		s.failed++
	}
	s.input += int64(m.input)
	s.output += int64(m.output)
}

func (s *usageStats) report(w http.ResponseWriter) {
	s.mu.Lock()
	data := object{
		"requests":      s.started,
		"completed":     s.completed,
		"failed":        s.failed,
		"in_flight":     s.started - s.completed - s.failed,
		"input_tokens":  s.input,
		"output_tokens": s.output,
		"total_tokens":  s.input + s.output,
		"estimated":     true,
		"scope":         "since_start",
	}
	s.mu.Unlock()
	w.Header().Set("Cache-Control", "no-store")
	writeJSON(w, 200, data)
}

// readEvents bounds individual events and treats a premature EOF as failure.
// DeepSeek must send the completion event before the connection closes.
func readEvents(r io.Reader, visit func([]byte) (bool, error)) error {
	const limit = 4 << 20
	scanner := bufio.NewScanner(r)
	scanner.Buffer(make([]byte, 4096), limit)
	var buf bytes.Buffer
	for scanner.Scan() {
		line := scanner.Bytes()
		if len(line) == 0 {
			if buf.Len() == 0 {
				continue
			}
			done, err := visit(buf.Bytes())
			if done || err != nil {
				return err
			}
			buf.Reset()
		} else if data, ok := bytes.CutPrefix(line, []byte("data:")); ok {
			if buf.Len()+len(data) > limit {
				return APIError{Msg: "Upstream event too large"}
			}
			if buf.Len() > 0 {
				buf.WriteByte('\n')
			}
			buf.Write(bytes.TrimPrefix(data, []byte(" ")))
		}
	}
	return APIError{Msg: "Upstream stream interrupted before completion"}
}

func streamHeaders(w http.ResponseWriter) {
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache, no-transform")
	w.Header().Set("X-Accel-Buffering", "no")
}

func event(w http.ResponseWriter, name string, data any) error {
	raw, err := json.Marshal(data)
	if err != nil {
		return err
	}
	prefix := ""
	if name != "" {
		prefix = "event: " + name + "\n"
	}
	if _, err = fmt.Fprintf(w, "%sdata: %s\n\n", prefix, raw); err != nil {
		return errWriteFailed
	}
	if http.NewResponseController(unwrap(w)).Flush() != nil {
		return errWriteFailed
	}
	return nil
}

// reply maintains a single ordered sequence of blocks. Streaming keeps only
// the active block's type and index, never the entire text.
type reply struct {
	w                         http.ResponseWriter
	model, id, kind           string
	created                   int64
	messages, stream, hasTool bool
	meter                     *usageMeter
	index                     int
	text, thinking            strings.Builder
	calls                     []object
	blocks                    []object
	err                       error
}

func (out *reply) send(name string, data object) {
	if out.err != nil {
		return
	}
	if name != "" {
		data["type"] = name
	}
	out.err = event(out.w, name, data)
}

func (out *reply) openAI(delta object, finish any) {
	out.send("", object{"id": out.id, "object": "chat.completion.chunk", "model": out.model, "created": out.created,
		"choices": []object{{"index": 0, "delta": delta, "finish_reason": finish}}})
}

func (out *reply) message(reason any) object {
	return object{"id": out.id, "type": "message", "model": out.model, "role": "assistant", "content": out.blocks, "stop_reason": reason, "stop_sequence": nil,
		"usage": object{"input_tokens": out.meter.input, "output_tokens": out.meter.output}}
}

func (out *reply) closeBlock() {
	if out.kind == "" {
		return
	}
	if out.stream {
		out.send("content_block_stop", object{"index": out.index})
	} else if out.kind != "tool_use" {
		out.blocks = append(out.blocks, object{"type": out.kind, out.kind: out.text.String()})
		out.text.Reset()
	}
	out.kind = ""
	out.index++
}

func (out *reply) part(kind, text string) {
	if text == "" || out.err != nil {
		return
	}
	if out.messages {
		if out.kind != kind {
			out.closeBlock()
			out.kind = kind
			if out.stream {
				out.send("content_block_start", object{"index": out.index, "content_block": object{"type": kind, kind: ""}})
			}
		}
		if out.stream {
			out.send("content_block_delta", object{"index": out.index, "delta": object{"type": kind + "_delta", kind: text}})
		} else {
			out.text.WriteString(text)
		}
	} else if kind == "thinking" {
		if out.stream {
			out.openAI(object{"reasoning_content": text, "thinking_content": text}, nil)
		} else {
			out.thinking.WriteString(text)
		}
	} else if out.stream {
		out.openAI(object{"content": text}, nil)
	} else {
		out.text.WriteString(text)
	}
}

func (out *reply) tool(call object) {
	out.hasTool = true
	if !out.messages {
		if out.stream {
			out.openAI(object{"tool_calls": []object{call}}, nil)
		} else {
			delete(call, "index")
			out.calls = append(out.calls, call)
		}
		return
	}
	out.closeBlock()
	fn := call["function"].(object)
	args := fn["arguments"].(string)
	block := object{"type": "tool_use", "id": call["id"], "name": fn["name"], "input": object{}}
	if out.stream {
		out.kind = "tool_use"
		out.send("content_block_start", object{"index": out.index, "content_block": block})
		out.send("content_block_delta", object{"index": out.index, "delta": object{"type": "input_json_delta", "partial_json": args}})
		out.closeBlock()
	} else {
		block["input"] = json.RawMessage(args)
		out.blocks = append(out.blocks, block)
	}
}

func (out *reply) parsed(p AgentParsedChunk) {
	out.part("text", p.Content)
	for _, call := range p.ToolCalls {
		out.tool(call)
	}
}

func (out *reply) finishResponse() {
	if out.messages {
		out.closeBlock()
		stop := "end_turn"
		if out.hasTool {
			stop = "tool_use"
		}
		if out.stream {
			out.send("message_delta", object{"delta": object{"stop_reason": stop, "stop_sequence": nil}, "usage": object{"output_tokens": out.meter.output}})
			out.send("message_stop", object{})
		} else {
			writeJSON(out.w, 200, out.message(stop))
		}
		return
	}
	stop := "stop"
	if out.hasTool {
		stop = "tool_calls"
	}
	if out.stream {
		out.openAI(object{}, stop)
		if out.err == nil {
			if _, err := io.WriteString(out.w, "data: [DONE]\n\n"); err != nil || http.NewResponseController(unwrap(out.w)).Flush() != nil {
				out.err = errWriteFailed
			}
		}
		return
	}
	msg := object{"role": "assistant", "content": out.text.String()}
	if out.thinking.Len() > 0 {
		msg["thinking_content"] = out.thinking.String()
		msg["reasoning_content"] = out.thinking.String()
	}
	if out.hasTool {
		msg["tool_calls"] = out.calls
	}
	writeJSON(out.w, 200, object{"id": out.id, "object": "chat.completion", "created": out.created, "model": out.model,
		"choices": []object{{"index": 0, "message": msg, "finish_reason": stop}},
		"usage":   object{"prompt_tokens": out.meter.input, "completion_tokens": out.meter.output, "total_tokens": out.meter.input + out.meter.output}})
}

func respond(w http.ResponseWriter, r *http.Request, run upstreamRunner, model string, stream, messages, agent bool, meter *usageMeter, input int) error {
	meter.input = input
	out := reply{w: w, model: model, created: time.Now().Unix(), messages: messages, stream: stream, meter: meter, blocks: []object{}}
	if messages {
		out.id = "msg_" + randomHex(16)
	} else {
		out.id = "chatcmpl-" + randomHex(16)
	}
	if stream {
		streamHeaders(w)
		if messages {
			out.send("message_start", object{"message": out.message(nil)})
		} else {
			out.openAI(object{"role": "assistant", "content": ""}, nil)
		}
		if out.err != nil {
			return out.err
		}
	}
	parser := &AgentStreamInterceptor{}
	var size int
	var lastKind string
	err := run(r.Context(), func(ch Chunk) bool {
		if ch.Type != "content" && ch.Type != "reasoning" {
			return false
		}
		size += len(ch.Content)
		if size > 16<<20 {
			out.err = APIError{Msg: "Response too large"}
			return true
		}
		if lastKind != ch.Type {
			meter.inWord = false
			lastKind = ch.Type
		}
		for _, c := range ch.Content {
			word := !unicode.IsSpace(c)
			if word && !meter.inWord {
				meter.output++
			}
			meter.inWord = word
		}
		if ch.Type == "reasoning" {
			out.part("thinking", ch.Content)
		} else if agent {
			out.parsed(parser.Feed(ch.Content))
		} else {
			out.part("text", ch.Content)
		}
		return out.err != nil
	})
	if out.err != nil {
		err = out.err
	}
	if errors.Is(r.Context().Err(), context.DeadlineExceeded) {
		err = context.DeadlineExceeded
	}
	if err != nil {
		if errors.Is(err, errWriteFailed) {
			return err
		}
		kind, status := errorType(err)
		if errors.Is(err, context.DeadlineExceeded) {
			kind, status = "api_error", 504
		}
		if !stream {
			writeError(w, err.Error(), kind, nil, status)
		} else if messages {
			event(w, "error", messageError(err.Error(), kind))
		} else {
			event(w, "", object{"error": object{"message": err.Error(), "type": kind}})
		}
		return err
	}
	if agent {
		out.parsed(parser.Finish())
	}
	out.finishResponse()
	meter.success = out.err == nil
	return out.err
}

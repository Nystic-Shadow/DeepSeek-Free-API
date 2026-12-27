package dsproxy

import (
	"fmt"
	"net/http"
	"os"
	"strings"
)

// Debug logs exclude credentials and request/response bodies.
var debugMode = false

// boolEnv parses truthy env values (1/true/yes/on, case-insensitive).
func boolEnv(key string) bool {
	switch strings.ToLower(strings.TrimSpace(os.Getenv(key))) {
	case "1", "true", "yes", "on":
		return true
	}
	return false
}

func debugf(format string, args ...any) {
	if !debugMode {
		return
	}
	fmt.Fprintf(os.Stderr, "\033[96m[DEBUG] "+format+"\033[0m\n", args...)
}

func debugEnabled() bool { return debugMode }

// debugDumpOutgoingRequest dumps an outgoing HTTP request to DeepSeek.
func debugDumpOutgoingRequest(method, url string, header http.Header, body []byte) {
	debugf("==> %s %s", method, url)
	debugf("request bytes: %d", len(body))
}

// debugDumpIncomingResponse dumps a completed upstream response.
func debugDumpIncomingResponse(status int, header http.Header, body []byte) {
	debugf("<== status: %d", status)
	debugf("response bytes: %d", len(body))
}

// debugDumpClientRequest dumps a client request received by the proxy.
func debugDumpClientRequest(r *http.Request, rawBody []byte) {
	debugf("<-- %s %s", r.Method, r.URL.Path)
}

// debugDumpClientResponse dumps what the proxy sends back to the client.
func debugDumpClientResponse(status int, header http.Header) {
	debugf("--> status: %d", status)
}

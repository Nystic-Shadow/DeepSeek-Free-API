package dsproxy

import (
	"context"
	"errors"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"
)

// Run loads credentials and client settings once before accepting traffic.
func Run() {
	envFile := loadDotEnv()

	debugMode = false
	agentMode = true
	syncMode := false
	legacyPool := false
	if raw, ok := os.LookupEnv("AGENT_MODE"); ok && strings.TrimSpace(raw) != "" {
		agentMode = boolEnv("AGENT_MODE")
	}
	for _, arg := range os.Args[1:] {
		switch arg {
		case "--debug":
			debugMode = true
		case "--agent-mode":
			agentMode = true
		case "--sync-mode":
			syncMode = true
		case "--legacy-pool":
			legacyPool = true
		}
	}
	if boolEnv("DEBUG") {
		debugMode = true
	}
	if boolEnv("SYNC_MODE") {
		syncMode = true
	}

	// SESSION_FLOW picks the stateless flow explicitly (env-var form of
	// the mode flags; the flags win when both are given).
	switch strings.ToLower(strings.TrimSpace(envOr("SESSION_FLOW", ""))) {
	case "stealth", "reuse", "edit":
		// nothing: this is the default
	case "pool", "legacy-pool", "async":
		legacyPool = true
	case "sync", "legacy", "per-request":
		syncMode = true
	}

	port := envOr("PORT", "3000")
	addr := net.JoinHostPort(envOr("HOST", "0.0.0.0"), port)
	logger := log.New(os.Stdout, "", log.LstdFlags)
	servers, err := serversFromEnv(logger)
	if err != nil {
		logger.Fatal(err)
	}
	logger.Print("DeepSeek backend | OpenAI and Anthropic client protocols")
	if !servers[0].hasKey {
		logger.Print("No proxy key configured. Only public endpoints are accessible.")
	}
	if envFile != "" {
		logger.Printf("  Env file  : %s", envFile)
	}
	logger.Printf("  Debug     : %v", debugMode)
	if agentMode {
		logger.Printf("  Agent mode: ENABLED (auto-activates when requests include tools)")
	} else {
		logger.Printf("  Agent mode: disabled")
	}

	servers.start(syncMode, legacyPool)

	logger.Printf("  Endpoints : POST /v1/chat/completions, /v1/messages, /v1/files")
	logger.Printf("              GET  /health, /v1/models, /v1/usage (public)")
	logger.Printf("              GET  /history?enable=true|false")
	logger.Printf("              POST /new")

	server := &http.Server{
		Addr:              addr,
		Handler:           servers,
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       60 * time.Second,
		IdleTimeout:       90 * time.Second,
		WriteTimeout:      6 * time.Minute,
	}

	// Start serving before blocking on signals.
	serveErr := make(chan error, 1)
	go func() {
		serveErr <- server.ListenAndServe()
	}()

	logger.Printf("Listening on http://%s/v1", addr)

	ctx, stopSignal := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stopSignal()

	select {
	case err := <-serveErr:
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Fatalf("server error: %v", err)
		}
	case <-ctx.Done():
		// Respectful stop (CTRL+C / SIGTERM). Re-arm default signal handling
		// so a second interrupt force-exits immediately.
		stopSignal()
		logger.Printf("Shutdown requested — draining connections and clearing all sessions...")

		drainCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		drainErr := server.Shutdown(drainCtx)
		if err := drainErr; err != nil {
			logger.Printf("drain deadline hit (%v); closing remaining connections", err)
			_ = server.Close()
		}
		cancel()

		servers.shutdown(drainErr == nil)
		logger.Printf("Shutdown complete.")
	}
}

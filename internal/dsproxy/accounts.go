package dsproxy

import (
	"crypto/sha256"
	"crypto/subtle"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"regexp"
	"strings"
	"time"
)

// Each client key has its own state. Only admission control and aggregate
// usage span clients. The routing table is immutable after startup.
type serverGroup []*ProxyServer

var accountName = regexp.MustCompile("^[A-Z][A-Z0-9_]{0,63}$")

func serversFromEnv(logger *log.Logger) (serverGroup, error) {
	prefixes := []string{""}
	accounts := strings.TrimSpace(os.Getenv("PROXY_ACCOUNTS"))
	if accounts != "" {
		seen := map[string]bool{}
		for _, part := range strings.Split(accounts, ",") {
			name := strings.TrimSpace(part)
			if !accountName.MatchString(name) || seen[name] {
				return nil, errors.New("PROXY_ACCOUNTS requires unique uppercase account names")
			}
			seen[name] = true
			prefixes = append(prefixes, name+"_")
		}
	}
	var servers serverGroup
	used := map[[32]byte]bool{}
	stats := &usageStats{}
	work := make(chan struct{}, 12)
	for _, prefix := range prefixes {
		keys := []string{}
		key := strings.TrimSpace(os.Getenv(prefix + "PROXY_API_KEY"))
		if prefix == "" && key == "" {
			key = strings.TrimSpace(os.Getenv("API_KEY"))
		}
		if key != "" {
			keys = append(keys, key)
		}
		if list := strings.TrimSpace(os.Getenv(prefix + "PROXY_API_KEYS")); list != "" {
			for _, part := range strings.Split(list, ",") {
				k := strings.TrimSpace(part)
				if k == "" {
					return nil, fmt.Errorf("%sPROXY_API_KEYS has an empty entry", prefix)
				}
				keys = append(keys, k)
			}
		}
		tokenList, err := parseTokens(os.Getenv(prefix+"DEEPSEEK_TOKEN"), prefix)
		if err != nil {
			return nil, err
		}
		if prefix != "" {
			if len(keys) == 0 {
				return nil, fmt.Errorf("missing %sPROXY_API_KEY or %sPROXY_API_KEYS", prefix, prefix)
			}
			if len(tokenList) == 0 {
				return nil, fmt.Errorf("missing %sDEEPSEEK_TOKEN", prefix)
			}
		}
		if len(keys) == 0 {
			// Preserve discovery when no private credentials are configured.
			if len(prefixes) > 1 {
				continue
			}
			keys = []string{""}
		}
		cookieFile := "cookies.json"
		if prefix != "" {
			cookieFile = "cookies." + strings.TrimSuffix(prefix, "_") + ".json"
		}
		pool := newTokenPool(tokenList, cookieFile)
		firstToken := ""
		if len(tokenList) > 0 {
			firstToken = tokenList[0]
		}
		for _, key := range keys {
			if strings.ContainsAny(key, " \t\r\n") {
				return nil, errors.New("client keys must not contain whitespace")
			}
			p := NewProxyServer(logger, key)
			if used[p.keyHash] {
				return nil, errors.New("duplicate proxy key. Each client key must have exactly one account")
			}
			used[p.keyHash] = true
			p.stats, p.work = stats, work
			p.token = firstToken
			p.tokens = pool
			p.cookieFile = cookieFile
			servers = append(servers, p)
		}
	}
	return servers, nil
}

// Reject ambiguous credentials rather than silently choosing a different
// account. Account selection never changes after authentication.
func (group serverGroup) authenticate(r *http.Request) *ProxyServer {
	if len(r.Header.Values("Authorization")) > 1 || len(r.Header.Values("X-Api-Key")) > 1 {
		return nil
	}
	key := r.Header.Get("X-Api-Key")
	if auth := r.Header.Get("Authorization"); auth != "" {
		scheme, value, ok := strings.Cut(auth, " ")
		if !ok || !strings.EqualFold(scheme, "Bearer") || key != "" && key != value {
			return nil
		}
		key = value
	}
	if key == "" {
		return nil
	}
	hash := sha256.Sum256([]byte(key))
	var selected *ProxyServer
	for _, p := range group {
		if p.hasKey && subtle.ConstantTimeCompare(hash[:], p.keyHash[:]) == 1 {
			selected = p
		}
	}
	return selected
}

func (group serverGroup) start(syncMode, legacyPool bool) {
	for _, p := range group {
		if !p.hasKey || p.token == "" {
			continue
		}
		switch {
		case syncMode:
			p.EnableSyncFlow()
		case legacyPool:
			size := intEnvOr("SESSION_POOL_SIZE", defaultPoolSize)
			wait := intEnvOr("SESSION_ACQUIRE_TIMEOUT", int(defaultPoolWait/time.Second))
			p.poolWait = time.Duration(max(0, wait)) * time.Second
			pool := NewSessionPool(p.log, &lazyBackend{s: p}, size)
			p.AttachSessionPool(pool)
			pool.Start()
		default:
			p.AttachReuseManager(NewReuseManager(p.log, &lazyReuseBackend{s: p}))
		}
	}
}

func (group serverGroup) shutdown(drained bool) {
	seenPools := map[*tokenPool]bool{}
	for _, p := range group {
		if pool := p.sessionFlow.Pool; pool != nil {
			pool.Shutdown()
		}
		if sessions := p.sessionFlow.Stealth; sessions != nil {
			sessions.Shutdown()
		}
		if p.tokens != nil && !seenPools[p.tokens] {
			seenPools[p.tokens] = true
			p.tokens.shutdown()
		}
	}
	if drained {
		for _, p := range group {
			p.cleanup.Wait()
			if sessions := p.sessionFlow.Stealth; sessions != nil {
				sessions.pending.Wait()
			}
		}
	}
}

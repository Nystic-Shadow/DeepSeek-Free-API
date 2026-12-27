package main

import (
	"encoding/hex"
	"os"
	"strings"
	"testing"
)

func TestInitEnv(t *testing.T) {
	path := t.TempDir() + "/.env"
	if err := initEnv(path); err != nil {
		t.Fatal(err)
	}
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	_, rest, ok := strings.Cut(string(b), "PROXY_API_KEY=")
	key, _, _ := strings.Cut(rest, "\n")
	raw, err := hex.DecodeString(key)
	if !ok || err != nil || len(raw) != 32 {
		t.Fatal("expected random proxy key")
	}
	if err := initEnv(path); !os.IsExist(err) {
		t.Fatal("existing .env must be preserved")
	}
}

package main

import (
	"crypto/rand"
	_ "embed"
	"encoding/hex"
	"fmt"
	"log"
	"os"
	"strings"

	"deepseek/internal/dsproxy"
)

//go:embed .env.example
var template string

func initEnv(path string) error {
	var key [32]byte
	if _, err := rand.Read(key[:]); err != nil {
		return err
	}
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return err
	}
	data := strings.Replace(strings.ReplaceAll(template, "\r\n", "\n"), "PROXY_API_KEY=\n", "PROXY_API_KEY="+hex.EncodeToString(key[:])+"\n", 1)
	if _, err = file.WriteString(data); err != nil {
		file.Close()
		return err
	}
	return file.Close()
}

func main() {
	if len(os.Args) == 2 && os.Args[1] == "--generate-key" {
		var key [32]byte
		if _, err := rand.Read(key[:]); err != nil {
			log.Fatal(err)
		}
		fmt.Println(hex.EncodeToString(key[:]))
		return
	}
	if len(os.Args) == 2 && os.Args[1] == "--init" {
		if err := initEnv(".env"); err != nil {
			log.Fatal(err)
		}
		fmt.Println("Created .env with a new proxy key. Set DEEPSEEK_TOKEN before sending chat requests.")
		return
	}
	dsproxy.Run()
}

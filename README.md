<p align="center">
  <img src="assets/hero.svg" alt="DeepSeek Proxy — OpenAI and Anthropic compatible Go proxy" width="100%" />
</p>

<p align="center">
  <a href="LICENSE"><img src="https://img.shields.io/badge/License-MIT-38bdf8?style=for-the-badge" alt="MIT License" /></a>
  <img src="https://img.shields.io/badge/Go-1.26.5%2B-00ADD8?style=for-the-badge&logo=go&logoColor=white" alt="Go 1.26.5+" />
  <img src="https://img.shields.io/badge/Docker-Ready-2496ED?style=for-the-badge&logo=docker&logoColor=white" alt="Docker Ready" />
  <img src="https://img.shields.io/badge/Linux%20%7C%20macOS%20%7C%20Windows-0f172a?style=for-the-badge" alt="Cross-Platform" />
</p>

<p align="center">
  A fast, zero-CGO Go proxy that turns <code>chat.deepseek.com</code> into an <b>OpenAI</b> and <b>Anthropic</b> compatible API — with rotating multi-token failover, native DeepSeek vision, HTTP/2 pooling, parallel PoW solving, and automatic tool calling for coding agents.
</p>

> **Disclaimer:** This project uses the unofficial DeepSeek web API, which may change or stop working at any time. Never commit `.env` or share your tokens.

---

## Architecture

<p align="center">
  <img src="assets/architecture.svg" alt="Request Pipeline and Failover Architecture" width="100%" />
</p>

- **Multi-token rotation & failover:** Pass `DEEPSEEK_TOKEN=tok1,tok2,tok3` to load-balance round-robin across accounts with automatic cooldown and failover on `429`, `401`, `INVALID_TOKEN`, Cloudflare, or setup errors.
- **Shared multi-key access:** Add extra client keys via `PROXY_API_KEYS=user1,user2` sharing the same token pool — remove a key and restart to revoke access. Local history and uploads stay isolated per key.
- **Low-latency session reuse & parallel PoW:** Reuses one stateless session per token via `/chat/edit_message` (up to 6 turns, zero cross-user memory), runs `CreateChatSession` + WASM PoW in parallel on cold turns, shares the compiled WASM module across tokens, and pools HTTP/2 connections.
- **Native Vision & PDFs:** Uploads OpenAI `image_url` base64 data URLs, Anthropic `image` blocks, `file_id` uploads, and PDFs directly to DeepSeek's `VISION` backend (`ref_file_ids`) — no Tesseract required.
- **Auto tool calling:** `AGENT_MODE` is **on by default** and activates only when requests include `tools`, `tool_calls`, or `tool` messages. Plain chat stays clean with web search available.

---

## Models

<p align="center">
  <img src="assets/models.svg" alt="Supported DeepSeek Proxy Model IDs" width="100%" />
</p>

You can also pass `reasoning: {"enabled": true}`, `reasoning_effort`, or `thinking: {"type": "enabled"}` on `deepseek-v4.1-flash`.

---

## Live Benchmarks

Measured over streaming SSE (`POST /v1/chat/completions`, ~4 chars/token estimate):

| Mode | TTFT | Generation TPS | Notes |
|---|---|---|---|
| `deepseek-v4.1-flash` (non-thinking) | `0.59s – 1.17s` | `151 – 168 tok/s` | Reused session hits ~0.59s TTFT |
| `deepseek-v4.1-flash-thinking` | `1.07s` | `134 – 290 tok/s` | Reasoning & answer split cleanly |
| `deepseek-v4.1-flash-web-search` | `1.80s` | `113 – 118 tok/s` | Live web results |
| Vision (`image_url` + tool call) | `4.72s – 5.67s` | — | Includes PoW + upload + vision parse |

---

## Quick Start

### 1. Docker on a Linux VPS (Recommended)

```bash
cp .env.example .env
# Edit .env and set DEEPSEEK_TOKEN and PROXY_API_KEY
docker compose up -d --build
curl http://127.0.0.1:3000/health
```

Put **Caddy** or **Nginx** in front with HTTPS. For Nginx, disable SSE buffering:

```nginx
proxy_buffering off;
proxy_read_timeout 360s;
```

### 2. Local PC or Direct Linux Binary

Requires **Go 1.26.5+** (`CGO_ENABLED=0`, no external dependencies).

```bash
# Linux / macOS
go build -trimpath -ldflags="-s -w" -o deepseek-proxy .
./deepseek-proxy --init   # skip if .env already exists
./deepseek-proxy
```

```powershell
# Windows (PowerShell)
go build -trimpath -ldflags="-s -w" -o deepseek-proxy.exe .
.\deepseek-proxy.exe --init   # skip if .env already exists
.\deepseek-proxy.exe
```

Cross-compile static Linux binaries from any OS:

```bash
GOOS=linux GOARCH=amd64 CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o deepseek-proxy .
GOOS=linux GOARCH=arm64 CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o deepseek-proxy .
```

---

## Configuration (`.env`)

```dotenv
# Single or comma-separated DeepSeek web tokens (auto-rotates & fails over)
DEEPSEEK_TOKEN=token1,token2

# Primary client key (required for protected endpoints)
PROXY_API_KEY=your-secret-key
# Optional extra client keys sharing the same token pool
PROXY_API_KEYS=user1-key,user2-key

# 127.0.0.1 for local PC only · 0.0.0.0 for VPS / Docker
HOST=127.0.0.1
PORT=3000

# Optional
AGENT_MODE=true      # Auto-activates for tool-calling agents
DEBUG=false          # Log request metadata and error messages
LOCAL_EXTRACT=false  # Set true only to force local Tesseract/Poppler OCR
```

Optional `cookies.json` (for Cloudflare challenges) is loaded from the working directory or next to the binary.

---

## Client Setup

| Client | Base URL | Auth |
|---|---|---|
| OpenAI SDK / Cline / OpenCode / OpenSky | `http://127.0.0.1:3000/v1` | `PROXY_API_KEY` (`Authorization: Bearer ...`) |
| Anthropic SDK / Claude Code | `http://127.0.0.1:3000` | `PROXY_API_KEY` (`x-api-key: ...`) |

---

## Endpoints

| Method & Path | Auth | Description |
|---|---|---|
| `GET /health`, `/healthz` | Public | Returns `{"status":"ok"}` |
| `GET /v1/models`, `/models` | Public | OpenAI or Anthropic model list |
| `GET /v1/models/{id}` | Public | Single model metadata (`404` if unknown) |
| `GET /v1/usage` | Public | Aggregate request counts & estimated tokens |
| `POST /v1/chat/completions` | Required | OpenAI JSON or SSE streaming |
| `POST /v1/messages` | Required | Anthropic Messages JSON or named SSE streaming |
| `POST /v1/files`, `GET/DELETE /v1/files/{id}` | Required | In-memory uploads (8 MiB/file, 1 h TTL) |
| `POST /history`, `GET /history?enable=true\|false` | Required | Toggle per-key conversation history |
| `POST /new` | Required | Rotate per-key history session |

---

## Development

```bash
go vet ./...
go test -count=1 ./...
```

---

<p align="center">
  <a href="LICENSE"><img src="assets/footer.svg" alt="MIT Licensed — Developed by Nystic Shadow" width="100%" /></a>
</p>

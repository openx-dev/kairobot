<p align="center">
  <img src="./docs/logo.svg" width="108" height="108" alt="KairoBot Logo" />
</p>

<h1 align="center">KairoBot — Open-Source Sovereign Personal AI Agent OS</h1>

<p align="center">
  <b>Delegable · Auditable · On-Device + Cloud Hybrid · Multilingual · Zero Third-Party Go Dependencies</b><br/>
  Inspired by <b>xAI GrokBot</b> (live multilingual intelligence, deep research, 7-agent parallel orchestration) &amp; <b>Meta Muse</b> (memory sovereignty, multi-day companion journeys, on-device neural voice)
</p>

<p align="center">
  <b>🌐 Languages:</b>
  <a href="./README.md"><b>English</b></a> ·
  <a href="./README_ZH.md">简体中文</a> ·
  <span>Built-in UI &amp; AI Support: <code>English</code> · <code>简体中文</code> · <code>繁體中文</code> · <code>日本語</code> · <code>한국어</code> · <code>Español</code> · <code>Français</code> · <code>Deutsch</code></span>
</p>

<p align="center">
  <a href="./docs/01_PRODUCT_OVERVIEW.md">Product Overview</a> ·
  <a href="./docs/02_ARCHITECTURE_DEEP_DIVE.md">Architecture Deep Dive</a> ·
  <a href="./docs/03_API_AND_PROTOCOL_REFERENCE.md">API &amp; Protocol Reference</a> ·
  <a href="./docs/04_SECONDARY_DEVELOPMENT_GUIDE.md">Developer Guide</a> ·
  <a href="./docs/05_BUILD_DEPLOY_AND_QA.md">Build, Deploy &amp; QA</a>
</p>

---

## Why KairoBot?

Most AI assistants remain trapped in a **blocking single-turn chat box**: when asked to run deep cross-language research, monitor global signals across timezones, triage real IMAP/SMTP inboxes and calendars, generate verified Word/Excel deliverables, or advance tasks while your phone screen is locked, they either lock the input bar, lack deterministic outbound write guardrails (risking prompt-injection exfiltration or accidental email sends), or lock you into a single proprietary cloud vendor.

**KairoBot** (conversational persona: **Kairo**, from *Kairos* — decisive intelligent action at the right moment) upgrades conversational chat into a **Sovereign Personal Delegation OS**:

- **Zero-Dependency Go 1.24 Microkernel (`cmd/musegrokd`, 16 `internal/` packages)**: Built strictly on the Go standard library (`CGO_ENABLED=0`) for instant cross-compilation, tiny static binaries, and zero supply-chain bloat across **macOS, Linux, Windows**, and **Android `arm64-v8a` (`libmusegrokd.so`)**.
- **Native 8-Language Globalization (`internal/i18n` + Adaptive Web Console + Android Per-App Locales)**:
  - Instant live switching across **English (`en-US`), Simplified Chinese (`zh-CN`), Traditional Chinese (`zh-TW`), Japanese (`ja-JP`), Korean (`ko-KR`), Spanish (`es-ES`), French (`fr-FR`), and German (`de-DE`)** with automatic browser/OS locale detection.
  - Propagates `X-App-Lang` / `Accept-Language` end-to-end into grounded daily briefings, 12 scene templates, Kairo's LLM system directives, Android notification channels, and Android native `TextToSpeech` voice locales.
- **12-State Durable DAG Run Engine (`internal/runtime`)**: Full lifecycle (`CREATED → PLANNING → QUEUED → RUNNING → WAIT_APPROVAL / WAIT_EXTERNAL / PAUSED / VERIFYING → SUCCEEDED / PARTIAL / UNKNOWN / FAILED`) with CAS optimistic locking and daemon crash recovery.
- **Deterministic `L0–L4` Policy Gate & Cryptographic Approvals (`internal/policy`)**: Outbound actions (`L3`) require explicit confirmation bound to a canonical `SHA-256 proposal_hash`, `revision`, and single-use `nonce` (`409 APPROVAL_MISMATCH` on parameter drift). Ambiguous post-send timeouts enter `UNKNOWN` for outbox receipt reconciliation instead of blind duplicate retries.
- **Sovereign Workspace Isolation & AES-256-GCM Vault (`internal/store`, `internal/vault`)**: Physical `personal` / `work` workspace isolation, candidate memory review queue, `<untrusted_data>` prompt-injection tainting, `OutboundDLP` secret blocking, and a 1-tap Global Emergency Kill Switch.
- **Verified OpenXML Deliverables (`internal/artifacts`)**: Pure-Go generation and structural validation of `.docx`, multi-sheet `.xlsx` (with `SUM` verification), `.pptx`, `.pdf`, `.csv`, and `.html` reports.
- **5-Protocol Model Router & Atomic Parent-Child Budget Ledger (`internal/router`)**: Native support for OpenAI-compatible, Anthropic Claude, Google Gemini, DeepSeek, Qwen, SiliconFlow, OpenClaw WS v3, and on-device hardware relays, with CGNAT/private-IP SSRF protection.
- **Android Native Host & Offline Neural ASR (`android-app/`)**: Integrates on-device **Sherpa-ONNX Paraformer** offline streaming speech recognition (zero cloud audio upload), run-scoped anti-freeze WakeLock & Expedited `JobService`, system share triage (`ACTION_SEND`), deep-linked notifications, and biometric verification.

---

## Live International Screenshots (`1200×2670` Mobile & Responsive Web)

| Discover & Global AI Analysis (`Discover`) | Async Delegation (`Chat`) | Composer Toolbox (`＋`) | `L3` Cryptographic Approval (`S06`) |
| :---: | :---: | :---: | :---: |
| ![Discover](./docs/screenshots/01_today_hub.png) | ![Chat](./docs/screenshots/02_delegate_slim.png) | ![Toolbox](./docs/screenshots/03_delegate_toolbox.png) | ![Approval](./docs/screenshots/04_s06_approval.png) |

| Durable Runs (`Tasks`) | Timezone Automations | `Me` Sovereignty & Model Hub | Memory Sovereignty |
| :---: | :---: | :---: | :---: |
| ![Tasks](./docs/screenshots/05_tasks_runs.png) | ![Automations](./docs/screenshots/06_tasks_automations.png) | ![Me](./docs/screenshots/07_me_sovereignty.png) | ![Memory](./docs/screenshots/08_memory_panel.png) |

| Model Router, BYOK & Budget | Verified `.DOCX` Report Preview | Verified `.XLSX` Sheet Preview | Connectors & `L0–L4` Policy |
| :---: | :---: | :---: | :---: |
| ![Models](./docs/screenshots/09_models_byok_ledger.png) | ![DOCX](./docs/screenshots/10_docx_rich_preview.png) | ![XLSX](./docs/screenshots/11_xlsx_table_preview.png) | ![Connectors](./docs/screenshots/12_connectors_catalog.png) |

---

## Quick Start (30 Seconds)

### Option A: Run on macOS / Linux / Windows Desktop
Requires only **Go 1.24+** (zero external databases or frontend bundlers):

```bash
make run
# Open http://127.0.0.1:18765 in your browser
```

Open **Me → Model Router, BYOK & Budget** to configure your API key in 1 tap (OpenAI, Anthropic Claude, Google Gemini, DeepSeek, Qwen, SiliconFlow, or local endpoints).

### Option B: Build Native Android APK (with Offline Neural Voice & 8 Locales)
Requires **Go 1.24+**, **JDK 17**, and **Android SDK (`compileSdk 36`)**:

```bash
# Optional: generate a custom release signing keystore (falls back to debug signing automatically)
make init-keystore

# Cross-compile arm64 Go microkernel (libmusegrokd.so) & assemble signed APK
make apk
# Output: dist/KairoBot_v8.0_release.apk

# Install onto a connected Android device
make install
```

### Option C: Multi-Tenant Cloud Docker Deployment (Desktop + Android Remote + iOS PWA)
```bash
cp .env.cloud.example .env
docker compose up -d --build
```

### Option D: Run Full Race Tests & 60-Gate Security / Acceptance Suites
```bash
# 18 Go packages with race detector
make test

# 37-gate acceptance & red-team suite + 11-gate UI state persistence audit + 12-gate multi-tenant cloud audit
make qa-suite
python3 scripts/v7_cloud_multitenant_audit.py
```

---

## Repository Structure

```text
kairobot/
├── cmd/
│   ├── musegrokd/main.go            # Sovereign daemon entrypoint (local & multi-tenant cloud modes)
│   └── kbprobe/main.go              # Live global knowledge & network diagnostic CLI
├── internal/
│   ├── i18n/                        # 8-language locale normalizer, catalog & LLM language directives
│   ├── agent/                       # Master Orchestrator, Companion JourneyEngine & local pixel vision
│   ├── runtime/                     # 12-state durable DAG Run engine, Planner, Skills & Automations
│   ├── artifacts/                   # Pure-Go OpenXML (.docx/.xlsx/.pptx) & PDF builder + validator
│   ├── connectors/                  # TLS IMAP/SMTP Email, Calendar, OAuth2+PKCE, Controlled Browser & MCP
│   ├── policy/                      # Deterministic L0-L4 risk gate, S06 SHA-256 approvals & OutboundDLP
│   ├── vault/                       # AES-256-GCM credential vault & short-lived opaque handle leases
│   ├── router/                      # 5-protocol LLM router, SSRF guard & atomic parent-child BudgetLedger
│   ├── tenant/                      # Multi-tenant physical workspace isolation & PBKDF2-SHA256 auth
│   ├── intel/                       # Multilingual global intelligence synthesis & deep article analysis
│   ├── knowledge/                   # Global/regional news, market quotes, weather & full-text extraction
│   ├── mcp/                         # Streamable HTTP (/mcp) & SSE (/sse) Model Context Protocol server
│   ├── store/                       # Atomic 0600 state persistence, scoped memories & CAS records
│   └── web/                         # Embedded 8-language responsive console, REST/SSE API & PWA assets
├── android-app/                     # Native Android host, Sherpa-ONNX offline ASR & 8-locale resources
├── deploy/Caddyfile                 # Zero-buffering SSE & automatic HTTPS reverse proxy configuration
└── scripts/                         # Automated acceptance, persistence & multi-tenant security audits
```

## License

Released under the [MIT License](./LICENSE) (or repository license terms). Built for personal AI sovereignty.

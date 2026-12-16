# Contributing Guide / 贡献与二次开发协作规范

Welcome to **KairoBot**! KairoBot is engineered around **Zero Third-Party Go Dependencies, Single-File Embedded Multilingual Web Console, and Deterministic Policy-Gated Execution** so individual developers and teams can compile and debug the full stack in under 5 minutes.

## 1. Prerequisites / 开发环境要求

| Component | Version | Purpose |
| :--- | :--- | :--- |
| **Go** | `1.24+` | Builds the `musegrokd` microkernel (`CGO_ENABLED=0`, 100% pure Go standard library) |
| **Python** | `3.9+` | Runs `scripts/v7_acceptance_suite.py` & security red-team regression gates (stdlib only) |
| **Node.js** *(optional)* | `18+` | Static JS syntax check (`node --check`) after editing `internal/web/assets/index.html` |
| **JDK 17 + Android SDK** *(optional)* | `JDK 17` / `API 36` | Required only when packaging the native Android APK (with offline Sherpa-ONNX neural ASR & 8 locales) |

## 2. Local Development Workflow / 本地开发工作流

```bash
# 1. Start desktop dev daemon (creates isolated ./.kairobot-data directory)
make run
# Open http://127.0.0.1:18765 to test the 8-language responsive Web Console

# 2. Run gofmt, go vet, and race-detector unit tests across all 18 packages
make test

# 3. Run the 37-gate end-to-end functional, multilingual & security red-team suite
make qa-suite
```

## 3. Architectural Guardrails / 架构红线约定

1. **Zero Third-Party Go Dependencies**: Keep `internal/*` strictly on the Go standard library unless thoroughly reviewed, preserving instant static cross-compilation across `darwin/arm64`, `linux/amd64`, `linux/arm64`, and `windows/amd64`.
2. **Zero Inline DOM Events & Zero Blocking Browser Dialogs**: Never use `window.confirm()`, `window.alert()`, or inline `onclick="..."` attributes in `internal/web/assets/index.html`. Route all interactions through global `data-action="..."` delegation and bottom sheets, and keep user-facing copy registered in the 8-language `I18N` / `internal/i18n` dictionaries.
3. **Every External Side Effect Must Pass `PolicyGate` & `ToolDispatcher`**: Declare accurate `L0–L4` risk tiers, require `action_id` idempotency keys, and return `AmbiguousSend: true` (`UNKNOWN` outbox reconciliation state) on post-send network timeouts rather than issuing blind duplicate retries.
4. **Strict Workspace & Tenant Isolation**: Every storage read/write must pass an explicit `workspaceID` (`personal` / `work`); cross-workspace access must return `store.ErrForbidden` with audit logging.

# Security Policy / 安全架构承诺与漏洞披露指南

**KairoBot** is a sovereign personal AI Agent OS capable of real connector read/write operations and durable background execution. Deterministic security boundaries are foundational — **no extension or fork should ever bypass `internal/policy` or `internal/vault`**.

## 1. Core Security Invariants / 核心内建安全防线

1. **Loopback-Only Default Binding (`127.0.0.1:18765`)**:
   - The daemon binds strictly to `127.0.0.1` by default; binding `--listen 0.0.0.0:18765` automatically enforces high-entropy `Bearer` token authentication and explicit `Origin` allowlists in `GuardMiddleware` (`internal/web/console.go`).
2. **Deterministic `L0–L4` Risk Tiers & Cryptographic Tamper-Proof Approvals (`PERM-02 / PERM-03 / AT-02`)**:
   - Outbound emails, calendar invitations, deletions, and financial actions are classified as `L3` by an independent Go policy gate (never by LLM prompts) and require an approval ticket bound to canonical `SHA-256 proposal_hash`, `revision`, and single-use `nonce`.
   - Any drift in recipient or payload rotates `proposal_hash` immediately; submitting a stale approval returns `409 APPROVAL_MISMATCH` with `0` external executions.
3. **AES-256-GCM Credential Vault & Opaque Handles (`internal/vault / SEC-02`)**:
   - OAuth tokens and BYOK API keys are encrypted at rest via `AES-256-GCM` (`0600` master key permissions).
   - Prompts, memory stores, frontend APIs, and audit logs circulate only opaque `credential_handle` references; memory and skill recorders actively reject plaintext passwords, private keys, seed phrases, and OTP codes.
4. **Untrusted Data Tainting & Outbound DLP (`internal/policy/guards.go / AT-06`)**:
   - External web pages, emails, and third-party documents are wrapped in `<untrusted_data>` tags with `Tainted=true`, preventing prompt-injection payloads from silently escalating to `L2/L3` write tools.
   - All outbound payloads pass `OutboundDLP`, blocking leaked `sk-*` keys, private keys, or vault secrets (`403 POLICY_DENIED`).
5. **Post-DNS SSRF Protection (`MOD-05 / SEC-03`)**:
   - Custom BYOK model probes and managed external MCP connectors validate resolved IP addresses after DNS lookup, blocking cloud metadata endpoints (`169.254.169.254`, CGNAT `100.64.0.0/10`), unauthorized loopback ports, and private intranet ranges.
6. **1-Tap Global Emergency Kill Switch (`PERM-05 / AT-10`)**:
   - `POST /api/v1/security/emergency-stop` immediately freezes all active run queues and scheduled automations, revokes active credential leases, guarantees `0` new outbound writes, and transitions in-flight unconfirmed actions to `UNKNOWN / VERIFYING` reconciliation.

## 2. Pre-Release Security Verification / 发布前安全门禁自检

Before publishing any custom build or deployment, run the full Go race detector and automated red-team verification suites:

```bash
make test
make qa-suite
python3 scripts/v7_cloud_multitenant_audit.py
```

Ensure **all gates pass with 0 failures** before shipping.

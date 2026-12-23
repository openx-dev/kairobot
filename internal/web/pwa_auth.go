package web

import (
	"bytes"
	"context"
	"errors"
	"image"
	"image/color"
	"image/png"
	"math"
	"net"
	"net/http"
	"os"
	"runtime"
	"strings"
	"sync"
	"time"

	"musegrok-local-linux/internal/i18n"
	"musegrok-local-linux/internal/router"
	"musegrok-local-linux/internal/store"
)

var (
	ErrCloudUserExists         = errors.New("该用户名已被注册，请更换其他用户名")
	ErrCloudInvalidUsername    = errors.New("用户名需为 3~32 位字母、数字或 . _ - 字符")
	ErrCloudWeakPassword       = errors.New("登录密码长度至少需要 6 位")
	ErrCloudInvalidCredentials = errors.New("用户名或密码错误")
	ErrCloudSessionInvalid     = errors.New("登录会话不存在或已过期，请重新登录")
)

// CloudUser represents the public identity of an authenticated multi-tenant cloud user.
type CloudUser struct {
	UserID      string `json:"user_id"`
	Username    string `json:"username"`
	DisplayName string `json:"display_name"`
}

// CloudAuthProvider decouples the HTTP dispatcher & auth endpoints from internal/tenant.Manager.
type CloudAuthProvider interface {
	Register(username, password, displayName string) (CloudUser, string, error)
	Login(username, password string) (CloudUser, string, error)
	Logout(token string) error
	ResolveSession(token string) (*CloudUser, http.Handler, bool, error)
	ActiveRunCount() int
	StopAll()
}

type cloudUserCtxKey struct{}

func withCloudUserContext(ctx context.Context, u CloudUser) context.Context {
	return context.WithValue(ctx, cloudUserCtxKey{}, u)
}

func cloudUserFromContext(ctx context.Context) (*CloudUser, bool) {
	if ctx == nil {
		return nil, false
	}
	u, ok := ctx.Value(cloudUserCtxKey{}).(CloudUser)
	if !ok {
		return nil, false
	}
	return &u, true
}

// ============================================================================
// Cross-Brand StepX :18792 Gateway Probe (30s TTL, 120ms dial timeout)
// ============================================================================

var (
	stepxProbeMu        sync.Mutex
	stepxProbeCheckedAt time.Time
	stepxProbeReachable bool
	stepxProbeAddr      = "127.0.0.1:18792"
)

func isStepXBuiltinGatewayReachable() bool {
	stepxProbeMu.Lock()
	ttl := 15 * time.Second
	if !stepxProbeReachable {
		ttl = 2 * time.Second
	}
	if !stepxProbeCheckedAt.IsZero() && time.Since(stepxProbeCheckedAt) < ttl {
		val := stepxProbeReachable
		stepxProbeMu.Unlock()
		return val
	}
	addr := stepxProbeAddr
	stepxProbeMu.Unlock()

	conn, err := net.DialTimeout("tcp", addr, 150*time.Millisecond)
	ok := err == nil
	if conn != nil {
		_ = conn.Close()
	}
	if !ok && addr == "127.0.0.1:18792" && strings.TrimSpace(os.Getenv("MUSEGROK_ANDROID_ID")) != "" {
		if c2, err2 := net.DialTimeout("tcp", "127.0.0.1:18789", 150*time.Millisecond); err2 == nil {
			ok = true
			_ = c2.Close()
		}
	}

	stepxProbeMu.Lock()
	stepxProbeReachable = ok
	stepxProbeCheckedAt = time.Now()
	stepxProbeMu.Unlock()
	return ok
}

// IsStepXBuiltinGatewayReachable exposes the cached 127.0.0.1:18792 probe for external callers & tests.
func IsStepXBuiltinGatewayReachable() bool {
	return isStepXBuiltinGatewayReachable()
}

// ComputeNeedsBYOKSetup returns true when StepX Neo local :18792 gateway is unavailable AND
// the active LLM config is still unconfigured stepx_builtin (or missing external API key on 127.0.0.1:18792).
func ComputeNeedsBYOKSetup(stepxDetected bool, st *store.Engine, mr *router.ModelRouter) bool {
	if stepxDetected {
		return false
	}
	if mr != nil {
		mode, _, activeBYOK := mr.GetDeploymentMode()
		if mode == router.ModeBYOK && strings.TrimSpace(activeBYOK) != "" {
			return false
		}
	}
	if st == nil {
		return strings.TrimSpace(os.Getenv("KAIROBOT_CLOUD_LLM_API_KEY")) == "" &&
			strings.TrimSpace(os.Getenv("XIAOLING_CLOUD_LLM_API_KEY")) == ""
	}
	cfg := st.GetLLMConfig()
	prov := strings.ToLower(strings.TrimSpace(cfg.Provider))
	base := strings.ToLower(strings.TrimSpace(cfg.BaseURL))
	key := strings.TrimSpace(cfg.APIKey)

	if prov == "" || prov == store.DefaultBuiltinProvider {
		return true
	}
	if strings.Contains(base, "127.0.0.1:18792") || strings.Contains(base, "localhost:18792") {
		if key == "" || key == store.DefaultBuiltinToken {
			return true
		}
	}
	if (key == "" || key == store.DefaultBuiltinToken) &&
		strings.TrimSpace(cfg.OpenClawToken) == "" &&
		prov != "self_hosted_runner" &&
		prov != "remote_custom" {
		return true
	}
	return false
}

func (c *Console) SetDeployConfig(mode, corsOrigins string) {
	m := strings.ToLower(strings.TrimSpace(mode))
	if m != "cloud" {
		m = "local"
	}
	c.deployMode = m
	c.corsOrigins = strings.TrimSpace(corsOrigins)
}

func (c *Console) DeployMode() string {
	if strings.EqualFold(strings.TrimSpace(c.deployMode), "cloud") {
		return "cloud"
	}
	return "local"
}

func (c *Console) RuntimeEnvironmentFlags() (deployMode string, stepxDetected bool, needsBYOK bool) {
	deployMode = c.DeployMode()
	stepxDetected = isStepXBuiltinGatewayReachable()
	needsBYOK = ComputeNeedsBYOKSetup(stepxDetected, c.store, c.modelRouter)
	return
}

// ============================================================================
// Token Extraction & Cookie Helpers
// ============================================================================

// ExtractCloudToken extracts the cloud session token in strict priority order:
// 1) Authorization: Bearer <token>
// 2) xl_session cookie
// 3) ?access_token=<token> query parameter
func ExtractCloudToken(r *http.Request) string {
	if r == nil {
		return ""
	}
	auth := strings.TrimSpace(r.Header.Get("Authorization"))
	if len(auth) > 7 && strings.EqualFold(auth[:7], "bearer ") {
		if tok := strings.TrimSpace(auth[7:]); tok != "" {
			return tok
		}
	}
	if ck, err := r.Cookie("xl_session"); err == nil {
		if tok := strings.TrimSpace(ck.Value); tok != "" {
			return tok
		}
	}
	if r.URL != nil {
		if tok := strings.TrimSpace(r.URL.Query().Get("access_token")); tok != "" {
			return tok
		}
	}
	return ""
}

func isHTTPSRequest(r *http.Request) bool {
	if r == nil {
		return false
	}
	if r.TLS != nil {
		return true
	}
	return strings.EqualFold(strings.TrimSpace(r.Header.Get("X-Forwarded-Proto")), "https")
}

func setCloudSessionCookie(w http.ResponseWriter, r *http.Request, token string) {
	http.SetCookie(w, &http.Cookie{
		Name:     "xl_session",
		Value:    token,
		Path:     "/",
		HttpOnly: true,
		SameSite: http.SameSiteLaxMode,
		MaxAge:   2592000, // 30 days
		Secure:   isHTTPSRequest(r),
	})
}

func clearCloudSessionCookie(w http.ResponseWriter, r *http.Request) {
	http.SetCookie(w, &http.Cookie{
		Name:     "xl_session",
		Value:    "",
		Path:     "/",
		HttpOnly: true,
		SameSite: http.SameSiteLaxMode,
		MaxAge:   -1,
		Secure:   isHTTPSRequest(r),
	})
}

// ============================================================================
// Local Console Auth Status & Logout Handlers
// ============================================================================

func (c *Console) handleV1AuthStatus(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	deployMode, stepxDetected, needsBYOK := c.RuntimeEnvironmentFlags()
	var userVal any = nil
	authReq := deployMode == "cloud"
	authed := deployMode != "cloud"
	if u, ok := cloudUserFromContext(r.Context()); ok && u != nil {
		userVal = u
		authed = true
	}
	writeJSON(w, r, http.StatusOK, map[string]any{
		"ok":                     true,
		"deploy_mode":            deployMode,
		"auth_required":          authReq,
		"authenticated":          authed,
		"stepx_gateway_detected": stepxDetected,
		"needs_byok_setup":       needsBYOK,
		"user":                   userVal,
	})
}

func (c *Console) handleV1AuthLogoutLocal(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	writeJSON(w, r, http.StatusOK, map[string]any{"ok": true})
}

// ============================================================================
// Cloud HTTP Dispatcher & Multi-Tenant Auth Endpoints
// ============================================================================

type CloudDispatcher struct {
	startedAt   time.Time
	auth        CloudAuthProvider
	corsOrigins []string
	allowAll    bool
}

// NewCloudDispatcher creates the multi-tenant HTTP ingress router for `-mode cloud`.
func NewCloudDispatcher(auth CloudAuthProvider, corsOrigins string) *CloudDispatcher {
	trimmed := strings.TrimSpace(corsOrigins)
	allowAll := trimmed == "" || trimmed == "*"
	var list []string
	if !allowAll {
		for _, part := range strings.Split(trimmed, ",") {
			p := strings.TrimSpace(part)
			if p == "*" {
				allowAll = true
				break
			}
			if p != "" {
				list = append(list, strings.TrimRight(p, "/"))
			}
		}
	}
	return &CloudDispatcher{
		startedAt:   time.Now(),
		auth:        auth,
		corsOrigins: list,
		allowAll:    allowAll,
	}
}

func (d *CloudDispatcher) applyCORS(w http.ResponseWriter, r *http.Request) {
	origin := ""
	if r != nil {
		origin = strings.TrimSpace(r.Header.Get("Origin"))
	}
	if d.allowAll {
		if origin != "" {
			w.Header().Set("Access-Control-Allow-Origin", origin)
			w.Header().Set("Vary", "Origin")
		} else {
			w.Header().Set("Access-Control-Allow-Origin", "*")
		}
		w.Header().Set("Access-Control-Allow-Credentials", "true")
	} else if origin != "" {
		normOrigin := strings.TrimRight(origin, "/")
		matched := false
		for _, allowed := range d.corsOrigins {
			if strings.EqualFold(allowed, normOrigin) {
				matched = true
				break
			}
		}
		if !matched && r != nil && r.Host != "" {
			scheme := "http"
			if isHTTPSRequest(r) {
				scheme = "https"
			}
			if strings.EqualFold(normOrigin, scheme+"://"+r.Host) {
				matched = true
			}
		}
		if matched {
			w.Header().Set("Access-Control-Allow-Origin", origin)
			w.Header().Set("Vary", "Origin")
			w.Header().Set("Access-Control-Allow-Credentials", "true")
		}
	}
	w.Header().Set("Access-Control-Allow-Headers", "Content-Type, Authorization, X-Workspace-ID, X-App-Lang, X-Kairobot-QA-Faults, X-Xiaoling-QA-Faults")
	w.Header().Set("Access-Control-Allow-Methods", "GET, POST, PATCH, PUT, DELETE, OPTIONS")
}

func (d *CloudDispatcher) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	d.applyCORS(w, r)
	if r.Method == http.MethodOptions {
		w.WriteHeader(http.StatusNoContent)
		return
	}
	lang := i18n.FromRequest(r)
	r = r.WithContext(i18n.WithContext(r.Context(), lang))

	path := r.URL.Path
	switch path {
	case "/", "/index.html":
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.Header().Set("Cache-Control", "no-store")
		_, _ = w.Write(consoleHTML)
		return
	case "/healthz":
		d.handleCloudHealth(w, r)
		return
	case "/manifest.json":
		ServePWAManifest(w, r)
		return
	case "/sw.js":
		ServePWAServiceWorker(w, r)
		return
	case "/icon.svg":
		ServePWAIconSVG(w, r)
		return
	case "/apple-touch-icon.png", "/favicon.ico":
		ServePWAAppleTouchIconPNG(w, r)
		return
	case "/api/v1/auth/status":
		d.handleCloudAuthStatus(w, r)
		return
	case "/api/v1/auth/register":
		d.handleCloudAuthRegister(w, r)
		return
	case "/api/v1/auth/login":
		d.handleCloudAuthLogin(w, r)
		return
	case "/api/v1/auth/logout":
		d.handleCloudAuthLogout(w, r)
		return
	}

	if strings.HasPrefix(path, "/api/") || path == "/mcp" || strings.HasPrefix(path, "/mcp/") || path == "/sse" || path == "/messages" {
		tok := ExtractCloudToken(r)
		if tok == "" || d.auth == nil {
			writeV1Error(w, r, http.StatusUnauthorized, "AUTH_REQUIRED", i18n.T(lang, "auth_required"), false, i18n.T(lang, "auth_required"))
			return
		}
		user, tenantHandler, _, err := d.auth.ResolveSession(tok)
		if err != nil || user == nil || tenantHandler == nil {
			writeV1Error(w, r, http.StatusUnauthorized, "AUTH_REQUIRED", i18n.T(lang, "auth_required"), false, i18n.T(lang, "auth_expired"))
			return
		}
		reqWithUser := r.WithContext(withCloudUserContext(r.Context(), *user))
		tenantHandler.ServeHTTP(w, reqWithUser)
		return
	}

	http.NotFound(w, r)
}

func (d *CloudDispatcher) handleCloudHealth(w http.ResponseWriter, r *http.Request) {
	activeRuns := 0
	if d.auth != nil {
		activeRuns = d.auth.ActiveRunCount()
	}
	writeJSON(w, r, http.StatusOK, map[string]any{
		"ok":                  true,
		"brand":               i18n.BrandName,
		"service":             "kairobot-agent",
		"version":             EngineVersion,
		"build_id":            EngineBuildID,
		"deploy_mode":         "cloud",
		"supported_languages": i18n.SupportedLanguages,
		"active_runs":         activeRuns,
		"pid":                 os.Getpid(),
		"arch":                runtime.GOOS + "/" + runtime.GOARCH,
		"uptime":              time.Since(d.startedAt).Round(time.Second).String(),
	})
}

func (d *CloudDispatcher) handleCloudAuthStatus(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	stepxDetected := isStepXBuiltinGatewayReachable()
	needsBYOK := ComputeNeedsBYOKSetup(stepxDetected, nil, nil)
	authed := false
	var userVal any = nil

	tok := ExtractCloudToken(r)
	if tok != "" && d.auth != nil {
		if user, _, tenantNeedsBYOK, err := d.auth.ResolveSession(tok); err == nil && user != nil {
			authed = true
			userVal = user
			needsBYOK = tenantNeedsBYOK
		}
	}

	writeJSON(w, r, http.StatusOK, map[string]any{
		"ok":                     true,
		"deploy_mode":            "cloud",
		"auth_required":          true,
		"authenticated":          authed,
		"stepx_gateway_detected": stepxDetected,
		"needs_byok_setup":       needsBYOK,
		"user":                   userVal,
	})
}

func (d *CloudDispatcher) handleCloudAuthRegister(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	if d.auth == nil {
		writeV1Error(w, r, http.StatusServiceUnavailable, "AUTH_UNAVAILABLE", "Cloud tenant manager not initialized", false, "")
		return
	}
	var body struct {
		Username    string `json:"username"`
		Password    string `json:"password"`
		DisplayName string `json:"display_name"`
	}
	if err := decodeBodyLimit(r, &body, 64*1024); err != nil {
		writeV1Error(w, r, http.StatusBadRequest, "BAD_REQUEST", "请求格式无效", false, "")
		return
	}
	user, token, err := d.auth.Register(body.Username, body.Password, body.DisplayName)
	if err != nil {
		switch {
		case errors.Is(err, ErrCloudUserExists):
			writeV1Error(w, r, http.StatusConflict, "USER_EXISTS", err.Error(), false, "请直接登录或更换用户名")
		case errors.Is(err, ErrCloudInvalidUsername):
			writeV1Error(w, r, http.StatusBadRequest, "INVALID_USERNAME", err.Error(), false, "请使用 3~32 位字母、数字或 . _ -")
		case errors.Is(err, ErrCloudWeakPassword):
			writeV1Error(w, r, http.StatusBadRequest, "WEAK_PASSWORD", err.Error(), false, "请设置至少 6 位密码")
		default:
			writeV1Error(w, r, http.StatusBadRequest, "REGISTER_FAILED", err.Error(), false, "")
		}
		return
	}
	setCloudSessionCookie(w, r, token)
	writeJSON(w, r, http.StatusCreated, map[string]any{
		"ok":    true,
		"token": token,
		"user":  user,
	})
}

func (d *CloudDispatcher) handleCloudAuthLogin(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	if d.auth == nil {
		writeV1Error(w, r, http.StatusServiceUnavailable, "AUTH_UNAVAILABLE", "Cloud tenant manager not initialized", false, "")
		return
	}
	var body struct {
		Username string `json:"username"`
		Password string `json:"password"`
	}
	if err := decodeBodyLimit(r, &body, 64*1024); err != nil {
		writeV1Error(w, r, http.StatusBadRequest, "BAD_REQUEST", "请求格式无效", false, "")
		return
	}
	user, token, err := d.auth.Login(body.Username, body.Password)
	if err != nil {
		writeV1Error(w, r, http.StatusUnauthorized, "INVALID_CREDENTIALS", "用户名或密码错误", false, "请核对用户名与密码")
		return
	}
	setCloudSessionCookie(w, r, token)
	writeJSON(w, r, http.StatusOK, map[string]any{
		"ok":    true,
		"token": token,
		"user":  user,
	})
}

func (d *CloudDispatcher) handleCloudAuthLogout(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	tok := ExtractCloudToken(r)
	if tok != "" && d.auth != nil {
		_ = d.auth.Logout(tok)
	}
	clearCloudSessionCookie(w, r)
	writeJSON(w, r, http.StatusOK, map[string]any{"ok": true})
}

// ============================================================================
// iOS Safari & Android Chrome Standalone PWA Assets
// ============================================================================

const pwaManifestJSON = `{
  "name": "KairoBot · Sovereign Personal AI Agent OS",
  "short_name": "KairoBot",
  "description": "KairoBot — Delegable, Auditable, On-Device + Cloud Sovereign Personal AI Agent OS",
  "start_url": "/",
  "scope": "/",
  "display": "standalone",
  "orientation": "portrait-primary",
  "background_color": "#0b1120",
  "theme_color": "#0b1120",
  "lang": "en-US",
  "icons": [
    {
      "src": "/icon.svg",
      "sizes": "any",
      "type": "image/svg+xml",
      "purpose": "any maskable"
    },
    {
      "src": "/apple-touch-icon.png",
      "sizes": "180x180",
      "type": "image/png",
      "purpose": "any"
    }
  ]
}
`

const pwaIconSVG = `<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 512 512" width="512" height="512" fill="none">
  <defs>
    <linearGradient id="kbBg" x1="36" y1="24" x2="476" y2="492" gradientUnits="userSpaceOnUse">
      <stop offset="0%" stop-color="#070C1A"/>
      <stop offset="52%" stop-color="#0E1834"/>
      <stop offset="100%" stop-color="#15264E"/>
    </linearGradient>
    <radialGradient id="kbGlow" cx="0" cy="0" r="1" gradientUnits="userSpaceOnUse" gradientTransform="translate(276 236) rotate(42) scale(238)">
      <stop offset="0%" stop-color="#38BDF8" stop-opacity="0.22"/>
      <stop offset="55%" stop-color="#6366F1" stop-opacity="0.09"/>
      <stop offset="100%" stop-color="#070C1A" stop-opacity="0"/>
    </radialGradient>
    <linearGradient id="kbRim" x1="40" y1="32" x2="472" y2="480" gradientUnits="userSpaceOnUse">
      <stop offset="0%" stop-color="#7DD3FC" stop-opacity="0.52"/>
      <stop offset="48%" stop-color="#818CF8" stop-opacity="0.24"/>
      <stop offset="100%" stop-color="#2DD4BF" stop-opacity="0.42"/>
    </linearGradient>
    <linearGradient id="kbOrbit" x1="104" y1="98" x2="404" y2="414" gradientUnits="userSpaceOnUse">
      <stop offset="0%" stop-color="#38BDF8"/>
      <stop offset="52%" stop-color="#818CF8"/>
      <stop offset="100%" stop-color="#2DD4BF"/>
    </linearGradient>
    <linearGradient id="kbPillar" x1="184" y1="146" x2="184" y2="366" gradientUnits="userSpaceOnUse">
      <stop offset="0%" stop-color="#FFFFFF"/>
      <stop offset="100%" stop-color="#CBD5E1"/>
    </linearGradient>
    <linearGradient id="kbWingTop" x1="218" y1="252" x2="346" y2="148" gradientUnits="userSpaceOnUse">
      <stop offset="0%" stop-color="#38BDF8"/>
      <stop offset="100%" stop-color="#818CF8"/>
    </linearGradient>
    <linearGradient id="kbWingBot" x1="218" y1="260" x2="348" y2="364" gradientUnits="userSpaceOnUse">
      <stop offset="0%" stop-color="#06B6D4"/>
      <stop offset="100%" stop-color="#2DD4BF"/>
    </linearGradient>
    <linearGradient id="kbSpark" x1="364" y1="226" x2="420" y2="286" gradientUnits="userSpaceOnUse">
      <stop offset="0%" stop-color="#FFFFFF"/>
      <stop offset="55%" stop-color="#7DD3FC"/>
      <stop offset="100%" stop-color="#2DD4BF"/>
    </linearGradient>
  </defs>
  <rect width="512" height="512" rx="116" fill="url(#kbBg)"/>
  <rect width="512" height="512" rx="116" fill="url(#kbGlow)"/>
  <rect x="6" y="6" width="500" height="500" rx="112" stroke="url(#kbRim)" stroke-width="4"/>
  <circle cx="252" cy="256" r="176" stroke="#38BDF8" stroke-opacity="0.11" stroke-width="2" stroke-dasharray="6 10"/>
  <path d="M 378 159 A 158 158 0 1 0 378 353" stroke="url(#kbOrbit)" stroke-width="20" stroke-linecap="round"/>
  <rect x="162" y="148" width="42" height="216" rx="15" fill="url(#kbPillar)"/>
  <path d="M 218 242 L 306 153 C 311 148 318 148 325 148 H 344 C 352 148 356 157 350 163 L 263 251 C 258 256 250 256 244 256 H 224 C 216 256 212 248 218 242 Z" fill="url(#kbWingTop)"/>
  <path d="M 244 256 C 250 256 258 256 263 261 L 350 349 C 356 355 352 364 344 364 H 325 C 318 364 311 364 306 359 L 218 270 C 212 264 216 256 224 256 H 244 Z" fill="url(#kbWingBot)"/>
  <path d="M 392 220 C 394.5 241 403 249.5 424 252 C 403 254.5 394.5 263 392 284 C 389.5 263 381 254.5 360 252 C 381 249.5 389.5 241 392 220 Z" fill="url(#kbSpark)"/>
</svg>
`

// Network-first pass-through Service Worker: never intercepts or caches /api/*, SSE streams, or MCP endpoints.
const pwaServiceWorkerJS = `const CACHE_NAME = 'kairobot-shell-v8.7';
const SHELL_ASSETS = ['/', '/manifest.json', '/icon.svg', '/apple-touch-icon.png'];

self.addEventListener('install', (event) => {
  self.skipWaiting();
  event.waitUntil(
    caches.open(CACHE_NAME).then((cache) => cache.addAll(SHELL_ASSETS)).catch(() => {})
  );
});

self.addEventListener('activate', (event) => {
  event.waitUntil(
    caches.keys().then((keys) =>
      Promise.all(keys.filter((k) => k !== CACHE_NAME).map((k) => caches.delete(k)))
    ).then(() => self.clients.claim())
  );
});

self.addEventListener('fetch', (event) => {
  const req = event.request;
  if (req.method !== 'GET') return;
  const url = new URL(req.url);
  if (
    url.origin !== self.location.origin ||
    url.pathname.startsWith('/api/') ||
    url.pathname.startsWith('/mcp') ||
    url.pathname === '/sse' ||
    url.pathname === '/messages' ||
    url.pathname === '/healthz' ||
    (req.headers.get('accept') || '').includes('text/event-stream')
  ) {
    return;
  }
  event.respondWith(
    fetch(req)
      .then((res) => {
        if (res && res.ok && res.type === 'basic') {
          const clone = res.clone();
          caches.open(CACHE_NAME).then((cache) => cache.put(req, clone)).catch(() => {});
        }
        return res;
      })
      .catch(() => caches.match(req))
  );
});
`

var (
	appleIconOnce sync.Once
	appleIconPNG  []byte
)

func getAppleTouchIconPNG() []byte {
	appleIconOnce.Do(func() {
		const sz = 180
		img := image.NewNRGBA(image.Rect(0, 0, sz, sz))
		cx, cy := 88.5, 90.0
		segDist := func(px, py, ax, ay, bx, by float64) float64 {
			vx, vy := bx-ax, by-ay
			wx, wy := px-ax, py-ay
			l2 := vx*vx + vy*vy
			t := 0.0
			if l2 > 0 {
				t = (wx*vx + wy*vy) / l2
				if t < 0 {
					t = 0
				} else if t > 1 {
					t = 1
				}
			}
			dx, dy := px-(ax+t*vx), py-(ay+t*vy)
			return math.Hypot(dx, dy)
		}
		for y := 0; y < sz; y++ {
			for x := 0; x < sz; x++ {
				fx, fy := float64(x), float64(y)
				tx := fx / float64(sz-1)
				ty := fy / float64(sz-1)
				t := (tx + ty) * 0.5
				r := uint8(7 + t*15)
				g := uint8(12 + t*26)
				b := uint8(26 + t*52)

				dx := fx - cx
				dy := fy - cy
				dist := math.Hypot(dx, dy)
				ang := math.Atan2(dy, dx) // -pi..pi, 0 is right

				// Kairos 270-degree Chronos orbital arc (open on right aperture -38..+38 deg)
				if math.Abs(dist-55.5) < 3.6 && math.Abs(ang) > 0.66 {
					r, g, b = 56, 189, 248
					if ty > 0.55 {
						r, g, b = 45, 212, 191
					} else if tx > 0.45 && ty < 0.45 {
						r, g, b = 129, 140, 248
					}
				}
				// Sculpted K left platinum pillar
				if fx >= 57.0 && fx <= 72.0 && fy >= 52.0 && fy <= 128.0 {
					r, g, b = 248, 250, 252
				}
				// Upper faceted prism wing
				if segDist(fx, fy, 79.0, 88.0, 116.0, 55.0) <= 6.8 {
					r, g, b = 96, 165, 250
				}
				// Lower faceted prism wing
				if segDist(fx, fy, 79.0, 92.0, 116.0, 125.0) <= 6.8 {
					r, g, b = 45, 212, 191
				}
				// Decisive Kairos 4-point spark at right aperture (138, 90)
				sdx := math.Abs(fx-138.0) / 11.5
				sdy := math.Abs(fy-90.0) / 11.5
				if math.Pow(sdx, 0.58)+math.Pow(sdy, 0.58) <= 1.0 {
					r, g, b = 224, 242, 254
				}
				img.SetNRGBA(x, y, color.NRGBA{R: r, G: g, B: b, A: 255})
			}
		}
		var buf bytes.Buffer
		_ = png.Encode(&buf, img)
		appleIconPNG = buf.Bytes()
	})
	return appleIconPNG
}

func ServePWAManifest(w http.ResponseWriter, r *http.Request) {
	setLocalCORS(w, r)
	w.Header().Set("Content-Type", "application/manifest+json; charset=utf-8")
	w.Header().Set("Cache-Control", "public, max-age=3600")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte(pwaManifestJSON))
}

func ServePWAIconSVG(w http.ResponseWriter, r *http.Request) {
	setLocalCORS(w, r)
	w.Header().Set("Content-Type", "image/svg+xml; charset=utf-8")
	w.Header().Set("Cache-Control", "public, max-age=86400")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte(pwaIconSVG))
}

func ServePWAAppleTouchIconPNG(w http.ResponseWriter, r *http.Request) {
	setLocalCORS(w, r)
	w.Header().Set("Content-Type", "image/png")
	w.Header().Set("Cache-Control", "public, max-age=86400")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(getAppleTouchIconPNG())
}

func ServePWAServiceWorker(w http.ResponseWriter, r *http.Request) {
	setLocalCORS(w, r)
	w.Header().Set("Content-Type", "application/javascript; charset=utf-8")
	w.Header().Set("Service-Worker-Allowed", "/")
	w.Header().Set("Cache-Control", "no-cache")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte(pwaServiceWorkerJS))
}

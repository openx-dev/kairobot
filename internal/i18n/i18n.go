package i18n

import (
	"context"
	"net/http"
	"strings"
	"unicode"
)

const (
	BrandName      = "KairoBot"
	AgentShortName = "Kairo"

	LangEN   = "en-US"
	LangZHCN = "zh-CN"
	LangZHTW = "zh-TW"
	LangJA   = "ja-JP"
	LangKO   = "ko-KR"
	LangES   = "es-ES"
	LangFR   = "fr-FR"
	LangDE   = "de-DE"
)

var SupportedLanguages = []string{
	LangEN,
	LangZHCN,
	LangZHTW,
	LangJA,
	LangKO,
	LangES,
	LangFR,
	LangDE,
}

type ctxLangKey struct{}

// WithContext attaches a normalized BCP-47 language tag to ctx.
func WithContext(ctx context.Context, lang string) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, ctxLangKey{}, Normalize(lang))
}

// FromContext extracts the active language from ctx, defaulting to en-US.
func FromContext(ctx context.Context) string {
	if ctx == nil {
		return LangEN
	}
	if v, ok := ctx.Value(ctxLangKey{}).(string); ok && v != "" {
		return Normalize(v)
	}
	return LangEN
}

// FromRequest resolves the preferred language from X-App-Lang, ?lang=, or Accept-Language.
func FromRequest(r *http.Request) string {
	if r == nil {
		return LangEN
	}
	if h := strings.TrimSpace(r.Header.Get("X-App-Lang")); h != "" {
		return Normalize(h)
	}
	if q := strings.TrimSpace(r.URL.Query().Get("lang")); q != "" {
		return Normalize(q)
	}
	if al := strings.TrimSpace(r.Header.Get("Accept-Language")); al != "" {
		first := strings.Split(al, ",")[0]
		first = strings.Split(first, ";")[0]
		return Normalize(first)
	}
	return LangEN
}

// Normalize maps arbitrary locale strings (e.g., "en", "zh-Hans", "zh-HK", "ja", "ko", "es-MX", "fr", "de")
// to one of the 8 supported canonical locale tags, defaulting to en-US.
func Normalize(raw string) string {
	s := strings.ToLower(strings.TrimSpace(strings.ReplaceAll(raw, "_", "-")))
	if s == "" {
		return LangEN
	}
	switch {
	case strings.HasPrefix(s, "zh-tw"), strings.HasPrefix(s, "zh-hk"), strings.HasPrefix(s, "zh-mo"), strings.Contains(s, "hant"):
		return LangZHTW
	case strings.HasPrefix(s, "zh"):
		return LangZHCN
	case strings.HasPrefix(s, "ja"):
		return LangJA
	case strings.HasPrefix(s, "ko"):
		return LangKO
	case strings.HasPrefix(s, "es"):
		return LangES
	case strings.HasPrefix(s, "fr"):
		return LangFR
	case strings.HasPrefix(s, "de"):
		return LangDE
	case strings.HasPrefix(s, "en"):
		return LangEN
	default:
		return LangEN
	}
}

// EffectiveReplyLang picks the most natural output language for an LLM turn:
// explicit Kana/Hangul/CJK scripts in the user's message are respected immediately,
// otherwise the active UI language (fallback) is used.
func EffectiveReplyLang(userMsg string, uiLang string) string {
	base := Normalize(uiLang)
	var hasHiraKata, hasHangul, hasHan, hasLatin bool
	for _, r := range userMsg {
		switch {
		case (r >= 0x3040 && r <= 0x30FF) || (r >= 0x31F0 && r <= 0x31FF):
			hasHiraKata = true
		case unicode.Is(unicode.Hangul, r):
			hasHangul = true
		case unicode.Is(unicode.Han, r):
			hasHan = true
		case (r >= 'A' && r <= 'Z') || (r >= 'a' && r <= 'z'):
			hasLatin = true
		}
	}
	if hasHiraKata {
		return LangJA
	}
	if hasHangul {
		return LangKO
	}
	if hasHan {
		if base == LangZHTW {
			return LangZHTW
		}
		return LangZHCN
	}
	if hasLatin && (base == LangZHCN || base == LangZHTW || base == LangJA || base == LangKO) {
		// Only override an explicit CJK App language setting to English when the user writes a full
		// multi-word Latin sentence (>= 4 words), not merely a product/model/ticker name like "GPT-5" or "OpenAI".
		latinWords := 0
		inWord := false
		for _, r := range userMsg {
			isAlpha := (r >= 'A' && r <= 'Z') || (r >= 'a' && r <= 'z')
			if isAlpha && !inWord {
				inWord = true
				latinWords++
			} else if !isAlpha {
				inWord = false
			}
		}
		if latinWords >= 4 {
			return LangEN
		}
	}
	return base
}

// LanguageDisplayName returns the human-readable language name for LLM system instructions.
func LanguageDisplayName(lang string) string {
	switch Normalize(lang) {
	case LangZHCN:
		return "Simplified Chinese (简体中文)"
	case LangZHTW:
		return "Traditional Chinese (繁體中文)"
	case LangJA:
		return "Japanese (日本語)"
	case LangKO:
		return "Korean (한국어)"
	case LangES:
		return "Spanish (Español)"
	case LangFR:
		return "French (Français)"
	case LangDE:
		return "German (Deutsch)"
	default:
		return "English"
	}
}

// PromptDirective returns a strict brand & language directive for LLM system prompts.
func PromptDirective(lang string) string {
	norm := Normalize(lang)
	langName := LanguageDisplayName(norm)
	return "\n\n[GLOBAL IDENTITY & MULTILINGUAL DIRECTIVE]:\n" +
		"- Your name is **KairoBot** (conversational short name: **Kairo**), an international sovereign Personal AI Agent OS inspired by Meta Muse & xAI GrokBot.\n" +
		"- NEVER call yourself '小灵助理', 'XiaoLing', or 'Amoo'. Always identify as **KairoBot** (or **Kairo**).\n" +
		"- Respond naturally, idiomatically, and fluently in **" + langName + "** (unless the user explicitly asks you to translate or write in another language)."
}

var catalog = map[string]map[string]string{
	LangEN: {
		"tagline":               "Delegable · Auditable · Sovereign Hybrid AI OS",
		"stage_thinking":        "Kairo is thinking…",
		"stage_vision":          "Kairo Vision is analyzing image details…",
		"stage_research":        "Kairo is synthesizing global multilingual sources…",
		"alarm_label":           "KairoBot Reminder",
		"timer_label":           "KairoBot Timer",
		"calendar_note":         "Scheduled automatically by KairoBot",
		"report_default_title":  "KairoBot Deep Research Report",
		"report_meta_prefix":    "KairoBot Research Deliverable · Generated at",
		"briefing_headline":     "KairoBot Grounded Daily Briefing",
		"briefing_no_conflicts": "No calendar conflicts detected today; deep-work blocks are clear.",
		"auth_required":         "Please sign in to your KairoBot Cloud Sovereign account",
		"auth_expired":          "Session expired. Please sign in again.",
		"auth_user_exists":      "Username is already taken. Please choose another.",
		"auth_invalid_user":     "Username must be 3–32 characters (letters, digits, . _ -).",
		"auth_weak_pass":        "Password must be at least 6 characters.",
		"auth_bad_creds":        "Invalid username or password.",
	},
	LangZHCN: {
		"tagline":               "可托付 · 可审计 · 端云主权个人 AI OS",
		"stage_thinking":        "Kairo 正在思考回复…",
		"stage_vision":          "Kairo 视觉引擎正在解析图像细节…",
		"stage_research":        "Kairo 正在融合全球多语种信源深度推演…",
		"alarm_label":           "KairoBot 提醒",
		"timer_label":           "KairoBot 倒计时",
		"calendar_note":         "由 KairoBot 自动创建的日程事项",
		"report_default_title":  "KairoBot 深度研究报告",
		"report_meta_prefix":    "KairoBot 研究交付报告 · 生成时间",
		"briefing_headline":     "KairoBot 今日核验简报",
		"briefing_no_conflicts": "今日日程零冲突，核心专注时段充裕。",
		"auth_required":         "请先登录 KairoBot 云端主权账号",
		"auth_expired":          "登录会话已失效，请重新登录",
		"auth_user_exists":      "该用户名已被注册，请更换其他用户名",
		"auth_invalid_user":     "用户名需为 3~32 位字母、数字或 . _ - 字符",
		"auth_weak_pass":        "登录密码长度至少需要 6 位",
		"auth_bad_creds":        "用户名或密码错误",
	},
	LangZHTW: {
		"tagline":               "可託付 · 可審計 · 端雲主權個人 AI OS",
		"stage_thinking":        "Kairo 正在思考回覆…",
		"stage_vision":          "Kairo 視覺引擎正在解析影像細節…",
		"stage_research":        "Kairo 正在融合全球多語種信源深度推演…",
		"alarm_label":           "KairoBot 提醒",
		"timer_label":           "KairoBot 倒數計時",
		"calendar_note":         "由 KairoBot 自動建立的行程事項",
		"report_default_title":  "KairoBot 深度研究報告",
		"report_meta_prefix":    "KairoBot 研究交付報告 · 產生時間",
		"briefing_headline":     "KairoBot 今日核驗簡報",
		"briefing_no_conflicts": "今日行程零衝突，核心專注時段充裕。",
		"auth_required":         "請先登入 KairoBot 雲端主權帳號",
		"auth_expired":          "登入工作階段已失效，請重新登入",
		"auth_user_exists":      "此使用者名稱已被註冊，請更換其他名稱",
		"auth_invalid_user":     "使用者名稱需為 3~32 位字母、數字或 . _ - 字元",
		"auth_weak_pass":        "登入密碼長度至少需要 6 位",
		"auth_bad_creds":        "使用者名稱或密碼錯誤",
	},
	LangJA: {
		"tagline":               "委任可能 · 監査可能 · ハイブリッド主権 AI OS",
		"stage_thinking":        "Kairo が回答を思考中…",
		"stage_vision":          "Kairo ビジョンが画像を解析中…",
		"stage_research":        "Kairo が世界中の多言語情報源を統合分析中…",
		"alarm_label":           "KairoBot リマインダー",
		"timer_label":           "KairoBot タイマー",
		"calendar_note":         "KairoBot によって自動作成された予定",
		"report_default_title":  "KairoBot 深層調査レポート",
		"report_meta_prefix":    "KairoBot 調査レポート · 生成日時",
		"briefing_headline":     "KairoBot 本日の検証済みブリーフィング",
		"briefing_no_conflicts": "本日の予定に重複はありません。集中作業時間を確保できます。",
		"auth_required":         "KairoBot クラウドアカウントにサインインしてください",
		"auth_expired":          "セッションの有効期限が切れました。再度サインインしてください。",
		"auth_user_exists":      "このユーザー名は既に使用されています。",
		"auth_invalid_user":     "ユーザー名は 3〜32 文字の英数字または . _ - で入力してください。",
		"auth_weak_pass":        "パスワードは 6 文字以上である必要があります。",
		"auth_bad_creds":        "ユーザー名またはパスワードが正しくありません。",
	},
	LangKO: {
		"tagline":               "위임 가능 · 감사 가능 · 하이브리드 주권 AI OS",
		"stage_thinking":        "Kairo가 답변을 생각 중입니다…",
		"stage_vision":          "Kairo 비전이 이미지를 분석 중입니다…",
		"stage_research":        "Kairo가 글로벌 다국어 출처를 교차 분석 중입니다…",
		"alarm_label":           "KairoBot 알림",
		"timer_label":           "KairoBot 타이머",
		"calendar_note":         "KairoBot이 자동 생성한 일정",
		"report_default_title":  "KairoBot 심층 리서치 보고서",
		"report_meta_prefix":    "KairoBot 리서치 산출물 · 생성 시각",
		"briefing_headline":     "KairoBot 오늘의 검증 브리핑",
		"briefing_no_conflicts": "오늘 일정 충돌이 없으며 집중 업무 시간이 확보되어 있습니다.",
		"auth_required":         "KairoBot 클라우드 계정에 로그인해 주세요",
		"auth_expired":          "세션이 만료되었습니다. 다시 로그인해 주세요.",
		"auth_user_exists":      "이미 사용 중인 사용자 이름입니다.",
		"auth_invalid_user":     "사용자 이름은 3~32자의 영문, 숫자, . _ - 여야 합니다.",
		"auth_weak_pass":        "비밀번호는 최소 6자 이상이어야 합니다.",
		"auth_bad_creds":        "사용자 이름 또는 비밀번호가 올바르지 않습니다.",
	},
	LangES: {
		"tagline":               "Delegable · Auditable · SO de IA Híbrido Soberano",
		"stage_thinking":        "Kairo está pensando…",
		"stage_vision":          "Kairo Vision está analizando la imagen…",
		"stage_research":        "Kairo está sintetizando fuentes globales multilingües…",
		"alarm_label":           "Recordatorio de KairoBot",
		"timer_label":           "Temporizador de KairoBot",
		"calendar_note":         "Evento programado automáticamente por KairoBot",
		"report_default_title":  "Informe de Investigación Profunda de KairoBot",
		"report_meta_prefix":    "Entregable de KairoBot · Generado el",
		"briefing_headline":     "Resumen Diario Verificado de KairoBot",
		"briefing_no_conflicts": "Sin conflictos de agenda hoy; bloques de enfoque despejados.",
		"auth_required":         "Inicia sesión en tu cuenta soberana de KairoBot Cloud",
		"auth_expired":          "La sesión ha expirado. Vuelve a iniciar sesión.",
		"auth_user_exists":      "Ese nombre de usuario ya está registrado.",
		"auth_invalid_user":     "El usuario debe tener entre 3 y 32 caracteres (letras, dígitos, . _ -).",
		"auth_weak_pass":        "La contraseña debe tener al menos 6 caracteres.",
		"auth_bad_creds":        "Usuario o contraseña incorrectos.",
	},
	LangFR: {
		"tagline":               "Délégable · Auditable · OS IA Hybride Souverain",
		"stage_thinking":        "Kairo réfléchit…",
		"stage_vision":          "Kairo Vision analyse les détails de l'image…",
		"stage_research":        "Kairo synthétise les sources mondiales multilingues…",
		"alarm_label":           "Rappel KairoBot",
		"timer_label":           "Minuteur KairoBot",
		"calendar_note":         "Événement planifié automatiquement par KairoBot",
		"report_default_title":  "Rapport de Recherche Approfondie KairoBot",
		"report_meta_prefix":    "Livrable KairoBot · Généré le",
		"briefing_headline":     "Briefing Quotidien Vérifié KairoBot",
		"briefing_no_conflicts": "Aucun conflit d'agenda aujourd'hui ; créneaux de concentration libres.",
		"auth_required":         "Veuillez vous connecter à votre compte KairoBot Cloud",
		"auth_expired":          "Session expirée. Veuillez vous reconnecter.",
		"auth_user_exists":      "Ce nom d'utilisateur est déjà pris.",
		"auth_invalid_user":     "Le nom d'utilisateur doit contenir 3 à 32 caractères (lettres, chiffres, . _ -).",
		"auth_weak_pass":        "Le mot de passe doit comporter au moins 6 caractères.",
		"auth_bad_creds":        "Nom d'utilisateur ou mot de passe incorrect.",
	},
	LangDE: {
		"tagline":               "Delegierbar · Prüfbar · Souveränes Hybrides KI-OS",
		"stage_thinking":        "Kairo denkt nach…",
		"stage_vision":          "Kairo Vision analysiert die Bilddetails…",
		"stage_research":        "Kairo analysiert globale mehrsprachige Quellen…",
		"alarm_label":           "KairoBot-Erinnerung",
		"timer_label":           "KairoBot-Timer",
		"calendar_note":         "Automatisch erstellt von KairoBot",
		"report_default_title":  "KairoBot Tiefenrecherche-Bericht",
		"report_meta_prefix":    "KairoBot-Bericht · Erstellt am",
		"briefing_headline":     "KairoBot Verifiziertes Tagesbriefing",
		"briefing_no_conflicts": "Heute keine Kalenderkonflikte; Fokusblöcke sind frei.",
		"auth_required":         "Bitte melden Sie sich bei Ihrem KairoBot-Cloud-Konto an",
		"auth_expired":          "Sitzung abgelaufen. Bitte erneut anmelden.",
		"auth_user_exists":      "Dieser Benutzername ist bereits vergeben.",
		"auth_invalid_user":     "Benutzername muss 3–32 Zeichen lang sein (Buchstaben, Ziffern, . _ -).",
		"auth_weak_pass":        "Das Passwort muss mindestens 6 Zeichen lang sein.",
		"auth_bad_creds":        "Ungültiger Benutzername oder falsches Passwort.",
	},
}

// T looks up a localized backend phrase by language and key, falling back to en-US.
func T(lang, key string) string {
	norm := Normalize(lang)
	if m, ok := catalog[norm]; ok {
		if val, ok2 := m[key]; ok2 && val != "" {
			return val
		}
	}
	if val, ok := catalog[LangEN][key]; ok {
		return val
	}
	return key
}

package i18n

import (
	"context"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestNormalizeAndRequestResolution(t *testing.T) {
	cases := map[string]string{
		"":               LangEN,
		"en":             LangEN,
		"en-GB":          LangEN,
		"zh":             LangZHCN,
		"zh-CN":          LangZHCN,
		"zh_Hans_CN":     LangZHCN,
		"zh-TW":          LangZHTW,
		"zh-HK":          LangZHTW,
		"zh-Hant":        LangZHTW,
		"ja":             LangJA,
		"ja-JP":          LangJA,
		"ko":             LangKO,
		"ko-KR":          LangKO,
		"es-MX":          LangES,
		"fr-CA":          LangFR,
		"de-AT":          LangDE,
		"unknown-locale": LangEN,
	}
	for in, want := range cases {
		if got := Normalize(in); got != want {
			t.Fatalf("Normalize(%q) = %q, want %q", in, got, want)
		}
	}

	req := httptest.NewRequest("GET", "/api/v1/today", nil)
	req.Header.Set("Accept-Language", "ja-JP,ja;q=0.9,en-US;q=0.8")
	if got := FromRequest(req); got != LangJA {
		t.Fatalf("FromRequest(Accept-Language ja-JP) = %q, want %q", got, LangJA)
	}

	req.Header.Set("X-App-Lang", "es-ES")
	if got := FromRequest(req); got != LangES {
		t.Fatalf("FromRequest(X-App-Lang es-ES) = %q, want %q", got, LangES)
	}

	ctx := WithContext(context.Background(), "fr-FR")
	if got := FromContext(ctx); got != LangFR {
		t.Fatalf("FromContext = %q, want %q", got, LangFR)
	}
}

func TestEffectiveReplyLangAndDirective(t *testing.T) {
	if got := EffectiveReplyLang("こんにちは、あなたは誰ですか？", LangEN); got != LangJA {
		t.Fatalf("expected ja-JP for Japanese script, got %q", got)
	}
	if got := EffectiveReplyLang("안녕하세요 누구세요?", LangEN); got != LangKO {
		t.Fatalf("expected ko-KR for Hangul script, got %q", got)
	}
	if got := EffectiveReplyLang("你好，你是谁？", LangEN); got != LangZHCN {
		t.Fatalf("expected zh-CN for Han script with en UI, got %q", got)
	}
	if got := EffectiveReplyLang("你好，你是誰？", LangZHTW); got != LangZHTW {
		t.Fatalf("expected zh-TW when UI is zh-TW, got %q", got)
	}
	if got := EffectiveReplyLang("¿Quién eres y qué puedes hacer?", LangES); got != LangES {
		t.Fatalf("expected es-ES, got %q", got)
	}
	if got := EffectiveReplyLang("OpenAI GPT-5", LangZHCN); got != LangZHCN {
		t.Fatalf("expected short technical entity to preserve zh-CN UI lang, got %q", got)
	}
	if got := EffectiveReplyLang("Please summarize global AI breakthroughs in detail", LangZHCN); got != LangEN {
		t.Fatalf("expected full English sentence to reply in en-US, got %q", got)
	}

	dir := PromptDirective(LangDE)
	if !strings.Contains(dir, BrandName) || !strings.Contains(dir, "German") {
		t.Fatalf("unexpected PromptDirective(de-DE): %s", dir)
	}

	for _, lang := range SupportedLanguages {
		if got := T(lang, "tagline"); got == "" || got == "tagline" {
			t.Fatalf("missing tagline translation for %s", lang)
		}
	}
}

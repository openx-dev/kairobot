package intel

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"musegrok-local-linux/internal/i18n"
	"musegrok-local-linux/internal/store"
)

func TestViolatesTargetChinese(t *testing.T) {
	enLeak := "### Core Signal\nOpenAI announced a new reasoning architecture that reduces latency by 45% across enterprise clusters while expanding context windows."
	if !ViolatesTargetChinese(i18n.LangZHCN, enLeak) {
		t.Fatalf("expected English analysis to violate zh-CN target language")
	}

	validTechZH := "### 🎯 核心信号\nOpenAI 与 NVIDIA 联合发布的最新推理架构将 Blackwell 集群首字延迟降低了 45%，标志着企业级 Agent 进入低成本规模化部署阶段。\n### 📌 关键事实与核心数据\n- 单卡吞吐提升 2.4 倍，支持 256K 上下文窗口。"
	if ViolatesTargetChinese(i18n.LangZHCN, validTechZH) {
		t.Fatalf("expected valid technical Chinese analysis with brand names NOT to violate zh-CN")
	}

	if ViolatesTargetChinese("en-US", enLeak) {
		t.Fatalf("en-US target must never trigger Chinese violation")
	}
}

func TestStreamInterpretArticleEnforcesChineseAndInterceptsEnglishDrift(t *testing.T) {
	var calls int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		callNum := atomic.AddInt32(&calls, 1)
		w.Header().Set("Content-Type", "text/event-stream")
		flusher, _ := w.(http.Flusher)

		writeChunk := func(s string) {
			payload, _ := json.Marshal(map[string]any{
				"choices": []map[string]any{
					{"delta": map[string]any{"content": s}},
				},
			})
			_, _ = w.Write([]byte("data: " + string(payload) + "\n\n"))
			if flusher != nil {
				flusher.Flush()
			}
		}

		if callNum == 1 {
			// Simulate an upstream LLM suffering from English language inertia on an English article
			writeChunk("### Core Signal\n")
			writeChunk("Anthropic and OpenAI are escalating enterprise AI competition across global cloud infrastructure markets with aggressive pricing.")
			_, _ = w.Write([]byte("data: [DONE]\n\n"))
			return
		}

		// Second attempt obeys the Chinese rewrite prompt
		writeChunk("### 🎯 核心信号\n全球头部大模型厂商正在企业级云基础设施市场展开新一轮算力与定价竞争。\n")
		writeChunk("### 📌 关键事实与核心数据\n- API 推理单价同比下降超过 40%，企业采纳率显著提速。\n")
		writeChunk("### 🔍 战略背景与竞争脉络\n随着开源模型快速追赶，闭源厂商亟需锁定高价值企业工作流。\n")
		writeChunk("### ⚖️ 产业影响与风险边界\n利好下游应用开发者，但基础设施毛利率短期承压。")
		_, _ = w.Write([]byte("data: [DONE]\n\n"))
	}))
	defer srv.Close()

	eng := NewEngineWithDataDir(t.TempDir())
	eng.client = srv.Client()

	var streamed strings.Builder
	res, err := eng.StreamInterpretArticle(
		context.Background(),
		InterpretRequest{
			Title:         "Global Enterprise AI Infrastructure Competition Intensifies",
			OriginalTitle: "Global Enterprise AI Infrastructure Competition Intensifies",
			Source:        "TechCrunch",
			Summary:       "Major AI labs are cutting enterprise API inference prices while expanding reasoning throughput.",
			Lang:          "zh-CN",
		},
		store.LLMConfig{
			Provider: "openai",
			BaseURL:  srv.URL + "/v1",
			APIKey:   "test-key",
			Model:    "gpt-4o-mini",
		},
		func(_, cDelta string) {
			streamed.WriteString(cDelta)
		},
	)
	if err != nil {
		t.Fatalf("StreamInterpretArticle failed: %v", err)
	}
	if atomic.LoadInt32(&calls) < 2 {
		t.Fatalf("expected early-prefix gate to abort English attempt 1 and invoke Chinese rewrite, calls=%d", calls)
	}
	if ViolatesTargetChinese("zh-CN", res.AnalysisMD) {
		t.Fatalf("final AnalysisMD still violated zh-CN: %s", res.AnalysisMD)
	}
	if strings.Contains(streamed.String(), "escalating enterprise AI competition") {
		t.Fatalf("English tokens leaked through streaming callback: %s", streamed.String())
	}
	if !strings.Contains(streamed.String(), "核心信号") {
		t.Fatalf("expected Chinese sections in streamed output, got: %s", streamed.String())
	}
}

func TestOfflineExtractiveFallbackNeverDumpsRawEnglishForZH(t *testing.T) {
	fb := buildLocalizedExtractiveFallback(
		"zh-CN",
		"Federal Reserve Signals Patience on Rate Cuts",
		"Federal Reserve Signals Patience on Rate Cuts",
		"CNBC",
		"Policymakers emphasized data dependence amid sticky services inflation across major metro areas.",
		nil,
		"In remarks delivered on Tuesday, officials noted that labor market resilience gives the central bank room to evaluate incoming CPI readings...",
	)
	if strings.Contains(fb, "Policymakers emphasized") || strings.Contains(fb, "labor market resilience") {
		t.Fatalf("offline fallback dumped raw untranslated English body in zh-CN mode: %s", fb)
	}
	if !strings.Contains(fb, "暂未连通大模型服务") {
		t.Fatalf("expected clear Chinese offline guidance, got: %s", fb)
	}
}

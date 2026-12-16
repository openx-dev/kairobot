package web

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	v7rt "musegrok-local-linux/internal/runtime"
)

type mockStreamingModel struct {
	mu          sync.Mutex
	lastHistory []v7rt.ChatTurn
	lastPrompt  string
}

func (m *mockStreamingModel) Generate(ctx context.Context, req v7rt.ModelCallRequest) (string, string, float64, error) {
	res, err := m.GenerateStream(ctx, req, nil)
	return res.Content, res.ModelUsed, res.Cost, err
}

func (m *mockStreamingModel) GenerateStream(
	ctx context.Context,
	req v7rt.ModelCallRequest,
	onDelta func(reasoningDelta, contentDelta string),
) (v7rt.ModelStreamResult, error) {
	m.mu.Lock()
	m.lastHistory = append([]v7rt.ChatTurn(nil), req.History...)
	m.lastPrompt = req.UserPrompt
	histLen := len(req.History)
	m.mu.Unlock()

	if onDelta != nil {
		onDelta("先回顾上下文并拆解主题结构…", "")
	}
	var answerChunks []string
	if histLen >= 2 {
		answerChunks = []string{"基于上一轮的清单（", req.History[len(req.History)-1].Content[:12], "），逐项深入展开分析如下。"}
	} else {
		answerChunks = []string{"主题一：开源MoE架构演进；", "主题二：端侧低比特量化推理。"}
	}
	var full strings.Builder
	for _, ch := range answerChunks {
		full.WriteString(ch)
		if onDelta != nil {
			onDelta("", ch)
		}
	}
	return v7rt.ModelStreamResult{
		Content:         full.String(),
		Reasoning:       "先回顾上下文并拆解主题结构…",
		ModelUsed:       "mock-reasoning-v1",
		ReasoningTokens: 42,
		Cost:            0.02,
	}, nil
}

func parseSSEFrames(t *testing.T, body []byte) []struct {
	Event string
	Data  map[string]any
} {
	t.Helper()
	var frames []struct {
		Event string
		Data  map[string]any
	}
	sc := bufio.NewScanner(bytes.NewReader(body))
	sc.Buffer(make([]byte, 0, 64*1024), 2*1024*1024)
	var curEv string
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if strings.HasPrefix(line, "event:") {
			curEv = strings.TrimSpace(strings.TrimPrefix(line, "event:"))
		} else if strings.HasPrefix(line, "data:") {
			raw := strings.TrimSpace(strings.TrimPrefix(line, "data:"))
			var m map[string]any
			if err := json.Unmarshal([]byte(raw), &m); err == nil {
				frames = append(frames, struct {
					Event string
					Data  map[string]any
				}{Event: curEv, Data: m})
			}
		}
	}
	return frames
}

func TestMessagesStreamThinkingChainAndMultiTurnHistory(t *testing.T) {
	c, _, _, rt, _ := newTestConsoleV7(t)
	rt.Start(context.Background())
	defer rt.Stop()

	mockMdl := &mockStreamingModel{}
	rt.BindModelCaller(mockMdl)

	mux := http.NewServeMux()
	c.registerV1Routes(mux)
	handler := http.Handler(mux)

	// Turn 1: Streaming thinking + content deltas
	reqBody1 := `{"thread_id":"th_stream_ux","client_uuid":"uuid_turn_1","content":"列出2个适合科技博主的开源大模型选题"}`
	req1 := httptest.NewRequest(http.MethodPost, "/api/v1/messages/stream", strings.NewReader(reqBody1))
	req1.Header.Set("Content-Type", "application/json")
	req1.Header.Set("X-Workspace-ID", "personal")
	w1 := httptest.NewRecorder()
	handler.ServeHTTP(w1, req1)

	if w1.Code != http.StatusOK {
		t.Fatalf("turn 1 status = %d, body = %s", w1.Code, w1.Body.String())
	}
	frames1 := parseSSEFrames(t, w1.Body.Bytes())
	seenEvents := map[string]int{}
	for _, f := range frames1 {
		seenEvents[f.Event]++
	}
	for _, mustEv := range []string{"ack", "stage", "thinking", "content", "done"} {
		if seenEvents[mustEv] == 0 {
			t.Fatalf("expected SSE event %q in stream, got counts=%v", mustEv, seenEvents)
		}
	}

	// Turn 2: Follow-up relying on Turn 1 conversation history ("每个主题做详细的分析")
	reqBody2 := `{"thread_id":"th_stream_ux","client_uuid":"uuid_turn_2","content":"每个主题做详细的分析"}`
	req2 := httptest.NewRequest(http.MethodPost, "/api/v1/messages/stream", strings.NewReader(reqBody2))
	req2.Header.Set("Content-Type", "application/json")
	req2.Header.Set("X-Workspace-ID", "personal")
	w2 := httptest.NewRecorder()
	handler.ServeHTTP(w2, req2)

	if w2.Code != http.StatusOK {
		t.Fatalf("turn 2 status = %d, body = %s", w2.Code, w2.Body.String())
	}
	mockMdl.mu.Lock()
	histSnap := append([]v7rt.ChatTurn(nil), mockMdl.lastHistory...)
	mockMdl.mu.Unlock()
	if len(histSnap) < 2 {
		t.Fatalf("expected prior user + assistant turns in history, got %d turns: %+v", len(histSnap), histSnap)
	}
	if !strings.Contains(histSnap[len(histSnap)-1].Content, "主题一：开源MoE架构演进") {
		t.Fatalf("expected Turn 1 assistant list in history, got: %q", histSnap[len(histSnap)-1].Content)
	}

	// Turn 3: Actionable Delegated Run via /api/v1/messages/stream -> emits ack, stage, run_created, done
	reqBody3 := `{"thread_id":"th_stream_ux","client_uuid":"uuid_turn_3","content":"帮我整理未读邮件并提取今日待办"}`
	req3 := httptest.NewRequest(http.MethodPost, "/api/v1/messages/stream", strings.NewReader(reqBody3))
	req3.Header.Set("Content-Type", "application/json")
	req3.Header.Set("X-Workspace-ID", "personal")
	w3 := httptest.NewRecorder()
	handler.ServeHTTP(w3, req3)
	if w3.Code != http.StatusOK {
		t.Fatalf("turn 3 status = %d, body = %s", w3.Code, w3.Body.String())
	}
	frames3 := parseSSEFrames(t, w3.Body.Bytes())
	hasRunCreated := false
	for _, f := range frames3 {
		if f.Event == "run_created" {
			hasRunCreated = true
		}
	}
	if !hasRunCreated {
		t.Fatalf("expected run_created SSE event for actionable task, frames=%v", frames3)
	}
}

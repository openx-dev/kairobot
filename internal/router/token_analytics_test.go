package router

import (
	"testing"
	"time"
)

func TestTokenAnalyticsAggregationAndBudgetIsolation(t *testing.T) {
	dir := t.TempDir()
	bl, err := NewBudgetLedger(dir)
	if err != nil {
		t.Fatalf("NewBudgetLedger: %v", err)
	}

	// 1. MeterOnly direct telemetry (Chat + News AI Interpret) must NOT consume AT-07 Run or Workspace budget cap!
	bl.SetRunBudgetCap("run_capped_1", 1.00)
	bl.RecordDirectUsage(DirectUsageRecord{
		WorkspaceID:      "personal",
		Feature:          "chat",
		Provider:         "stepx_builtin",
		Protocol:         "stepx_builtin",
		ModelName:        "deepseek-v4.1-flash-adaptive",
		PromptTokens:     800,
		CompletionTokens: 420,
		ReasoningTokens:  180,
		LatencyMs:        2400,
		IsBuiltinFree:    true,
	})
	bl.RecordDirectUsage(DirectUsageRecord{
		WorkspaceID:      "personal",
		Feature:          "interpret",
		Provider:         "openai",
		Protocol:         "openai",
		ModelName:        "gpt-4o-mini",
		PromptTokens:     1500,
		CompletionTokens: 700,
		LatencyMs:        3100,
		CostUnits:        0.045,
		IsBYOKExternal:   true,
	})

	// Capped run must still have full 1.00 unit headroom
	le, err := bl.Reserve(ReserveReq{
		WorkspaceID: "personal",
		RunID:       "run_capped_1",
		Category:    "llm",
		ModelID:     "stepx_deepseek_v41_flash",
		Amount:      0.95,
	})
	if err != nil {
		t.Fatalf("MeterOnly usage unexpectedly consumed capped run budget: %v", err)
	}
	_, _ = bl.Settle(le.LedgerID, 0.50, 600, 300)
	bl.EnrichSettledEntry(le.LedgerID, DirectUsageRecord{
		Feature:       "task_run",
		Provider:      "stepx_builtin",
		ModelName:     "deepseek-v4.1-flash-adaptive",
		LatencyMs:     1900,
		IsBuiltinFree: true,
	})

	rep := bl.ComputeTokenAnalytics("personal", time.Now())
	if rep.Today.Calls != 3 {
		t.Fatalf("expected 3 today calls, got %d", rep.Today.Calls)
	}
	wantTotal := (800 + 420 + 180) + (1500 + 700) + (600 + 300) // 1400 + 2200 + 900 = 4500
	if rep.Today.TotalTokens != wantTotal {
		t.Fatalf("expected today total_tokens=%d, got %d", wantTotal, rep.Today.TotalTokens)
	}
	if rep.Today.BuiltinFreeTokens != 2300 {
		t.Fatalf("expected builtin_free_tokens=2300, got %d", rep.Today.BuiltinFreeTokens)
	}
	if rep.Today.BYOKPaidTokens != 2200 {
		t.Fatalf("expected byok_paid_tokens=2200, got %d", rep.Today.BYOKPaidTokens)
	}
	if len(rep.ByFeature) != 3 {
		t.Fatalf("expected 3 feature buckets (interpret, chat, task_run), got %d", len(rep.ByFeature))
	}
	if len(rep.ByModel) != 2 {
		t.Fatalf("expected 2 model buckets, got %d", len(rep.ByModel))
	}
	if len(rep.DailyTrend) != 7 {
		t.Fatalf("expected 7-day daily trend, got %d", len(rep.DailyTrend))
	}
	if rep.DailyTrend[6].TotalTokens != wantTotal {
		t.Fatalf("expected latest day trend total=%d, got %d", wantTotal, rep.DailyTrend[6].TotalTokens)
	}

	// Reload from disk and verify persistence
	bl2, err := NewBudgetLedger(dir)
	if err != nil {
		t.Fatalf("reload NewBudgetLedger: %v", err)
	}
	rep2 := bl2.ComputeTokenAnalytics("personal", time.Now())
	if rep2.AllTime.TotalTokens != wantTotal {
		t.Fatalf("persisted total_tokens mismatch: got %d want %d", rep2.AllTime.TotalTokens, wantTotal)
	}

	// Reset telemetry and confirm clean zero state
	removed := bl2.ResetTokenTelemetry("personal")
	if removed != 3 {
		t.Fatalf("expected 3 entries reset, got %d", removed)
	}
	rep3 := bl2.ComputeTokenAnalytics("personal", time.Now())
	if rep3.AllTime.TotalTokens != 0 || rep3.Today.Calls != 0 {
		t.Fatalf("expected 0 tokens after reset, got %+v", rep3.AllTime)
	}
}

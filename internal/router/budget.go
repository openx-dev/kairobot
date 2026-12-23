package router

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"
	"unicode"
)

const ErrCodeBudgetExhausted = "BUDGET_EXHAUSTED"

type BudgetError struct {
	Code        string  `json:"code"`
	HTTPStatus  int     `json:"http_status"`
	Message     string  `json:"display_message"`
	Requested   float64 `json:"requested"`
	Remaining   float64 `json:"remaining"`
	Retryable   bool    `json:"retryable"`
	Remediation string  `json:"remediation"`
}

func (e *BudgetError) Error() string {
	return fmt.Sprintf("%s: %s (requested=%.2f, remaining=%.2f)", e.Code, e.Message, e.Requested, e.Remaining)
}

type LedgerStatus string

const (
	LedgerReserved LedgerStatus = "RESERVED"
	LedgerSettled  LedgerStatus = "SETTLED"
	LedgerReleased LedgerStatus = "RELEASED"
)

// LedgerEntry tracks pre-execution budget reservation, post-execution settlement, and rich token telemetry per LLM call.
type LedgerEntry struct {
	LedgerID         string       `json:"ledger_id"`
	WorkspaceID      string       `json:"workspace_id"`
	RunID            string       `json:"run_id"`
	ParentRunID      string       `json:"parent_run_id,omitempty"`
	StepID           string       `json:"step_id,omitempty"`
	Category         string       `json:"category"`          // llm | sandbox | connector
	Feature          string       `json:"feature,omitempty"` // chat | interpret | task_run | council | translate | briefing | probe
	Provider         string       `json:"provider,omitempty"`
	Protocol         string       `json:"protocol,omitempty"`
	ModelID          string       `json:"model_id,omitempty"`
	ModelName        string       `json:"model_name,omitempty"`
	IsBYOKExternal   bool         `json:"is_byok_external,omitempty"`
	IsBuiltinFree    bool         `json:"is_builtin_free,omitempty"`
	MeterOnly        bool         `json:"meter_only,omitempty"` // true for observability-only token logs that do not drain capped AT-07 budgets
	ReservedUnits    float64      `json:"reserved_units"`
	SettledUnits     float64      `json:"settled_units"`
	ExternalBYOKCost float64      `json:"external_byok_cost,omitempty"`
	PromptTokens     int          `json:"prompt_tokens,omitempty"`
	CompletionTokens int          `json:"completion_tokens,omitempty"`
	ReasoningTokens  int          `json:"reasoning_tokens,omitempty"`
	TotalTokens      int          `json:"total_tokens,omitempty"`
	LatencyMs        int64        `json:"latency_ms,omitempty"`
	Status           LedgerStatus `json:"status"`
	CreatedAt        time.Time    `json:"created_at"`
	UpdatedAt        time.Time    `json:"updated_at"`
}

// DailyTokenRollup preserves historical daily token totals per workspace even after old detailed entries prune.
type DailyTokenRollup struct {
	Date              string  `json:"date"` // YYYY-MM-DD
	WorkspaceID       string  `json:"workspace_id"`
	Calls             int     `json:"calls"`
	PromptTokens      int     `json:"prompt_tokens"`
	CompletionTokens  int     `json:"completion_tokens"`
	ReasoningTokens   int     `json:"reasoning_tokens"`
	TotalTokens       int     `json:"total_tokens"`
	BuiltinFreeTokens int     `json:"builtin_free_tokens"`
	BYOKPaidTokens    int     `json:"byok_paid_tokens"`
	BYOKCostUnits     float64 `json:"byok_cost_units"`
	TotalLatencyMs    int64   `json:"total_latency_ms"`
}

// WorkspaceEntitlement represents user/workspace plan & period budget cap (BILL-01..04).
type WorkspaceEntitlement struct {
	WorkspaceID string    `json:"workspace_id"`
	Plan        string    `json:"plan"` // free | personal_pro | pro_plus
	Period      string    `json:"period"`
	PeriodLimit float64   `json:"period_limit"`
	UpdatedAt   time.Time `json:"updated_at"`
}

// RunUsageSummary aggregates budget consumption across a Run and all its child SubRuns.
type RunUsageSummary struct {
	RunID             string  `json:"run_id"`
	RootRunID         string  `json:"root_run_id"`
	HardCap           float64 `json:"hard_cap"`
	ActiveReserved    float64 `json:"active_reserved"`
	TotalSettled      float64 `json:"total_settled"`
	TotalCommitted    float64 `json:"total_committed"`
	RemainingCap      float64 `json:"remaining_cap"`
	ExternalBYOKUnits float64 `json:"external_byok_units"`
	PromptTokens      int     `json:"prompt_tokens"`
	CompletionTokens  int     `json:"completion_tokens"`
	EntryCount        int     `json:"entry_count"`
}

type persistedLedger struct {
	Entries        map[string]*LedgerEntry          `json:"entries"`
	RunCaps        map[string]float64               `json:"run_caps"`
	Entitlements   map[string]*WorkspaceEntitlement `json:"entitlements"`
	ArchivedRollup map[string]*DailyTokenRollup     `json:"archived_rollup,omitempty"` // key = wsID+"|"+YYYY-MM-DD
}

type BudgetLedger struct {
	mu             sync.RWMutex
	filePath       string
	entries        map[string]*LedgerEntry
	runCaps        map[string]float64
	entitlements   map[string]*WorkspaceEntitlement
	archivedRollup map[string]*DailyTokenRollup
}

func NewBudgetLedger(dataDir string) (*BudgetLedger, error) {
	if err := os.MkdirAll(dataDir, 0o700); err != nil {
		return nil, err
	}
	bl := &BudgetLedger{
		filePath:       filepath.Join(dataDir, "usage_ledger.json"),
		entries:        make(map[string]*LedgerEntry),
		runCaps:        make(map[string]float64),
		entitlements:   make(map[string]*WorkspaceEntitlement),
		archivedRollup: make(map[string]*DailyTokenRollup),
	}
	bl.load()
	return bl, nil
}

func genLedgerID(prefix string) string {
	b := make([]byte, 6)
	_, _ = rand.Read(b)
	return prefix + "_" + hex.EncodeToString(b)
}

func roundUnits(v float64) float64 {
	if math.IsNaN(v) || math.IsInf(v, 0) || v < 0 {
		return 0
	}
	return math.Round(v*10000) / 10000
}

func (bl *BudgetLedger) load() {
	raw, err := os.ReadFile(bl.filePath)
	if err != nil || len(raw) == 0 {
		return
	}
	var pl persistedLedger
	if json.Unmarshal(raw, &pl) != nil {
		backup := fmt.Sprintf("%s.corrupt.%d", bl.filePath, time.Now().Unix())
		_ = os.WriteFile(backup, raw, 0o600)
		return
	}
	if pl.Entries != nil {
		bl.entries = pl.Entries
	}
	if pl.RunCaps != nil {
		bl.runCaps = pl.RunCaps
	}
	if pl.Entitlements != nil {
		bl.entitlements = pl.Entitlements
	}
	if pl.ArchivedRollup != nil {
		bl.archivedRollup = pl.ArchivedRollup
	}
}

func (bl *BudgetLedger) saveLocked() error {
	pl := persistedLedger{
		Entries:        bl.entries,
		RunCaps:        bl.runCaps,
		Entitlements:   bl.entitlements,
		ArchivedRollup: bl.archivedRollup,
	}
	data, err := json.MarshalIndent(pl, "", "  ")
	if err != nil {
		return err
	}
	tmp := bl.filePath + ".tmp"
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	if _, err := f.Write(data); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	return os.Rename(tmp, bl.filePath)
}

func (bl *BudgetLedger) ensureEntitlementLocked(workspaceID string) *WorkspaceEntitlement {
	if workspaceID == "" {
		workspaceID = "personal"
	}
	ent, ok := bl.entitlements[workspaceID]
	if !ok || ent == nil {
		ent = &WorkspaceEntitlement{
			WorkspaceID: workspaceID,
			Plan:        "personal_pro",
			Period:      time.Now().Format("2006-01"),
			PeriodLimit: 2000.0,
			UpdatedAt:   time.Now(),
		}
		bl.entitlements[workspaceID] = ent
	}
	return ent
}

// SetWorkspaceEntitlement configures plan & period limit for a workspace (BILL-01, BILL-02).
func (bl *BudgetLedger) SetWorkspaceEntitlement(workspaceID, plan string, periodLimit float64) WorkspaceEntitlement {
	bl.mu.Lock()
	defer bl.mu.Unlock()
	ent := bl.ensureEntitlementLocked(workspaceID)
	if plan != "" {
		ent.Plan = strings.TrimSpace(plan)
	}
	if periodLimit >= 0 {
		ent.PeriodLimit = roundUnits(periodLimit)
	}
	ent.UpdatedAt = time.Now()
	_ = bl.saveLocked()
	return *ent
}

func (bl *BudgetLedger) GetWorkspaceEntitlement(workspaceID string) WorkspaceEntitlement {
	bl.mu.Lock()
	defer bl.mu.Unlock()
	return *bl.ensureEntitlementLocked(workspaceID)
}

// SetRunBudgetCap sets the hard budget ceiling for a Run (shared across the Run and all its SubRuns per AT-07).
func (bl *BudgetLedger) SetRunBudgetCap(runID string, maxUnits float64) {
	runID = strings.TrimSpace(runID)
	if runID == "" || maxUnits <= 0 {
		return
	}
	bl.mu.Lock()
	defer bl.mu.Unlock()
	bl.runCaps[runID] = roundUnits(maxUnits)
	_ = bl.saveLocked()
}

// ReserveReq specifies parameters for atomic pre-execution budget reservation.
type ReserveReq struct {
	WorkspaceID    string
	RunID          string
	ParentRunID    string
	StepID         string
	Category       string // llm | sandbox | connector
	ModelID        string
	Amount         float64
	ParentHardCap  float64 // optional inline parent/root cap
	IsBYOKExternal bool    // BILL-05: BYOK LLM tokens don't consume platform LLM quota, only run cap if set
}

// Reserve atomically checks both the parent/root Run hard cap (AT-07) and workspace entitlement quota
// before allowing a step or parallel SubRun to start!
func (bl *BudgetLedger) Reserve(req ReserveReq) (*LedgerEntry, error) {
	bl.mu.Lock()
	defer bl.mu.Unlock()

	ws := strings.TrimSpace(req.WorkspaceID)
	if ws == "" {
		ws = "personal"
	}
	runID := strings.TrimSpace(req.RunID)
	parentID := strings.TrimSpace(req.ParentRunID)
	rootID := runID
	if parentID != "" {
		rootID = parentID
	}
	if req.ParentHardCap > 0 && rootID != "" {
		if existingCap, ok := bl.runCaps[rootID]; !ok || existingCap <= 0 {
			bl.runCaps[rootID] = roundUnits(req.ParentHardCap)
		}
	}

	amt := roundUnits(req.Amount)
	if amt <= 0 {
		amt = 0.01
	}
	cat := strings.TrimSpace(req.Category)
	if cat == "" {
		cat = "llm"
	}

	// 1. Enforce Root/Parent Run shared hard cap (AT-07: parallel child runs share parent hard ceiling!)
	if rootID != "" {
		if capLimit, hasCap := bl.runCaps[rootID]; hasCap && capLimit > 0 {
			committed := bl.committedForRootRunLocked(rootID)
			remaining := roundUnits(capLimit - committed)
			if committed+amt > capLimit+1e-9 {
				return nil, &BudgetError{
					Code:        ErrCodeBudgetExhausted,
					HTTPStatus:  http.StatusPaymentRequired,
					Message:     fmt.Sprintf("任务预算不足（父任务上限 %.2f，已占用 %.2f，本次需 %.2f）", capLimit, committed, amt),
					Requested:   amt,
					Remaining:   math.Max(0, remaining),
					Retryable:   false,
					Remediation: "请批准增加当前任务预算上限，或切换至低成本/本机离线模型继续运行",
				}
			}
		}
	}
	// Also check specific child run cap if separately registered
	if parentID != "" && runID != "" {
		if childCap, hasChildCap := bl.runCaps[runID]; hasChildCap && childCap > 0 {
			childCommitted := bl.committedForSingleRunLocked(runID)
			if childCommitted+amt > childCap+1e-9 {
				return nil, &BudgetError{
					Code:        ErrCodeBudgetExhausted,
					HTTPStatus:  http.StatusPaymentRequired,
					Message:     fmt.Sprintf("子智能体预算已达上限 (%.2f)", childCap),
					Requested:   amt,
					Remaining:   math.Max(0, roundUnits(childCap-childCommitted)),
					Retryable:   false,
					Remediation: "请提高子任务预算配额",
				}
			}
		}
	}

	// 2. Enforce Workspace Period Quota (BILL-04 & BILL-05: BYOK LLM calls do NOT consume platform LLM quota!)
	chargePlatform := !(req.IsBYOKExternal && cat == "llm")
	if chargePlatform {
		ent := bl.ensureEntitlementLocked(ws)
		wsUsed := bl.committedForWorkspaceLocked(ws)
		if ent.PeriodLimit > 0 && wsUsed+amt > ent.PeriodLimit+1e-9 {
			rem := math.Max(0, roundUnits(ent.PeriodLimit-wsUsed))
			return nil, &BudgetError{
				Code:        ErrCodeBudgetExhausted,
				HTTPStatus:  http.StatusPaymentRequired,
				Message:     fmt.Sprintf("工作空间周期额度不足（套餐上限 %.2f，剩余 %.2f）", ent.PeriodLimit, rem),
				Requested:   amt,
				Remaining:   rem,
				Retryable:   false,
				Remediation: "可切换至自带 API (BYOK) / StepX 本机模型，或升级专业套餐配额",
			}
		}
	}

	now := time.Now()
	entry := &LedgerEntry{
		LedgerID:       genLedgerID("ldg"),
		WorkspaceID:    ws,
		RunID:          runID,
		ParentRunID:    parentID,
		StepID:         strings.TrimSpace(req.StepID),
		Category:       cat,
		ModelID:        strings.TrimSpace(req.ModelID),
		IsBYOKExternal: req.IsBYOKExternal,
		ReservedUnits:  amt,
		Status:         LedgerReserved,
		CreatedAt:      now,
		UpdatedAt:      now,
	}
	bl.entries[entry.LedgerID] = entry
	_ = bl.saveLocked()
	cp := *entry
	return &cp, nil
}

// Settle idempotently finalizes a reservation with actual consumed units & token counts, releasing unused headroom (BILL-03, BILL-04).
func (bl *BudgetLedger) Settle(ledgerID string, actualUnits float64, promptTokens, completionTokens int) (*LedgerEntry, error) {
	bl.mu.Lock()
	defer bl.mu.Unlock()

	ent, ok := bl.entries[strings.TrimSpace(ledgerID)]
	if !ok || ent == nil {
		return nil, fmt.Errorf("ledger entry %q not found", ledgerID)
	}
	// Idempotent: settling an already settled entry returns existing record without double-counting!
	if ent.Status == LedgerSettled {
		cp := *ent
		return &cp, nil
	}
	if ent.Status == LedgerReleased {
		cp := *ent
		return &cp, nil
	}

	settled := roundUnits(actualUnits)
	// Never exceed parent hard cap on settlement if capped
	rootID := ent.RunID
	if ent.ParentRunID != "" {
		rootID = ent.ParentRunID
	}
	if rootID != "" {
		if capLimit, hasCap := bl.runCaps[rootID]; hasCap && capLimit > 0 {
			otherCommitted := bl.committedForRootRunLocked(rootID) - ent.ReservedUnits
			if otherCommitted+settled > capLimit {
				settled = math.Max(0, roundUnits(capLimit-otherCommitted))
			}
		}
	}

	if ent.IsBYOKExternal && ent.Category == "llm" {
		ent.ExternalBYOKCost = settled
		ent.SettledUnits = settled
	} else {
		ent.SettledUnits = settled
	}
	ent.PromptTokens = promptTokens
	ent.CompletionTokens = completionTokens
	if ent.TotalTokens == 0 {
		ent.TotalTokens = promptTokens + completionTokens + ent.ReasoningTokens
	}
	ent.Status = LedgerSettled
	ent.UpdatedAt = time.Now()
	_ = bl.saveLocked()
	cp := *ent
	return &cp, nil
}

// Release idempotently releases 100% of a reservation (e.g., when a BYOK key fails validation or a step is cancelled before execution, BILL-05).
func (bl *BudgetLedger) Release(ledgerID string) (*LedgerEntry, error) {
	bl.mu.Lock()
	defer bl.mu.Unlock()

	ent, ok := bl.entries[strings.TrimSpace(ledgerID)]
	if !ok || ent == nil {
		return nil, fmt.Errorf("ledger entry %q not found", ledgerID)
	}
	if ent.Status != LedgerReserved {
		cp := *ent
		return &cp, nil
	}
	ent.SettledUnits = 0
	ent.ExternalBYOKCost = 0
	ent.Status = LedgerReleased
	ent.UpdatedAt = time.Now()
	_ = bl.saveLocked()
	cp := *ent
	return &cp, nil
}

func (bl *BudgetLedger) committedForRootRunLocked(rootID string) float64 {
	total := 0.0
	for _, e := range bl.entries {
		if e == nil || e.Status == LedgerReleased || e.MeterOnly {
			continue
		}
		if e.RunID == rootID || e.ParentRunID == rootID {
			if e.Status == LedgerReserved {
				total += e.ReservedUnits
			} else if e.Status == LedgerSettled {
				total += e.SettledUnits
			}
		}
	}
	return roundUnits(total)
}

func (bl *BudgetLedger) committedForSingleRunLocked(runID string) float64 {
	total := 0.0
	for _, e := range bl.entries {
		if e == nil || e.Status == LedgerReleased || e.MeterOnly || e.RunID != runID {
			continue
		}
		if e.Status == LedgerReserved {
			total += e.ReservedUnits
		} else if e.Status == LedgerSettled {
			total += e.SettledUnits
		}
	}
	return roundUnits(total)
}

func (bl *BudgetLedger) committedForWorkspaceLocked(ws string) float64 {
	total := 0.0
	for _, e := range bl.entries {
		if e == nil || e.Status == LedgerReleased || e.MeterOnly || e.IsBuiltinFree || e.WorkspaceID != ws {
			continue
		}
		if e.IsBYOKExternal && e.Category == "llm" {
			continue // External BYOK LLM billed by third-party provider (BILL-05)
		}
		if e.Status == LedgerReserved {
			total += e.ReservedUnits
		} else if e.Status == LedgerSettled {
			total += e.SettledUnits
		}
	}
	return roundUnits(total)
}

// GetRunUsage returns full aggregated usage for a Run (including its child SubRuns if it is a parent).
func (bl *BudgetLedger) GetRunUsage(runID string) RunUsageSummary {
	bl.mu.RLock()
	defer bl.mu.RUnlock()

	runID = strings.TrimSpace(runID)
	rootID := runID
	sum := RunUsageSummary{RunID: runID, RootRunID: rootID}
	for _, e := range bl.entries {
		if e == nil {
			continue
		}
		if e.RunID == runID && e.ParentRunID != "" {
			rootID = e.ParentRunID
			sum.RootRunID = rootID
		}
	}
	if capVal, ok := bl.runCaps[rootID]; ok {
		sum.HardCap = capVal
	}
	for _, e := range bl.entries {
		if e == nil || e.Status == LedgerReleased {
			continue
		}
		if e.RunID == rootID || e.ParentRunID == rootID || e.RunID == runID {
			sum.EntryCount++
			sum.PromptTokens += e.PromptTokens
			sum.CompletionTokens += e.CompletionTokens
			sum.ExternalBYOKUnits = roundUnits(sum.ExternalBYOKUnits + e.ExternalBYOKCost)
			if e.Status == LedgerReserved {
				sum.ActiveReserved = roundUnits(sum.ActiveReserved + e.ReservedUnits)
			} else if e.Status == LedgerSettled {
				sum.TotalSettled = roundUnits(sum.TotalSettled + e.SettledUnits)
			}
		}
	}
	sum.TotalCommitted = roundUnits(sum.ActiveReserved + sum.TotalSettled)
	if sum.HardCap > 0 {
		sum.RemainingCap = math.Max(0, roundUnits(sum.HardCap-sum.TotalCommitted))
	}
	return sum
}

// ListEntries returns ledger entries filtered by workspaceID and optional runID, newest first.
func (bl *BudgetLedger) ListEntries(workspaceID, runID string, limit int) []LedgerEntry {
	bl.mu.RLock()
	defer bl.mu.RUnlock()
	if limit <= 0 {
		limit = 100
	}
	var out []LedgerEntry
	for _, e := range bl.entries {
		if e == nil {
			continue
		}
		if workspaceID != "" && e.WorkspaceID != workspaceID {
			continue
		}
		if runID != "" && e.RunID != runID && e.ParentRunID != runID {
			continue
		}
		out = append(out, *e)
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].CreatedAt.After(out[j].CreatedAt)
	})
	if len(out) > limit {
		out = out[:limit]
	}
	return out
}

func (bl *BudgetLedger) WipeWorkspace(workspaceID string) error {
	bl.mu.Lock()
	defer bl.mu.Unlock()
	if workspaceID == "" {
		bl.entries = make(map[string]*LedgerEntry)
		bl.runCaps = make(map[string]float64)
		bl.entitlements = make(map[string]*WorkspaceEntitlement)
		bl.archivedRollup = make(map[string]*DailyTokenRollup)
		_ = os.Remove(bl.filePath)
		return nil
	}
	for id, e := range bl.entries {
		if e != nil && e.WorkspaceID == workspaceID {
			delete(bl.entries, id)
		}
	}
	for k, r := range bl.archivedRollup {
		if r != nil && r.WorkspaceID == workspaceID {
			delete(bl.archivedRollup, k)
		}
	}
	delete(bl.entitlements, workspaceID)
	return bl.saveLocked()
}

// EstimateTextTokens estimates BPE token consumption across bilingual CJK and Latin text
// when an upstream SSE/HTTP provider does not return an explicit usage block.
func EstimateTextTokens(s string) int {
	if s == "" {
		return 0
	}
	var cjk, asciiAlnum, other int
	for _, r := range s {
		switch {
		case unicode.Is(unicode.Han, r) || (r >= 0x3040 && r <= 0x30FF) || (r >= 0xAC00 && r <= 0xD7AF):
			cjk++
		case (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9'):
			asciiAlnum++
		case !unicode.IsSpace(r):
			other++
		}
	}
	// Modern DeepSeek/Qwen/GPT BPE tokenizers average ~0.75 tokens per CJK character and ~1 token per 3.8 ASCII alnum chars + punctuation.
	est := int(math.Ceil(float64(cjk)*0.75 + float64(asciiAlnum)/3.8 + float64(other)*0.45))
	if est < 1 {
		est = 1
	}
	return est
}

// DirectUsageRecord describes an LLM call to record directly into token analytics telemetry.
type DirectUsageRecord struct {
	WorkspaceID      string
	RunID            string
	ParentRunID      string
	StepID           string
	Feature          string // chat | interpret | task_run | council | translate | briefing | probe
	Provider         string
	Protocol         string
	ModelID          string
	ModelName        string
	PromptTokens     int
	CompletionTokens int
	ReasoningTokens  int
	LatencyMs        int64
	CostUnits        float64
	IsBYOKExternal   bool
	IsBuiltinFree    bool
}

// EnrichSettledEntry attaches rich model/feature/reasoning/latency telemetry to an already-settled AT-07 LedgerEntry.
func (bl *BudgetLedger) EnrichSettledEntry(ledgerID string, rec DirectUsageRecord) {
	if bl == nil || strings.TrimSpace(ledgerID) == "" {
		return
	}
	bl.mu.Lock()
	defer bl.mu.Unlock()
	ent, ok := bl.entries[strings.TrimSpace(ledgerID)]
	if !ok || ent == nil {
		return
	}
	if rec.Feature != "" {
		ent.Feature = rec.Feature
	}
	if rec.Provider != "" {
		ent.Provider = rec.Provider
	}
	if rec.Protocol != "" {
		ent.Protocol = rec.Protocol
	}
	if rec.ModelName != "" {
		ent.ModelName = rec.ModelName
	}
	if rec.ReasoningTokens > 0 {
		ent.ReasoningTokens = rec.ReasoningTokens
	}
	ent.TotalTokens = ent.PromptTokens + ent.CompletionTokens + ent.ReasoningTokens
	if rec.LatencyMs > 0 {
		ent.LatencyMs = rec.LatencyMs
	}
	ent.IsBuiltinFree = rec.IsBuiltinFree
	_ = bl.saveLocked()
}

// RecordDirectUsage persists full token consumption telemetry for non-capped LLM calls
// (Chat, News AI Interpretation, Multi-Specialist Council, Headline Translation, etc.)
// without disturbing AT-07 atomic Run budget reservations.
func (bl *BudgetLedger) RecordDirectUsage(rec DirectUsageRecord) *LedgerEntry {
	if bl == nil {
		return nil
	}
	pTok := rec.PromptTokens
	cTok := rec.CompletionTokens
	rTok := rec.ReasoningTokens
	if pTok < 0 {
		pTok = 0
	}
	if cTok < 0 {
		cTok = 0
	}
	if rTok < 0 {
		rTok = 0
	}
	totalTok := pTok + cTok + rTok
	if totalTok == 0 {
		return nil
	}

	ws := strings.TrimSpace(rec.WorkspaceID)
	if ws == "" {
		ws = "personal"
	}
	feat := strings.TrimSpace(rec.Feature)
	if feat == "" {
		if strings.TrimSpace(rec.RunID) != "" {
			feat = "task_run"
		} else {
			feat = "chat"
		}
	}
	mdlName := strings.TrimSpace(rec.ModelName)
	if mdlName == "" {
		mdlName = strings.TrimSpace(rec.ModelID)
	}
	if mdlName == "" {
		mdlName = "deepseek-v4.1-flash-adaptive"
	}
	prov := strings.TrimSpace(rec.Provider)
	if prov == "" {
		prov = "stepx_builtin"
	}

	cost := roundUnits(rec.CostUnits)
	if rec.IsBuiltinFree {
		cost = 0
	}
	extCost := 0.0
	if rec.IsBYOKExternal {
		extCost = cost
	}

	now := time.Now()
	entry := &LedgerEntry{
		LedgerID:         genLedgerID("tok"),
		WorkspaceID:      ws,
		RunID:            strings.TrimSpace(rec.RunID),
		ParentRunID:      strings.TrimSpace(rec.ParentRunID),
		StepID:           strings.TrimSpace(rec.StepID),
		Category:         "llm",
		Feature:          feat,
		Provider:         prov,
		Protocol:         strings.TrimSpace(rec.Protocol),
		ModelID:          nonEmptyLedger(rec.ModelID, mdlName),
		ModelName:        mdlName,
		IsBYOKExternal:   rec.IsBYOKExternal,
		IsBuiltinFree:    rec.IsBuiltinFree,
		MeterOnly:        true,
		SettledUnits:     cost,
		ExternalBYOKCost: extCost,
		PromptTokens:     pTok,
		CompletionTokens: cTok,
		ReasoningTokens:  rTok,
		TotalTokens:      totalTok,
		LatencyMs:        rec.LatencyMs,
		Status:           LedgerSettled,
		CreatedAt:        now,
		UpdatedAt:        now,
	}

	bl.mu.Lock()
	defer bl.mu.Unlock()
	bl.entries[entry.LedgerID] = entry
	bl.pruneOldMeterEntriesLocked(2500)
	_ = bl.saveLocked()
	cp := *entry
	return &cp
}

func (bl *BudgetLedger) pruneOldMeterEntriesLocked(maxEntries int) {
	if len(bl.entries) <= maxEntries {
		return
	}
	var meterList []*LedgerEntry
	for _, e := range bl.entries {
		if e != nil && e.MeterOnly && e.Status == LedgerSettled {
			meterList = append(meterList, e)
		}
	}
	if len(bl.entries)-len(meterList) >= maxEntries || len(meterList) == 0 {
		return
	}
	sort.Slice(meterList, func(i, j int) bool {
		return meterList[i].CreatedAt.Before(meterList[j].CreatedAt)
	})
	toArchive := len(bl.entries) - maxEntries
	if toArchive > len(meterList) {
		toArchive = len(meterList)
	}
	if bl.archivedRollup == nil {
		bl.archivedRollup = make(map[string]*DailyTokenRollup)
	}
	for i := 0; i < toArchive; i++ {
		e := meterList[i]
		day := e.CreatedAt.Local().Format("2006-01-02")
		ws := nonEmptyLedger(e.WorkspaceID, "personal")
		rKey := ws + "|" + day
		rl, ok := bl.archivedRollup[rKey]
		if !ok || rl == nil {
			rl = &DailyTokenRollup{Date: day, WorkspaceID: ws}
			bl.archivedRollup[rKey] = rl
		}
		tot := e.TotalTokens
		if tot == 0 {
			tot = e.PromptTokens + e.CompletionTokens + e.ReasoningTokens
		}
		rl.Calls++
		rl.PromptTokens += e.PromptTokens
		rl.CompletionTokens += e.CompletionTokens
		rl.ReasoningTokens += e.ReasoningTokens
		rl.TotalTokens += tot
		if e.IsBuiltinFree || e.Provider == "stepx_builtin" {
			rl.BuiltinFreeTokens += tot
		} else {
			rl.BYOKPaidTokens += tot
			rl.BYOKCostUnits = roundUnits(rl.BYOKCostUnits + e.SettledUnits)
		}
		rl.TotalLatencyMs += e.LatencyMs
		delete(bl.entries, e.LedgerID)
	}
}

// ResetTokenTelemetry clears settled token analytics records & archived rollups for a workspace while keeping active Run reservations intact.
func (bl *BudgetLedger) ResetTokenTelemetry(workspaceID string) int {
	if bl == nil {
		return 0
	}
	ws := strings.TrimSpace(workspaceID)
	bl.mu.Lock()
	defer bl.mu.Unlock()
	removed := 0
	for id, e := range bl.entries {
		if e == nil {
			continue
		}
		if ws != "" && e.WorkspaceID != ws {
			continue
		}
		if e.Status == LedgerSettled {
			delete(bl.entries, id)
			removed++
		}
	}
	for k, r := range bl.archivedRollup {
		if r == nil || ws == "" || r.WorkspaceID == ws {
			delete(bl.archivedRollup, k)
		}
	}
	_ = bl.saveLocked()
	return removed
}

type PeriodTokenWindow struct {
	Calls             int     `json:"calls"`
	PromptTokens      int     `json:"prompt_tokens"`
	CompletionTokens  int     `json:"completion_tokens"`
	ReasoningTokens   int     `json:"reasoning_tokens"`
	TotalTokens       int     `json:"total_tokens"`
	BuiltinFreeTokens int     `json:"builtin_free_tokens"`
	BYOKPaidTokens    int     `json:"byok_paid_tokens"`
	EstBYOKCostUnits  float64 `json:"est_byok_cost_units"`
	AvgLatencyMs      int64   `json:"avg_latency_ms"`
}

type DailyTrendPoint struct {
	Date             string `json:"date"`       // YYYY-MM-DD
	ShortDate        string `json:"short_date"` // MM-DD
	Calls            int    `json:"calls"`
	PromptTokens     int    `json:"prompt_tokens"`
	CompletionTokens int    `json:"completion_tokens"`
	ReasoningTokens  int    `json:"reasoning_tokens"`
	TotalTokens      int    `json:"total_tokens"`
}

type FeatureTokenStat struct {
	Feature          string  `json:"feature"`
	Calls            int     `json:"calls"`
	PromptTokens     int     `json:"prompt_tokens"`
	CompletionTokens int     `json:"completion_tokens"`
	ReasoningTokens  int     `json:"reasoning_tokens"`
	TotalTokens      int     `json:"total_tokens"`
	SharePct         float64 `json:"share_pct"`
}

type ModelTokenStat struct {
	ModelName        string  `json:"model_name"`
	Provider         string  `json:"provider"`
	IsBuiltinFree    bool    `json:"is_builtin_free"`
	Calls            int     `json:"calls"`
	PromptTokens     int     `json:"prompt_tokens"`
	CompletionTokens int     `json:"completion_tokens"`
	ReasoningTokens  int     `json:"reasoning_tokens"`
	TotalTokens      int     `json:"total_tokens"`
	AvgLatencyMs     int64   `json:"avg_latency_ms"`
	EstCostUnits     float64 `json:"est_cost_units"`
	SharePct         float64 `json:"share_pct"`
}

type TokenCallLogItem struct {
	LedgerID         string    `json:"ledger_id"`
	Timestamp        time.Time `json:"timestamp"`
	Feature          string    `json:"feature"`
	ModelName        string    `json:"model_name"`
	Provider         string    `json:"provider"`
	IsBuiltinFree    bool      `json:"is_builtin_free"`
	PromptTokens     int       `json:"prompt_tokens"`
	CompletionTokens int       `json:"completion_tokens"`
	ReasoningTokens  int       `json:"reasoning_tokens"`
	TotalTokens      int       `json:"total_tokens"`
	LatencyMs        int64     `json:"latency_ms"`
	RunID            string    `json:"run_id,omitempty"`
}

type TokenAnalyticsReport struct {
	WorkspaceID            string             `json:"workspace_id"`
	GeneratedAt            string             `json:"generated_at"`
	StepXMonthlyPoolTokens int64              `json:"stepx_monthly_pool_tokens"`
	StepXMonthlyPoolRatio  float64            `json:"stepx_monthly_pool_ratio_pct"`
	DailyBudgetLimit       float64            `json:"daily_budget_limit"`
	Today                  PeriodTokenWindow  `json:"today"`
	Month                  PeriodTokenWindow  `json:"month"`
	AllTime                PeriodTokenWindow  `json:"all_time"`
	DailyTrend             []DailyTrendPoint  `json:"daily_trend"`
	ByFeature              []FeatureTokenStat `json:"by_feature"`
	ByModel                []ModelTokenStat   `json:"by_model"`
	RecentCalls            []TokenCallLogItem `json:"recent_calls"`
}

const StepXMonthlyTokenPool int64 = 10_000_000_000 // 10B monthly StepX built-in pool benchmark

// ComputeTokenAnalytics aggregates Today, Current Month, All-Time, 7-day daily trend,
// feature breakdown, model/channel breakdown, and recent per-request call logs.
func (bl *BudgetLedger) ComputeTokenAnalytics(workspaceID string, now time.Time) TokenAnalyticsReport {
	loc := time.Local
	if now.IsZero() {
		now = time.Now()
	} else if now.Location() != nil {
		loc = now.Location()
	}
	localNow := now.In(loc)
	todayKey := localNow.Format("2006-01-02")
	monthPrefix := localNow.Format("2006-01")
	ws := strings.TrimSpace(workspaceID)

	rep := TokenAnalyticsReport{
		WorkspaceID:            nonEmptyLedger(ws, "all"),
		GeneratedAt:            localNow.Format(time.RFC3339),
		StepXMonthlyPoolTokens: StepXMonthlyTokenPool,
		DailyBudgetLimit:       20.0,
		DailyTrend:             make([]DailyTrendPoint, 0, 7),
		ByFeature:              []FeatureTokenStat{},
		ByModel:                []ModelTokenStat{},
		RecentCalls:            []TokenCallLogItem{},
	}
	if bl == nil {
		return rep
	}

	bl.mu.RLock()
	defer bl.mu.RUnlock()

	if ent, ok := bl.entitlements[nonEmptyLedger(ws, "personal")]; ok && ent != nil && ent.PeriodLimit > 0 {
		rep.DailyBudgetLimit = ent.PeriodLimit
	}

	trendMap := make(map[string]*DailyTrendPoint, 7)
	for d := 6; d >= 0; d-- {
		dt := localNow.AddDate(0, 0, -d)
		dk := dt.Format("2006-01-02")
		pt := &DailyTrendPoint{
			Date:      dk,
			ShortDate: dt.Format("01-02"),
		}
		trendMap[dk] = pt
		rep.DailyTrend = append(rep.DailyTrend, *pt)
	}

	type latAcc struct {
		todayLat int64
		todayCnt int
		monthLat int64
		monthCnt int
		allLat   int64
		allCnt   int
	}
	var la latAcc

	featMap := make(map[string]*FeatureTokenStat)
	type mdlAcc struct {
		stat   ModelTokenStat
		latSum int64
		latCnt int
	}
	modelMap := make(map[string]*mdlAcc)
	var recentRaw []*LedgerEntry

	addToWindow := func(w *PeriodTokenWindow, p, c, r, tot int, isFree bool, cost float64) {
		w.Calls++
		w.PromptTokens += p
		w.CompletionTokens += c
		w.ReasoningTokens += r
		w.TotalTokens += tot
		if isFree {
			w.BuiltinFreeTokens += tot
		} else {
			w.BYOKPaidTokens += tot
			w.EstBYOKCostUnits = roundUnits(w.EstBYOKCostUnits + cost)
		}
	}

	for _, rl := range bl.archivedRollup {
		if rl == nil || (ws != "" && rl.WorkspaceID != ws) {
			continue
		}
		rep.AllTime.Calls += rl.Calls
		rep.AllTime.PromptTokens += rl.PromptTokens
		rep.AllTime.CompletionTokens += rl.CompletionTokens
		rep.AllTime.ReasoningTokens += rl.ReasoningTokens
		rep.AllTime.TotalTokens += rl.TotalTokens
		rep.AllTime.BuiltinFreeTokens += rl.BuiltinFreeTokens
		rep.AllTime.BYOKPaidTokens += rl.BYOKPaidTokens
		rep.AllTime.EstBYOKCostUnits = roundUnits(rep.AllTime.EstBYOKCostUnits + rl.BYOKCostUnits)
		if rl.TotalLatencyMs > 0 && rl.Calls > 0 {
			la.allLat += rl.TotalLatencyMs
			la.allCnt += rl.Calls
		}
		if strings.HasPrefix(rl.Date, monthPrefix) {
			rep.Month.Calls += rl.Calls
			rep.Month.PromptTokens += rl.PromptTokens
			rep.Month.CompletionTokens += rl.CompletionTokens
			rep.Month.ReasoningTokens += rl.ReasoningTokens
			rep.Month.TotalTokens += rl.TotalTokens
			rep.Month.BuiltinFreeTokens += rl.BuiltinFreeTokens
			rep.Month.BYOKPaidTokens += rl.BYOKPaidTokens
			rep.Month.EstBYOKCostUnits = roundUnits(rep.Month.EstBYOKCostUnits + rl.BYOKCostUnits)
			if rl.TotalLatencyMs > 0 && rl.Calls > 0 {
				la.monthLat += rl.TotalLatencyMs
				la.monthCnt += rl.Calls
			}
		}
		if rl.Date == todayKey {
			rep.Today.Calls += rl.Calls
			rep.Today.PromptTokens += rl.PromptTokens
			rep.Today.CompletionTokens += rl.CompletionTokens
			rep.Today.ReasoningTokens += rl.ReasoningTokens
			rep.Today.TotalTokens += rl.TotalTokens
			rep.Today.BuiltinFreeTokens += rl.BuiltinFreeTokens
			rep.Today.BYOKPaidTokens += rl.BYOKPaidTokens
			rep.Today.EstBYOKCostUnits = roundUnits(rep.Today.EstBYOKCostUnits + rl.BYOKCostUnits)
			if rl.TotalLatencyMs > 0 && rl.Calls > 0 {
				la.todayLat += rl.TotalLatencyMs
				la.todayCnt += rl.Calls
			}
		}
		if pt, ok := trendMap[rl.Date]; ok {
			pt.Calls += rl.Calls
			pt.PromptTokens += rl.PromptTokens
			pt.CompletionTokens += rl.CompletionTokens
			pt.ReasoningTokens += rl.ReasoningTokens
			pt.TotalTokens += rl.TotalTokens
		}
	}

	for _, e := range bl.entries {
		if e == nil || e.Status != LedgerSettled || e.Category != "llm" {
			continue
		}
		if ws != "" && e.WorkspaceID != ws {
			continue
		}
		tot := e.TotalTokens
		if tot == 0 {
			tot = e.PromptTokens + e.CompletionTokens + e.ReasoningTokens
		}
		if tot <= 0 {
			continue
		}
		isFree := e.IsBuiltinFree || (!e.IsBYOKExternal && (e.Provider == "" || e.Provider == "stepx_builtin" || e.Protocol == "stepx_builtin" || strings.HasPrefix(e.ModelID, "stepx_")))
		cost := e.SettledUnits
		if isFree {
			cost = 0
		}

		eLocal := e.CreatedAt.In(loc)
		dKey := eLocal.Format("2006-01-02")

		addToWindow(&rep.AllTime, e.PromptTokens, e.CompletionTokens, e.ReasoningTokens, tot, isFree, cost)
		if e.LatencyMs > 0 {
			la.allLat += e.LatencyMs
			la.allCnt++
		}
		if strings.HasPrefix(dKey, monthPrefix) {
			addToWindow(&rep.Month, e.PromptTokens, e.CompletionTokens, e.ReasoningTokens, tot, isFree, cost)
			if e.LatencyMs > 0 {
				la.monthLat += e.LatencyMs
				la.monthCnt++
			}
		}
		if dKey == todayKey {
			addToWindow(&rep.Today, e.PromptTokens, e.CompletionTokens, e.ReasoningTokens, tot, isFree, cost)
			if e.LatencyMs > 0 {
				la.todayLat += e.LatencyMs
				la.todayCnt++
			}
		}
		if pt, ok := trendMap[dKey]; ok {
			pt.Calls++
			pt.PromptTokens += e.PromptTokens
			pt.CompletionTokens += e.CompletionTokens
			pt.ReasoningTokens += e.ReasoningTokens
			pt.TotalTokens += tot
		}

		feat := nonEmptyLedger(e.Feature, "chat")
		if e.Feature == "" && e.RunID != "" {
			feat = "task_run"
		}
		fs, ok := featMap[feat]
		if !ok {
			fs = &FeatureTokenStat{Feature: feat}
			featMap[feat] = fs
		}
		fs.Calls++
		fs.PromptTokens += e.PromptTokens
		fs.CompletionTokens += e.CompletionTokens
		fs.ReasoningTokens += e.ReasoningTokens
		fs.TotalTokens += tot

		mdl := nonEmptyLedger(e.ModelName, e.ModelID, "deepseek-v4.1-flash-adaptive")
		prov := nonEmptyLedger(e.Provider, "stepx_builtin")
		mKey := prov + "|" + mdl
		ma, ok := modelMap[mKey]
		if !ok {
			ma = &mdlAcc{
				stat: ModelTokenStat{
					ModelName:     mdl,
					Provider:      prov,
					IsBuiltinFree: isFree,
				},
			}
			modelMap[mKey] = ma
		}
		ma.stat.Calls++
		ma.stat.PromptTokens += e.PromptTokens
		ma.stat.CompletionTokens += e.CompletionTokens
		ma.stat.ReasoningTokens += e.ReasoningTokens
		ma.stat.TotalTokens += tot
		ma.stat.EstCostUnits = roundUnits(ma.stat.EstCostUnits + cost)
		if e.LatencyMs > 0 {
			ma.latSum += e.LatencyMs
			ma.latCnt++
		}

		recentRaw = append(recentRaw, e)
	}

	if la.todayCnt > 0 {
		rep.Today.AvgLatencyMs = la.todayLat / int64(la.todayCnt)
	}
	if la.monthCnt > 0 {
		rep.Month.AvgLatencyMs = la.monthLat / int64(la.monthCnt)
	}
	if la.allCnt > 0 {
		rep.AllTime.AvgLatencyMs = la.allLat / int64(la.allCnt)
	}
	if rep.Month.BuiltinFreeTokens > 0 && StepXMonthlyTokenPool > 0 {
		rep.StepXMonthlyPoolRatio = math.Round((float64(rep.Month.BuiltinFreeTokens)/float64(StepXMonthlyTokenPool))*100*10000) / 10000
	}

	for i := range rep.DailyTrend {
		if pt, ok := trendMap[rep.DailyTrend[i].Date]; ok {
			rep.DailyTrend[i] = *pt
		}
	}

	activeTotal := 0
	for _, fs := range featMap {
		activeTotal += fs.TotalTokens
	}
	for _, fs := range featMap {
		if activeTotal > 0 {
			fs.SharePct = math.Round((float64(fs.TotalTokens)/float64(activeTotal))*1000) / 10
		}
		rep.ByFeature = append(rep.ByFeature, *fs)
	}
	sort.Slice(rep.ByFeature, func(i, j int) bool {
		return rep.ByFeature[i].TotalTokens > rep.ByFeature[j].TotalTokens
	})

	for _, ma := range modelMap {
		if ma.latCnt > 0 {
			ma.stat.AvgLatencyMs = ma.latSum / int64(ma.latCnt)
		}
		if activeTotal > 0 {
			ma.stat.SharePct = math.Round((float64(ma.stat.TotalTokens)/float64(activeTotal))*1000) / 10
		}
		rep.ByModel = append(rep.ByModel, ma.stat)
	}
	sort.Slice(rep.ByModel, func(i, j int) bool {
		return rep.ByModel[i].TotalTokens > rep.ByModel[j].TotalTokens
	})

	sort.Slice(recentRaw, func(i, j int) bool {
		return recentRaw[i].CreatedAt.After(recentRaw[j].CreatedAt)
	})
	if len(recentRaw) > 50 {
		recentRaw = recentRaw[:50]
	}
	for _, e := range recentRaw {
		tot := e.TotalTokens
		if tot == 0 {
			tot = e.PromptTokens + e.CompletionTokens + e.ReasoningTokens
		}
		feat := nonEmptyLedger(e.Feature, "chat")
		if e.Feature == "" && e.RunID != "" {
			feat = "task_run"
		}
		isFree := e.IsBuiltinFree || (!e.IsBYOKExternal && (e.Provider == "" || e.Provider == "stepx_builtin" || e.Protocol == "stepx_builtin" || strings.HasPrefix(e.ModelID, "stepx_")))
		rep.RecentCalls = append(rep.RecentCalls, TokenCallLogItem{
			LedgerID:         e.LedgerID,
			Timestamp:        e.CreatedAt,
			Feature:          feat,
			ModelName:        nonEmptyLedger(e.ModelName, e.ModelID, "deepseek-v4.1-flash-adaptive"),
			Provider:         nonEmptyLedger(e.Provider, "stepx_builtin"),
			IsBuiltinFree:    isFree,
			PromptTokens:     e.PromptTokens,
			CompletionTokens: e.CompletionTokens,
			ReasoningTokens:  e.ReasoningTokens,
			TotalTokens:      tot,
			LatencyMs:        e.LatencyMs,
			RunID:            e.RunID,
		})
	}
	return rep
}

func nonEmptyLedger(vals ...string) string {
	for _, v := range vals {
		if strings.TrimSpace(v) != "" {
			return strings.TrimSpace(v)
		}
	}
	return ""
}

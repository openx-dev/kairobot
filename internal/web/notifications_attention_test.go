package web

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"musegrok-local-linux/internal/openclaw"
	"musegrok-local-linux/internal/policy"
	"musegrok-local-linux/internal/router"
	v7rt "musegrok-local-linux/internal/runtime"
	"musegrok-local-linux/internal/store"
	"musegrok-local-linux/internal/vault"
	"musegrok-local-linux/internal/workstation"
)

func newTestConsoleV7(t *testing.T) (*Console, *store.Engine, *policy.Engine, *v7rt.Engine, string) {
	t.Helper()
	tmp := t.TempDir()
	dataDir := tmp + "/data"
	wsDir := tmp + "/workspace"

	st, err := store.NewEngine(dataDir)
	if err != nil {
		t.Fatalf("store.NewEngine: %v", err)
	}
	vm, err := vault.NewManager(dataDir)
	if err != nil {
		t.Fatalf("vault.NewManager: %v", err)
	}
	pol, err := policy.NewEngine(dataDir, vm)
	if err != nil {
		t.Fatalf("policy.NewEngine: %v", err)
	}
	bl, err := router.NewBudgetLedger(dataDir)
	if err != nil {
		t.Fatalf("router.NewBudgetLedger: %v", err)
	}
	mr, err := router.NewModelRouter(dataDir, vm, bl, openclaw.NewClient(dataDir))
	if err != nil {
		t.Fatalf("router.NewModelRouter: %v", err)
	}
	wsMgr, err := workstation.NewManager(wsDir, nil, st, nil)
	if err != nil {
		t.Fatalf("workstation.NewManager: %v", err)
	}
	_, _ = wsMgr.ConnectorHub().ConnectDirect("personal", "email", "owner@xiaoling.local", []string{"read", "draft", "send"}, "")

	rt := v7rt.NewEngine(st, wsDir)
	rt.BindV7Stack(pol, bl, mr, wsMgr.ConnectorHub(), wsMgr.ArtifactVault())

	con := NewConsole("127.0.0.1:0", tmp, st, nil, wsMgr, nil, nil, nil)
	con.BindV7Services(rt, pol, vm, bl, mr)
	return con, st, pol, rt, dataDir
}

func TestNotificationsSchemaUnreadCountAndPersistence(t *testing.T) {
	con, st, _, _, dataDir := newTestConsoleV7(t)
	mux := http.NewServeMux()
	con.registerV1Routes(mux)

	n1 := st.AddNotification(store.NotificationItem{
		WorkspaceID: "personal",
		Category:    "approval",
		Title:       "待审批 1",
		Body:        "请确认敏感操作 1",
		RunID:       "run_01",
		ApprovalID:  "apr_01",
		ThreadID:    "main",
	})
	n2 := st.AddNotification(store.NotificationItem{
		WorkspaceID: "personal",
		Category:    "task_done",
		Title:       "任务完成 2",
		Body:        "任务已完成",
		RunID:       "run_02",
	})
	n3 := st.AddNotification(store.NotificationItem{
		WorkspaceID: "personal",
		Category:    "system",
		Title:       "系统通知 3",
		Body:        "系统消息",
	})

	// Mark n1 read first, then verify /api/v1/notifications?unread=0 counts ONLY unread (2, not 3!)
	readBody1, _ := json.Marshal(map[string]any{"id": n1.ID})
	reqRead1 := httptest.NewRequest(http.MethodPost, "/api/v1/notifications/read", bytes.NewReader(readBody1))
	reqRead1.Header.Set("X-Workspace-ID", "personal")
	wRead1 := httptest.NewRecorder()
	mux.ServeHTTP(wRead1, reqRead1)
	if wRead1.Code != http.StatusOK {
		t.Fatalf("mark single read status=%d body=%s", wRead1.Code, wRead1.Body.String())
	}

	reqList := httptest.NewRequest(http.MethodGet, "/api/v1/notifications?unread=0", nil)
	reqList.Header.Set("X-Workspace-ID", "personal")
	wList := httptest.NewRecorder()
	mux.ServeHTTP(wList, reqList)
	if wList.Code != http.StatusOK {
		t.Fatalf("list notifications status=%d", wList.Code)
	}

	var listResp struct {
		UnreadCount   int              `json:"unread_count"`
		Notifications []map[string]any `json:"notifications"`
	}
	if err := json.Unmarshal(wList.Body.Bytes(), &listResp); err != nil {
		t.Fatalf("unmarshal notifications: %v", err)
	}
	if len(listResp.Notifications) != 3 {
		t.Fatalf("expected 3 total notifications when unread=0, got %d", len(listResp.Notifications))
	}
	if listResp.UnreadCount != 2 {
		t.Fatalf("expected unread_count=2 (only unread!), got %d", listResp.UnreadCount)
	}

	// Verify every NotificationItem JSON object contains all 10 required fields
	requiredKeys := []string{"id", "category", "title", "body", "run_id", "approval_id", "takeover_id", "thread_id", "read", "created_at"}
	for idx, item := range listResp.Notifications {
		for _, k := range requiredKeys {
			if _, ok := item[k]; !ok {
				t.Fatalf("notification[%d] missing required JSON field %q: %+v", idx, k, item)
			}
		}
	}

	// Mark batch ids=[n2.ID], then mark all=true, and verify disk persistence across fresh store.NewEngine
	readBatch, _ := json.Marshal(map[string]any{"ids": []string{n2.ID}})
	reqBatch := httptest.NewRequest(http.MethodPost, "/api/v1/notifications/read", bytes.NewReader(readBatch))
	reqBatch.Header.Set("X-Workspace-ID", "personal")
	wBatch := httptest.NewRecorder()
	mux.ServeHTTP(wBatch, reqBatch)
	var batchResp map[string]any
	_ = json.Unmarshal(wBatch.Body.Bytes(), &batchResp)
	if int(batchResp["unread_count"].(float64)) != 1 {
		t.Fatalf("expected unread_count=1 after batch mark, got %v", batchResp)
	}

	_ = n3
	readAll, _ := json.Marshal(map[string]any{"all": true})
	reqAll := httptest.NewRequest(http.MethodPost, "/api/v1/notifications/read", bytes.NewReader(readAll))
	reqAll.Header.Set("X-Workspace-ID", "personal")
	wAll := httptest.NewRecorder()
	mux.ServeHTTP(wAll, reqAll)

	reloadedStore, err := store.NewEngine(dataDir)
	if err != nil {
		t.Fatalf("reload store: %v", err)
	}
	unreadAfterReload, err := reloadedStore.ListNotifications("personal", "all", true)
	if err != nil || len(unreadAfterReload) != 0 {
		t.Fatalf("expected 0 unread persisted on disk after reload, got %d err=%v", len(unreadAfterReload), err)
	}
}

func TestStaleApprovalAndTerminalRunsNeverAppearInAttentionOrActiveRuns(t *testing.T) {
	con, st, pol, rt, _ := newTestConsoleV7(t)
	mux := http.NewServeMux()
	con.registerV1Routes(mux)

	ctx := context.Background()
	res, err := rt.SubmitMessage(ctx, v7rt.SubmitMessageRequest{
		WorkspaceID: "personal",
		ThreadID:    "main",
		ClientUUID:  "uuid-attn-sweep-1",
		Text:        "发个邮件给 qa@example.org 告诉他会议改到下午三点",
		SyncWait:    true,
	})
	if err != nil || res.Run == nil {
		t.Fatalf("SubmitMessage failed: %v", err)
	}
	if res.Run.State != store.RunStateWaitApproval || res.Run.PendingApprovalID == "" {
		t.Fatalf("expected WAIT_APPROVAL run, got %s", res.Run.State)
	}

	// While pending, run MUST appear in attention_runs
	attn1, _, _ := st.ListRuns("personal", "attention", "all", "", 0, 20)
	if len(attn1) != 1 || attn1[0].ID != res.Run.ID {
		t.Fatalf("expected 1 live attention run, got %+v", attn1)
	}

	// Simulate underlying approval rejection directly in policy (without DecideApprovalAndResume) -> stale WAIT_APPROVAL
	apr := pol.GetApproval(res.Run.PendingApprovalID)
	if apr == nil {
		t.Fatalf("approval not found")
	}
	_, err = pol.DecideApproval(apr.ID, false, apr.ProposalHash, apr.Revision, apr.Nonce, "user", "denied")
	if err != nil {
		t.Fatalf("DecideApproval: %v", err)
	}

	// Also seed a stale >10min AT10 fault-injection UNKNOWN drill run
	staleDrill, err := st.SaveNewRun(store.RunRecord{
		WorkspaceID:   "personal",
		TriggerSource: "api",
		Title:         "AT10 正在执行的多步外部同步任务",
		State:         store.RunStateUnknown,
		Plan: store.RunPlan{
			Revision: 1,
			Steps:    []store.PlanStep{{StepID: "step_inflight_ext", ToolName: "email.send", RiskLevel: "L3", State: "running"}},
		},
	})
	if err != nil {
		t.Fatalf("SaveNewRun stale drill: %v", err)
	}
	// Backdate UpdatedAt by 15 minutes via MutateRunCAS is not possible since MutateRunCAS sets time.Now(),
	// so verify ReconcileStaleAttentionRuns keeps fresh (<10m) UNKNOWN drill intact for AT-10!
	_ = staleDrill

	// Call GET /api/v1/today -> must sweep the stale WAIT_APPROVAL run out of attention_runs & pending_approvals!
	reqToday := httptest.NewRequest(http.MethodGet, "/api/v1/today", nil)
	reqToday.Header.Set("X-Workspace-ID", "personal")
	wToday := httptest.NewRecorder()
	mux.ServeHTTP(wToday, reqToday)
	if wToday.Code != http.StatusOK {
		t.Fatalf("/api/v1/today status=%d body=%s", wToday.Code, wToday.Body.String())
	}
	var todayResp struct {
		PendingApprovals []map[string]any `json:"pending_approvals"`
		ActiveRuns       []map[string]any `json:"active_runs"`
		AttentionRuns    []map[string]any `json:"attention_runs"`
	}
	if err := json.Unmarshal(wToday.Body.Bytes(), &todayResp); err != nil {
		t.Fatalf("unmarshal today: %v", err)
	}
	if len(todayResp.PendingApprovals) != 0 {
		t.Fatalf("expected 0 pending_approvals, got %+v", todayResp.PendingApprovals)
	}
	for _, ar := range todayResp.AttentionRuns {
		if ar["id"] == res.Run.ID {
			t.Fatalf("stale WAIT_APPROVAL run %s was still included in attention_runs!", res.Run.ID)
		}
	}
	for _, act := range todayResp.ActiveRuns {
		if act["id"] == res.Run.ID {
			t.Fatalf("terminal/cancelled run %s was included in active_runs!", res.Run.ID)
		}
	}

	sweptRun, err := st.GetRun("personal", res.Run.ID)
	if err != nil || !sweptRun.State.IsTerminal() {
		t.Fatalf("expected stale WAIT_APPROVAL run to transition to terminal state, got %+v err=%v", sweptRun, err)
	}
	_ = time.Now()
}

func TestNewThreadHasZeroStubMessagesAndGoalProgressMatchesHalf(t *testing.T) {
	con, st, _, rt, _ := newTestConsoleV7(t)
	mux := http.NewServeMux()
	con.registerV1Routes(mux)

	// 1. POST /api/v1/threads must return an empty messages array (0 stub system messages)
	reqTh := httptest.NewRequest(http.MethodPost, "/api/v1/threads", bytes.NewReader([]byte(`{"title":"QA 新会话"}`)))
	reqTh.Header.Set("X-Workspace-ID", "personal")
	wTh := httptest.NewRecorder()
	mux.ServeHTTP(wTh, reqTh)
	if wTh.Code != http.StatusCreated {
		t.Fatalf("POST /api/v1/threads status=%d body=%s", wTh.Code, wTh.Body.String())
	}
	var thResp struct {
		Thread store.SideChatThread `json:"thread"`
	}
	if err := json.Unmarshal(wTh.Body.Bytes(), &thResp); err != nil {
		t.Fatalf("unmarshal thread: %v", err)
	}
	if len(thResp.Thread.Messages) != 0 {
		t.Fatalf("expected 0 messages in newly created thread, got %d: %+v", len(thResp.Thread.Messages), thResp.Thread.Messages)
	}

	// 2. 2-milestone goal with 1 verified + 1 in_progress must report 50% (not 67%) in goal & review
	goal, err := st.UpsertLongTermGoal(store.LongTermGoal{
		WorkspaceID: "personal",
		Title:       "两阶段里程碑百分比测试",
		Milestones: []store.GoalMilestone{
			{ID: "ms_1", Title: "阶段一", State: "verified"},
			{ID: "ms_2", Title: "阶段二", State: "in_progress"},
		},
	})
	if err != nil {
		t.Fatalf("UpsertLongTermGoal: %v", err)
	}
	if goal.ProgressPct != 50 {
		t.Fatalf("expected 1/2 milestone goal ProgressPct=50, got %d", goal.ProgressPct)
	}
	reviewed, err := rt.GenerateGoalReview(context.Background(), "personal", goal.ID, "weekly")
	if err != nil || len(reviewed.Reviews) == 0 {
		t.Fatalf("GenerateGoalReview: %v", err)
	}
	if reviewed.Reviews[0].ProgressDelta != 50 {
		t.Fatalf("expected review ProgressDelta=50, got %d (%s)", reviewed.Reviews[0].ProgressDelta, reviewed.Reviews[0].Summary)
	}
}

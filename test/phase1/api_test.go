package phase1

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"

	"github.com/NNXLDG/gpu-sched-sim/internal/domain"
	"github.com/NNXLDG/gpu-sched-sim/internal/httpapi"
	mysqlstore "github.com/NNXLDG/gpu-sched-sim/internal/store/mysql"
)

func TestHTTPDraftSubmitAndCancel(t *testing.T) {
	gin.SetMode(gin.TestMode)
	env := newTestEnv(t)
	router := httpapi.NewRouter(
		env.store,
		slog.New(slog.NewTextHandler(io.Discard, nil)),
		4<<20,
	)

	recorder := performRequest(t, router, http.MethodPost, "/api/tasks", `{"name":"api-task"}`, nil)
	if recorder.Code != http.StatusCreated {
		t.Fatalf("create task status = %d: %s", recorder.Code, recorder.Body.String())
	}
	created := decodeTaskDetail(t, recorder)

	draftBody, err := json.Marshal(map[string]any{
		"entrypoint": "train.py",
		"config":     map[string]any{"batch_size": 2},
		"files": []map[string]any{
			{
				"path":           "train.py",
				"content_base64": base64.StdEncoding.EncodeToString([]byte("print('hello')\n")),
			},
		},
	})
	mustNoErr(t, err)
	recorder = performRequest(t, router, http.MethodPut, "/api/tasks/"+idPath(created.TaskID)+"/draft", string(draftBody), nil)
	if recorder.Code != http.StatusOK {
		t.Fatalf("save draft status = %d: %s", recorder.Code, recorder.Body.String())
	}
	saved := decodeTaskDetail(t, recorder)
	if saved.Status != domain.TaskCreated || saved.Draft == nil || len(saved.Draft.Files) != 1 {
		t.Fatalf("saved draft is incomplete: %+v", saved)
	}

	recorder = performRequest(t, router, http.MethodPost, "/api/tasks/"+idPath(created.TaskID)+"/submit", "", nil)
	if recorder.Code != http.StatusBadRequest {
		t.Fatalf("submit without idempotency key status = %d, want 400", recorder.Code)
	}
	recorder = performRequest(
		t, router, http.MethodPost, "/api/tasks/"+idPath(created.TaskID)+"/submit", "",
		map[string]string{"Idempotency-Key": "api-key"},
	)
	if recorder.Code != http.StatusOK {
		t.Fatalf("submit status = %d: %s", recorder.Code, recorder.Body.String())
	}
	submitted := decodeTaskDetail(t, recorder)
	if submitted.Status != domain.TaskSubmitted {
		t.Fatalf("submitted status = %s, want SUBMITTED", submitted.Status)
	}
	recorder = performRequest(
		t, router, http.MethodPost, "/api/tasks/"+idPath(created.TaskID)+"/submit", "",
		map[string]string{"Idempotency-Key": "api-key"},
	)
	if recorder.Code != http.StatusOK {
		t.Fatalf("duplicate submit status = %d: %s", recorder.Code, recorder.Body.String())
	}
	if got := env.count("SELECT COUNT(*) FROM outbox_messages WHERE aggregate_id = ?", created.TaskID); got != 1 {
		t.Fatalf("outbox rows after duplicate submit = %d, want 1", got)
	}
	recorder = performRequest(t, router, http.MethodPut, "/api/tasks/"+idPath(created.TaskID)+"/draft", string(draftBody), nil)
	if recorder.Code != http.StatusConflict {
		t.Fatalf("editing submitted draft status = %d, want 409", recorder.Code)
	}
	recorder = performRequest(t, router, http.MethodPost, "/api/tasks/"+idPath(created.TaskID)+"/cancel", "", nil)
	if recorder.Code != http.StatusOK {
		t.Fatalf("cancel status = %d: %s", recorder.Code, recorder.Body.String())
	}
	cancelled := decodeTaskDetail(t, recorder)
	if cancelled.Status != domain.TaskCancelled {
		t.Fatalf("cancelled status = %s", cancelled.Status)
	}
	recorder = performRequest(t, router, http.MethodGet, "/api/tasks/"+idPath(created.TaskID), "", nil)
	if recorder.Code != http.StatusOK {
		t.Fatalf("get task status = %d", recorder.Code)
	}
	recorder = performRequest(t, router, http.MethodGet, "/api/health", "", nil)
	if recorder.Code != http.StatusOK {
		t.Fatalf("health status = %d", recorder.Code)
	}
	recorder = performRequest(t, router, http.MethodGet, "/api/tasks/999999", "", nil)
	if recorder.Code != http.StatusNotFound {
		t.Fatalf("missing task status = %d, want 404", recorder.Code)
	}
}

func TestDraftValidationAndRollback(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()
	draft, err := env.store.CreateDraft(ctx, mysqlstore.CreateDraftInput{Name: "validation"})
	mustNoErr(t, err)
	badFiles := []mysqlstore.DraftFileInput{{Path: "../escape.py", Content: []byte("x")}}
	entrypoint := "../escape.py"
	if _, err := env.store.SaveDraft(ctx, draft.TaskID, mysqlstore.SaveDraftInput{
		Entrypoint: &entrypoint,
		Files:      &badFiles,
	}); err == nil {
		t.Fatal("path traversal must be rejected")
	} else {
		mustErrIs(t, err, domain.ErrInvalid)
	}
	validFiles := []mysqlstore.DraftFileInput{{Path: "train.py", Content: []byte("print('x')\n")}}
	missingEntrypoint := "missing.py"
	if _, err := env.store.SaveDraft(ctx, draft.TaskID, mysqlstore.SaveDraftInput{
		Entrypoint: &missingEntrypoint,
		Files:      &validFiles,
	}); err == nil {
		t.Fatal("an entrypoint missing from the draft must be rejected")
	} else {
		mustErrIs(t, err, domain.ErrInvalid)
	}
	if got := env.count("SELECT COUNT(*) FROM task_draft_files WHERE task_id = ?", draft.TaskID); got != 0 {
		t.Fatalf("failed draft save left %d files behind", got)
	}
	config := json.RawMessage(`[]`)
	goodEntrypoint := "train.py"
	if _, err := env.store.SaveDraft(ctx, draft.TaskID, mysqlstore.SaveDraftInput{
		Entrypoint: &goodEntrypoint,
		Config:     config,
		Files:      &validFiles,
	}); err == nil {
		t.Fatal("a non-object config must be rejected")
	} else {
		mustErrIs(t, err, domain.ErrInvalid)
	}
}

func TestHTTPSnapshotIncludesExecutionTokenWhenAllocated(t *testing.T) {
	gin.SetMode(gin.TestMode)
	env := newTestEnv(t)
	allocated := env.allocatedTask("http-allocated",
		domain.DeviceRef{NodeID: "node-1", DeviceID: 1},
		domain.DeviceRef{NodeID: "node-1", DeviceID: 2},
	)
	router := httpapi.NewRouter(
		env.store,
		slog.New(slog.NewTextHandler(io.Discard, nil)),
		4<<20,
	)
	recorder := performRequest(t, router, http.MethodGet, "/api/tasks/"+idPath(allocated.TaskID), "", nil)
	if recorder.Code != http.StatusOK {
		t.Fatalf("get allocated task status = %d: %s", recorder.Code, recorder.Body.String())
	}
	detail := decodeTaskDetail(t, recorder)
	if detail.Status != domain.TaskAllocated {
		t.Fatalf("snapshot status = %s, want ALLOCATED", detail.Status)
	}
	if detail.ExecutionToken == "" || detail.ExecutionToken != allocated.ExecutionToken {
		t.Fatal("ALLOCATED HTTP snapshot did not expose the persisted execution_token")
	}
	if len(detail.Attempts) != 1 || len(detail.Attempts[0].Devices) != 2 {
		t.Fatalf("ALLOCATED HTTP snapshot attempts/devices are incomplete: %+v", detail.Attempts)
	}
}

func performRequest(
	t *testing.T,
	handler http.Handler,
	method, path, body string,
	headers map[string]string,
) *httptest.ResponseRecorder {
	t.Helper()
	request := httptest.NewRequest(method, path, strings.NewReader(body))
	if body != "" {
		request.Header.Set("Content-Type", "application/json")
	}
	for key, value := range headers {
		request.Header.Set(key, value)
	}
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, request)
	return recorder
}

func decodeTaskDetail(t *testing.T, recorder *httptest.ResponseRecorder) domain.TaskDetail {
	t.Helper()
	var detail domain.TaskDetail
	if err := json.NewDecoder(bytes.NewReader(recorder.Body.Bytes())).Decode(&detail); err != nil {
		t.Fatalf("decode task detail: %v; body=%s", err, recorder.Body.String())
	}
	return detail
}

func idPath(id uint64) string {
	return strconv.FormatUint(id, 10)
}

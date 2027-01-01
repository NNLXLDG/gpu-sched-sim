package httpapi

import (
	"encoding/json"
	"net/http"

	"github.com/gin-gonic/gin"

	"github.com/NNXLDG/gpu-sched-sim/internal/domain"
	mysqlstore "github.com/NNXLDG/gpu-sched-sim/internal/store/mysql"
)

type reportRequest struct {
	Kind               string          `json:"kind"`
	Attempt            int             `json:"attempt"`
	Seq                uint64          `json:"seq"`
	RunnerID           string          `json:"runner_id"`
	ExecutionToken     string          `json:"execution_token"`
	ProgressStep       *uint64         `json:"progress_step"`
	TotalSteps         *uint64         `json:"total_steps"`
	ExitCode           *int            `json:"exit_code"`
	TerminationReason  string          `json:"termination_reason"`
	FailureDetail      json.RawMessage `json:"failure_detail"`
	OOMPeakMemoryMB    *int            `json:"oom_peak_memory_mb"`
	ProcessGroupExited *bool           `json:"process_group_exited"`
}

type reportOutcome struct {
	Accepted           bool   `json:"accepted"`
	Kind               string `json:"kind"`
	Attempt            int    `json:"attempt"`
	Seq                uint64 `json:"seq"`
	Idempotent         bool   `json:"idempotent"`
	Released           bool   `json:"released"`
	Warning            string `json:"warning,omitempty"`
	ProcessGroupExited *bool  `json:"process_group_exited,omitempty"`
}

type reportResponse struct {
	*domain.TaskDetail
	Report reportOutcome `json:"report"`
}

func (a *API) reportSignal(c *gin.Context) {
	taskID, ok := a.taskID(c)
	if !ok {
		return
	}
	var request reportRequest
	if err := c.ShouldBindJSON(&request); err != nil {
		a.writeError(c, domain.ErrInvalid)
		return
	}
	result, err := a.store.ReportSignal(c.Request.Context(), mysqlstore.SignalReport{
		Kind: request.Kind, TaskID: taskID, Attempt: request.Attempt, Seq: request.Seq,
		RunnerID: request.RunnerID, ExecutionToken: request.ExecutionToken,
		ProgressStep: request.ProgressStep, TotalSteps: request.TotalSteps,
		ExitInfo: mysqlstore.ExitInfo{
			ExitCode: request.ExitCode, TerminationReason: request.TerminationReason,
			FailureDetail: request.FailureDetail, OOMPeakMemoryMB: request.OOMPeakMemoryMB,
		},
		ProcessGroupExited: request.ProcessGroupExited,
	})
	if err != nil {
		a.writeError(c, err)
		return
	}
	if result.Released && a.wake != nil {
		a.wake()
	}
	c.JSON(http.StatusOK, reportResponse{
		TaskDetail: publicTaskDetail(result.Detail),
		Report: reportOutcome{
			Accepted: true, Kind: result.Kind, Attempt: result.Attempt, Seq: result.Seq,
			Idempotent: result.Idempotent, Released: result.Released,
			Warning: result.Warning, ProcessGroupExited: result.ProcessGroupExited,
		},
	})
}

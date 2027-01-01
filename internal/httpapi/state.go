package httpapi

import (
	"net/http"
	"time"

	"github.com/gin-gonic/gin"

	"github.com/NNXLDG/gpu-sched-sim/internal/domain"
)

type healthThresholds struct {
	HeartbeatIntervalSeconds float64 `json:"heartbeat_interval_seconds"`
	StaleAfterSeconds        float64 `json:"stale_after_seconds"`
	StalledAfterSeconds      float64 `json:"stalled_after_seconds"`
	UnclaimedTimeoutSeconds  float64 `json:"unclaimed_timeout_seconds"`
}

type stateResponse struct {
	*domain.StateSnapshot
	Thresholds healthThresholds `json:"thresholds"`
}

func (a *API) state(c *gin.Context) {
	snapshot, err := a.store.Snapshot(c.Request.Context())
	if err != nil {
		a.writeError(c, err)
		return
	}
	// State tasks never include event history; the cursor is the global event
	// position from the same read transaction.
	tasks := make([]domain.TaskDetail, len(snapshot.Tasks))
	for index := range snapshot.Tasks {
		tasks[index] = *publicTaskDetail(&snapshot.Tasks[index])
	}
	snapshot.Tasks = tasks
	c.JSON(http.StatusOK, stateResponse{
		StateSnapshot: snapshot,
		Thresholds: healthThresholds{
			HeartbeatIntervalSeconds: seconds(a.heartbeatInterval),
			StaleAfterSeconds:        seconds(a.healthStaleAfter),
			StalledAfterSeconds:      seconds(a.healthStalledAfter),
			UnclaimedTimeoutSeconds:  seconds(a.unclaimedTimeout),
		},
	})
}

func seconds(duration time.Duration) float64 {
	return duration.Seconds()
}

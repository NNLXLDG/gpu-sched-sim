package httpapi

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"time"

	"github.com/gin-gonic/gin"

	"github.com/NNXLDG/gpu-sched-sim/internal/domain"
)

func publicEvents(events []domain.Event) []domain.Event {
	result := make([]domain.Event, len(events))
	for index, event := range events {
		result[index] = event
		var payload map[string]any
		if err := json.Unmarshal(event.Payload, &payload); err != nil {
			continue
		}
		if _, exists := payload["execution_token"]; exists {
			delete(payload, "execution_token")
			payload["execution_token_redacted"] = true
			encoded, err := json.Marshal(payload)
			if err == nil {
				result[index].Payload = encoded
			}
		}
	}
	return result
}

func publicTaskDetail(detail *domain.TaskDetail) *domain.TaskDetail {
	if detail == nil {
		return nil
	}
	copy := *detail
	if len(detail.Events) > 0 {
		copy.Events = publicEvents(detail.Events)
	}
	return &copy
}

func (a *API) events(c *gin.Context) {
	var taskID *uint64
	if raw := c.Query("task_id"); raw != "" {
		parsed, err := strconv.ParseUint(raw, 10, 64)
		if err != nil || parsed == 0 {
			a.writeError(c, domain.ErrInvalid)
			return
		}
		taskID = &parsed
	}

	var (
		after uint64
		err   error
	)
	if header := c.GetHeader("Last-Event-ID"); header != "" {
		after, err = strconv.ParseUint(header, 10, 64)
	} else if raw := c.Query("after"); raw != "" {
		after, err = strconv.ParseUint(raw, 10, 64)
	}
	if err != nil {
		a.writeError(c, domain.ErrInvalid)
		return
	}
	flusher, ok := c.Writer.(http.Flusher)
	if !ok {
		a.logger.Error("response writer does not support flushing")
		c.JSON(http.StatusInternalServerError, gin.H{"error": "streaming is not supported"})
		return
	}

	c.Header("Content-Type", "text/event-stream; charset=utf-8")
	c.Header("Cache-Control", "no-cache")
	c.Header("Connection", "keep-alive")
	c.Header("X-Accel-Buffering", "no")
	c.Status(http.StatusOK)
	if _, err := fmt.Fprint(c.Writer, "retry: 2000\n\n"); err != nil {
		return
	}
	flusher.Flush()

	repository := a.store
	ctx := c.Request.Context()
	poll := time.NewTicker(a.ssePollInterval)
	defer poll.Stop()
	keepalive := time.NewTicker(15 * time.Second)
	defer keepalive.Stop()

	writeEvent := func(event domain.Event) error {
		payload, err := json.Marshal(event)
		if err != nil {
			return err
		}
		if _, err := fmt.Fprintf(c.Writer, "id: %d\ndata: %s\n\n", event.EventID, payload); err != nil {
			return err
		}
		flusher.Flush()
		return nil
	}

	for {
		latest, err := repository.LatestEventID(ctx)
		if err != nil {
			if ctx.Err() == nil {
				a.logger.Error("read SSE latest cursor failed", "error", err)
			}
			return
		}
		if after > latest {
			reset, _ := json.Marshal(map[string]any{"cursor": latest, "after": after})
			if _, err := fmt.Fprintf(c.Writer, "event: reset\ndata: %s\n\n", reset); err != nil {
				return
			}
			flusher.Flush()
			return
		}
		events, err := repository.EventsAfter(ctx, after, taskID, 200)
		if err != nil {
			if ctx.Err() == nil {
				a.logger.Error("read SSE events failed", "error", err)
			}
			return
		}
		if len(events) > 0 {
			for _, event := range publicEvents(events) {
				if err := writeEvent(event); err != nil {
					return
				}
				after = event.EventID
			}
			continue
		}
		select {
		case <-ctx.Done():
			return
		case <-poll.C:
		case <-keepalive.C:
			if _, err := fmt.Fprint(c.Writer, ": keepalive\n\n"); err != nil {
				return
			}
			flusher.Flush()
		}
	}
}

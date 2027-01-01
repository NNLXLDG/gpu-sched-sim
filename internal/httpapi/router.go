package httpapi

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/gin-gonic/gin"

	"github.com/NNXLDG/gpu-sched-sim/internal/domain"
	mysqlstore "github.com/NNXLDG/gpu-sched-sim/internal/store/mysql"
)

type API struct {
	store              *mysqlstore.Store
	logger             *slog.Logger
	wake               func()
	heartbeatInterval  time.Duration
	healthStaleAfter   time.Duration
	healthStalledAfter time.Duration
	unclaimedTimeout   time.Duration
	ssePollInterval    time.Duration
}

type Options struct {
	Wake               func()
	HeartbeatInterval  time.Duration
	HealthStaleAfter   time.Duration
	HealthStalledAfter time.Duration
	UnclaimedTimeout   time.Duration
	SSEPollInterval    time.Duration
}

func (o Options) normalized() Options {
	if o.HeartbeatInterval <= 0 {
		o.HeartbeatInterval = 2 * time.Second
	}
	if o.HealthStaleAfter <= 0 {
		o.HealthStaleAfter = 12 * time.Second
	}
	if o.HealthStalledAfter <= 0 {
		o.HealthStalledAfter = 15 * time.Minute
	}
	if o.UnclaimedTimeout <= 0 {
		o.UnclaimedTimeout = 60 * time.Second
	}
	if o.SSEPollInterval <= 0 {
		o.SSEPollInterval = 250 * time.Millisecond
	}
	return o
}

func NewRouter(store *mysqlstore.Store, logger *slog.Logger, maxBodyBytes int64) *gin.Engine {
	return NewRouterWithOptions(store, logger, maxBodyBytes, Options{})
}

func NewRouterWithWake(
	store *mysqlstore.Store,
	logger *slog.Logger,
	maxBodyBytes int64,
	wake func(),
) *gin.Engine {
	return NewRouterWithOptions(store, logger, maxBodyBytes, Options{Wake: wake})
}

func NewRouterWithOptions(
	store *mysqlstore.Store,
	logger *slog.Logger,
	maxBodyBytes int64,
	options Options,
) *gin.Engine {
	if logger == nil {
		logger = slog.Default()
	}
	options = options.normalized()
	api := &API{
		store: store, logger: logger, wake: options.Wake,
		heartbeatInterval:  options.HeartbeatInterval,
		healthStaleAfter:   options.HealthStaleAfter,
		healthStalledAfter: options.HealthStalledAfter,
		unclaimedTimeout:   options.UnclaimedTimeout,
		ssePollInterval:    options.SSEPollInterval,
	}
	router := gin.New()
	router.Use(gin.Recovery())
	if maxBodyBytes > 0 {
		router.Use(func(c *gin.Context) {
			c.Request.Body = http.MaxBytesReader(c.Writer, c.Request.Body, maxBodyBytes)
			c.Next()
		})
	}
	router.GET("/api/health", api.health)
	router.POST("/api/tasks", api.createTask)
	router.GET("/api/tasks/:id", api.getTask)
	router.PUT("/api/tasks/:id/draft", api.saveDraft)
	router.POST("/api/tasks/:id/submit", api.submitTask)
	router.POST("/api/tasks/:id/cancel", api.cancelTask)
	router.POST("/api/tasks/:id/report", api.reportSignal)
	router.GET("/api/state", api.state)
	router.GET("/api/events", api.events)
	router.GET("/api/metrics", api.metrics)
	return router
}

func (a *API) health(c *gin.Context) {
	if err := a.store.Ping(c.Request.Context()); err != nil {
		a.writeError(c, err)
		return
	}
	c.JSON(http.StatusOK, gin.H{"status": "ok"})
}

type createTaskRequest struct {
	Name         string  `json:"name"`
	ParentTaskID *uint64 `json:"parent_task_id"`
}

func (a *API) createTask(c *gin.Context) {
	var request createTaskRequest
	if err := c.ShouldBindJSON(&request); err != nil {
		a.writeError(c, domain.ErrInvalid)
		return
	}
	detail, err := a.store.CreateDraft(c.Request.Context(), mysqlstore.CreateDraftInput{
		Name:         request.Name,
		ParentTaskID: request.ParentTaskID,
	})
	if err != nil {
		a.writeError(c, err)
		return
	}
	c.JSON(http.StatusCreated, detail)
}

func (a *API) getTask(c *gin.Context) {
	taskID, ok := a.taskID(c)
	if !ok {
		return
	}
	detail, err := a.store.GetTaskDetailWithEvents(c.Request.Context(), taskID, 100)
	if err != nil {
		a.writeError(c, err)
		return
	}
	c.JSON(http.StatusOK, publicTaskDetail(detail))
}

type draftFileRequest struct {
	Path          string `json:"path"`
	ContentBase64 string `json:"content_base64"`
}

type saveDraftRequest struct {
	Entrypoint *string             `json:"entrypoint"`
	Config     *json.RawMessage    `json:"config"`
	Files      *[]draftFileRequest `json:"files"`
}

func (a *API) saveDraft(c *gin.Context) {
	taskID, ok := a.taskID(c)
	if !ok {
		return
	}
	var request saveDraftRequest
	if err := c.ShouldBindJSON(&request); err != nil {
		a.writeError(c, domain.ErrInvalid)
		return
	}
	input := mysqlstore.SaveDraftInput{Entrypoint: request.Entrypoint}
	if request.Config != nil {
		input.Config = *request.Config
	}
	if request.Files != nil {
		files := make([]mysqlstore.DraftFileInput, 0, len(*request.Files))
		for _, file := range *request.Files {
			content, err := base64.StdEncoding.DecodeString(file.ContentBase64)
			if err != nil {
				a.writeError(c, domain.ErrInvalid)
				return
			}
			files = append(files, mysqlstore.DraftFileInput{Path: file.Path, Content: content})
		}
		input.Files = &files
	}
	detail, err := a.store.SaveDraft(c.Request.Context(), taskID, input)
	if err != nil {
		a.writeError(c, err)
		return
	}
	c.JSON(http.StatusOK, detail)
}

func (a *API) submitTask(c *gin.Context) {
	taskID, ok := a.taskID(c)
	if !ok {
		return
	}
	key := c.GetHeader("Idempotency-Key")
	if key == "" {
		a.writeError(c, domain.ErrInvalid)
		return
	}
	detail, err := a.store.Submit(c.Request.Context(), taskID, key)
	if err != nil {
		a.writeError(c, err)
		return
	}
	c.JSON(http.StatusOK, detail)
}

func (a *API) cancelTask(c *gin.Context) {
	taskID, ok := a.taskID(c)
	if !ok {
		return
	}
	detail, err := a.store.CancelTask(c.Request.Context(), taskID)
	if err != nil {
		a.writeError(c, err)
		return
	}
	if a.wake != nil {
		a.wake()
	}
	c.JSON(http.StatusOK, detail)
}

func (a *API) taskID(c *gin.Context) (uint64, bool) {
	taskID, err := strconv.ParseUint(c.Param("id"), 10, 64)
	if err != nil || taskID == 0 {
		a.writeError(c, domain.ErrInvalid)
		return 0, false
	}
	return taskID, true
}

func (a *API) writeError(c *gin.Context, err error) {
	status := http.StatusInternalServerError
	message := "internal server error"
	switch {
	case errors.Is(err, domain.ErrNotFound):
		status, message = http.StatusNotFound, err.Error()
	case errors.Is(err, domain.ErrConflict):
		status, message = http.StatusConflict, err.Error()
	case errors.Is(err, domain.ErrInvalid):
		status, message = http.StatusBadRequest, err.Error()
	default:
		a.logger.Error("http request failed", "error", err)
	}
	if errors.Is(err, domain.ErrInvalid) && strings.TrimSpace(err.Error()) == domain.ErrInvalid.Error() {
		message = "invalid request"
	}
	c.JSON(status, gin.H{"error": message})
}

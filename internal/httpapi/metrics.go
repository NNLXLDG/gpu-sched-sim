package httpapi

import (
	"net/http"

	"github.com/gin-gonic/gin"
)

func (a *API) metrics(c *gin.Context) {
	metrics, err := a.store.Metrics(c.Request.Context())
	if err != nil {
		a.writeError(c, err)
		return
	}
	c.JSON(http.StatusOK, metrics)
}

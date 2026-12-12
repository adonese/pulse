package httpapi

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
)

func headers(c *gin.Context) {
	c.Header("X-Content-Type-Options", "nosniff")
	c.Header("X-Frame-Options", "DENY")
	c.Header("Referrer-Policy", "no-referrer")
	c.Header("Content-Security-Policy", "default-src 'self'; script-src 'self'; style-src 'self'; connect-src 'self'; img-src 'self' data:; object-src 'none'; base-uri 'none'; frame-ancestors 'none'")
	c.Header("Cache-Control", "no-store")
}

func (s *Server) recoverPanic(c *gin.Context) {
	defer func() {
		if p := recover(); p != nil {
			c.Abort()
			s.log.Error("HTTP handler panic", "path", c.FullPath(), "panic", fmt.Sprint(p))
			if !c.Writer.Written() {
				writeError(c.Writer, 500, "internal_error", "internal server error")
			}
		}
	}()
	c.Next()
}

// Decode each segment once. Gin's query unescaping would convert literal + to a space.
func decodeParams(c *gin.Context) {
	for i, param := range c.Params {
		value, err := url.PathUnescape(param.Value)
		if err != nil {
			c.Abort()
			problem(c.Writer, 400, "invalid path parameter")
			return
		}
		c.Params[i].Value = value
	}
}

func validateIDs(c *gin.Context) {
	user := c.Param("user")
	if len(user) > 256 || strings.ContainsRune(user, 0) || strings.ContainsRune(c.Param("id"), 0) {
		c.Abort()
		problem(c.Writer, 400, "invalid user or rule ID")
	}
}

func (s *Server) auth(c *gin.Context) {
	a := c.GetHeader("Authorization")
	provided := sha256.Sum256([]byte(strings.TrimPrefix(a, "Bearer ")))
	if s.cfg.Token == "" || !strings.HasPrefix(a, "Bearer ") || subtle.ConstantTimeCompare(provided[:], s.tokenHash[:]) != 1 {
		c.Abort()
		c.Header("WWW-Authenticate", `Bearer realm="pulse"`)
		writeError(c.Writer, 401, "unauthorized", "a valid bearer token is required")
	}
}

func (s *Server) limit(capacity, waiting int, timeout time.Duration) gin.HandlerFunc {
	admitted := make(chan struct{}, capacity+waiting)
	slots := make(chan struct{}, capacity)
	return func(c *gin.Context) {
		s.httpRequests.Add(1)
		select {
		case admitted <- struct{}{}:
			defer func() { <-admitted }()
		default:
			s.httpRejected.Add(1)
			c.Abort()
			c.Header("Retry-After", "1")
			writeError(c.Writer, 503, "busy", "request concurrency limit reached; retry with the same IDs")
			return
		}
		ctx, cancel := context.WithTimeout(c.Request.Context(), timeout)
		defer cancel()
		control := http.NewResponseController(c.Writer)
		deadline, _ := ctx.Deadline()
		_ = control.SetReadDeadline(deadline)
		_ = control.SetWriteDeadline(deadline.Add(time.Second))
		defer func() {
			_ = control.SetReadDeadline(time.Time{})
			_ = control.SetWriteDeadline(time.Time{})
		}()
		select {
		case slots <- struct{}{}:
			defer func() { <-slots }()
		case <-ctx.Done():
			c.Abort()
			s.httpRejected.Add(1)
			problem(c.Writer, 503, "timed out waiting for capacity")
			return
		}
		c.Request = c.Request.WithContext(ctx)
		c.Next()
	}
}

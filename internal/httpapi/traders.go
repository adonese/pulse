package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"time"

	"github.com/adonese/pulse/internal/domain"
	"github.com/adonese/pulse/internal/engine"
	"github.com/adonese/pulse/internal/rules"
	"github.com/gin-gonic/gin"
)

type BacktestFunc func(context.Context, rules.Rule, int) ([]rules.Alert, error)
type WarmupFunc func(context.Context, rules.Rule) (engine.Warmup, error)

func problem(w http.ResponseWriter, status int, reason string) {
	writeJSON(w, status, map[string]string{"error": reason})
}

func (s *Server) traderError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, engine.ErrNotFound):
		problem(w, 404, "rule not found")
	case errors.Is(err, engine.ErrValidation), errors.Is(err, engine.ErrCapacity):
		problem(w, 400, err.Error())
	case errors.Is(err, context.DeadlineExceeded), errors.Is(err, engine.ErrOutcomeUnknown), errors.Is(err, context.Canceled):
		problem(w, 503, "request timed out")
	default:
		s.log.Error("rule operation failed", "error", err)
		problem(w, 500, "rule operation failed")
	}
}

func readBody(w http.ResponseWriter, r *http.Request, dest any) bool {
	d := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20))
	d.DisallowUnknownFields()
	d.UseNumber()
	if err := d.Decode(dest); err != nil {
		problem(w, 400, "invalid JSON: "+err.Error())
		return false
	}
	if d.Decode(new(any)) != io.EOF {
		problem(w, 400, "expected one JSON object")
		return false
	}
	return true
}

func (s *Server) create(c *gin.Context) {
	w, r := c.Writer, c.Request
	var def rules.Definition
	if !readBody(w, r, &def) {
		return
	}
	rule := rules.Rule{Definition: def}
	if err := rule.Compile(); err != nil {
		problem(w, 400, err.Error())
		return
	}
	var warm engine.Warmup
	if !rule.Daily && len(rule.Indicators) > 0 && s.cfg.Warmup != nil {
		var err error
		warm, err = s.cfg.Warmup(r.Context(), rule)
		if err != nil {
			problem(w, 503, err.Error())
			return
		}
	}
	id, err := s.engine.CreateRule(r.Context(), c.Param("user"), def, warm)
	if err != nil {
		s.traderError(w, err)
		return
	}
	writeJSON(w, 201, map[string]string{"rule_id": id})
}

func (s *Server) list(c *gin.Context) {
	w, r := c.Writer, c.Request
	result, err := s.engine.UserRules(r.Context(), c.Param("user"))
	if err != nil {
		s.traderError(w, err)
		return
	}
	writeJSON(w, 200, map[string]any{"rules": result})
}

func (s *Server) remove(c *gin.Context) {
	w, r := c.Writer, c.Request
	err := s.engine.DeleteUserRule(r.Context(), c.Param("user"), c.Param("id"))
	if err != nil {
		s.traderError(w, err)
		return
	}
	w.WriteHeader(204)
}

func (s *Server) userAlerts(c *gin.Context) {
	w, r := c.Writer, c.Request
	var since time.Time
	var err error
	if raw := r.URL.Query().Get("since"); raw != "" {
		since, err = time.Parse(time.RFC3339Nano, raw)
		if err != nil {
			problem(w, 400, "since must be an RFC 3339 timestamp")
			return
		}
	}
	result, err := s.engine.UserAlerts(r.Context(), c.Param("user"), since)
	if err != nil {
		s.traderError(w, err)
		return
	}
	writeJSON(w, 200, map[string]any{"alerts": result})
}

func (s *Server) backtest(c *gin.Context) {
	w, r := c.Writer, c.Request
	days := 30
	if raw := r.URL.Query().Get("days"); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < 1 || n > 4998 {
			problem(w, 400, "days must be in 1..4998")
			return
		}
		days = n
	}
	rule, err := s.engine.UserRule(r.Context(), c.Param("user"), c.Param("id"))
	if err != nil {
		s.traderError(w, err)
		return
	}
	if rule.Condition.News != nil {
		problem(w, 400, "news rules have no historical candles")
		return
	}
	for _, symbol := range rule.Symbols {
		if rules.IsEval(symbol) {
			problem(w, 400, "EVAL symbols have no daily history")
			return
		}
	}
	for _, ind := range rule.Indicators {
		if ind.Interval != "1day" {
			problem(w, 400, "backtesting requires daily indicators")
			return
		}
	}
	if s.cfg.Backtest == nil {
		problem(w, 503, "configure PULSE_TD_API_KEY for daily data")
		return
	}
	alerts, err := s.cfg.Backtest(r.Context(), rule, days)
	if err != nil {
		problem(w, 503, err.Error())
		return
	}
	writeJSON(w, 200, map[string]any{"alerts": alerts})
}

func (s *Server) eval(c *gin.Context) {
	w, r := c.Writer, c.Request
	var body struct {
		Ticks []struct {
			Symbol    string         `json:"symbol"`
			Price     domain.Decimal `json:"price"`
			Timestamp time.Time      `json:"timestamp"`
		} `json:"ticks"`
	}
	if !readBody(w, r, &body) {
		return
	}
	if len(body.Ticks) == 0 {
		problem(w, 400, "ticks must be nonempty")
		return
	}
	batch := make([]domain.Tick, len(body.Ticks))
	for i, t := range body.Ticks {
		if !rules.IsEval(t.Symbol) {
			problem(w, 400, fmt.Sprintf("ticks[%d]: expected EVAL: symbol", i))
			return
		}
		batch[i] = domain.Tick{Instrument: t.Symbol, Time: t.Timestamp, Price: t.Price}
	}
	result, err := s.engine.SubmitEval(r.Context(), batch)
	if err != nil {
		s.traderError(w, err)
		return
	}
	writeJSON(w, 200, map[string]int{"accepted": result.Accepted})
}

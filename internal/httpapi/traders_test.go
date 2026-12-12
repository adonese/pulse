package httpapi

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/adonese/pulse/internal/rules"
)

func TestPublicEvalTicksAreAtomicScopedAndRearm(t *testing.T) {
	_, s := setup(t)
	request := func(method, path, body string, want int) []byte {
		t.Helper()
		status, data := call(t, s, method, path, "", []byte(body))
		if status != want {
			t.Fatalf("%s %s: got %d, want %d: %s", method, path, status, want, data)
		}
		return data
	}
	body := `{"symbols":["EVAL:A","EVAL:B"],"name":"entry","condition":{"all":[
    {"left":{"price":{}},"op":"gte","right":{"value":100}},
    {"any":[{"left":{"price":{}},"op":"lt","right":{"value":200}},{"left":{"price":{}},"op":"gt","right":{"value":500}}]}]}}`
	data := request("POST", "/users/alice/rules", body, 201)
	var rule rules.Rule
	if err := json.Unmarshal(data, &rule); err != nil || rule.ID == "" {
		t.Fatalf("%s %v", data, err)
	}
	request("DELETE", "/users/bob/rules/"+rule.ID, "", 404)
	request("POST", "/eval/ticks", "{}", 400)
	tick := func(symbol, price, seconds string) string {
		return `{"symbol":"EVAL:` + symbol + `","timestamp":"2026-12-12T18:00:` + seconds + `Z","price":` + price + `}`
	}
	send := func(status int, ticks ...string) []byte {
		t.Helper()
		return request("POST", "/eval/ticks", `{"ticks":[`+strings.Join(ticks, ",")+`]}`, status)
	}
	read := func(user, since string) []rules.Alert {
		t.Helper()
		raw := request("GET", "/users/"+user+"/alerts?since="+since, "", 200)
		var result struct {
			Alerts []rules.Alert `json:"alerts"`
		}
		if err := json.Unmarshal(raw, &result); err != nil || result.Alerts == nil {
			t.Fatalf("%s %v", raw, err)
		}
		return result.Alerts
	}
	send(400, tick("A", "100", "05"), tick("B", "100", "04"), tick("A", "99", "01"))
	if len(read("alice", "")) != 0 {
		t.Fatal("failed batch leaked an alert")
	}
	data = send(200, tick("A", "100", "01"), tick("B", "101", "01"), tick("A", "120", "01"))
	if strings.TrimSpace(string(data)) != `{"accepted":3}` {
		t.Fatal(string(data))
	}
	send(400, tick("A", "99", "03"), tick("B", "102", "00"))
	send(200, tick("A", "105", "02"), tick("A", "99", "03"), tick("A", "100", "04"))
	alerts := read("alice", "")
	if len(alerts) != 3 || alerts[0].Symbol != "EVAL:A" || alerts[1].Symbol != "EVAL:B" || alerts[2].TriggeredAt != "2026-12-12T18:00:04Z" {
		t.Fatal(alerts)
	}
	if alerts[0].ID == alerts[2].ID || alerts[0].RuleID != rule.ID || alerts[0].Values["price"] != float64(100) {
		t.Fatal(alerts)
	}
	if len(read("alice", alerts[0].DetectedAt.Format(time.RFC3339Nano))) != 3 {
		t.Fatal("since must include equal detection times")
	}
	if len(read("bob", "")) != 0 {
		t.Fatal("user saw another user's alert")
	}
	request("DELETE", "/users/alice/rules/"+rule.ID, "", 204)
	send(200, tick("B", "90", "05"), tick("B", "110", "06"))
	if len(read("alice", "")) != 3 {
		t.Fatal("deletion changed history or fired again")
	}
}

func TestReservedEvalInput(t *testing.T) {
	_, s := setup(t)
	for _, v := range []struct{ path, token, body string }{
		{"/eval/ticks", "", `{"ticks":[{"symbol":"BTC/USD","timestamp":"2026-01-01T00:00:00Z","price":4}]}`},
		{"/v1/ticks", testToken, `{"ticks":[{"id":"x","instrument":"EVAL:A","source":"eval","time":"2026-01-01T00:00:00Z","price":4}]}`},
		{"/users/u/rules", "", `{"name":"bad","symbols":["BTC/USD"],"condition":{"any":[]}}`},
		{"/users/u/rules", "", `{"name":"bad","symbols":["BTC/USD"],"condition":{"left":{"price":{},"value":0},"op":"gt","right":{"price":{}}}}`},
	} {
		status, raw := call(t, s, "POST", v.path, v.token, []byte(v.body))
		var resp map[string]string
		if status != 400 || json.Unmarshal(raw, &resp) != nil || resp["error"] == "" {
			t.Fatal(status, string(raw))
		}
	}
}

func TestIndicatorOutputValidation(t *testing.T) {
	_, s := setup(t)
	for _, tc := range []struct {
		name, interval, output string
		want                   int
	}{
		{"macd", "1day", `"bogus"`, 400},
		{"macd", "1day", `"upper_band"`, 400},
		{"bbands", "1day", `"bbands"`, 400},
		{"bbands", "1day", `"macd_signal"`, 400},
		{"sma", "1day", `"other"`, 400},
		{"macd", "1min", `17`, 400},
		{"bbands", "1day", `null`, 400},
		{"macd", "1day", `""`, 400},
		{"bbands", "5min", `[]`, 400},
		{"bbands", "1h", `"lower_band"`, 201},
		{"macd", "1day", `"macd_signal"`, 201},
		{"stoch", "1day", `"slow_k"`, 201},
	} {
		body := `{"name":"output","symbols":["BTC/USD"],"condition":{"left":{"indicator":{"name":"` + tc.name + `","interval":"` + tc.interval + `","output":` + tc.output + `}},"op":"gt","right":{"value":0}}}`
		status, raw := call(t, s, "POST", "/users/output/rules", "", []byte(body))
		if status != tc.want || status == 400 && !strings.Contains(string(raw), "output") {
			t.Errorf("%+v: %d %s", tc, status, raw)
		}
	}
}

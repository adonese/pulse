package domain

import (
	"encoding/json"
	"math"
	"testing"
	"time"
)

func TestDecimalExactness(t *testing.T) {
	for _, tt := range []struct{ in, want string }{
		{"0", "0"},
		{"-0.00", "0"},
		{"1", "1"},
		{"0.00000001", "0.00000001"},
		{"1.23000000", "1.23"},
		{"1e-8", "0.00000001"},
		{"2.5E+1", "25"},
		{"100e-10", "0.00000001"},
		{"1.5e2", "150"},
		{"-12.01", "-12.01"},
		{"92233720368.54775807", "92233720368.54775807"},
		{"-92233720368.54775808", "-92233720368.54775808"},
	} {
		t.Run(tt.in, func(t *testing.T) {
			v, err := ParseDecimal(tt.in)
			if err != nil {
				t.Fatal(err)
			}
			if v.String() != tt.want {
				t.Fatalf("got %q want %q", v.String(), tt.want)
			}
		})
	}
	for _, bad := range []string{"", "NaN", "Inf", "1/2", " 1", "1 ", "+1", ".1", "1.", "1e", "1e+", "1e99999999", "1e129", "1e-129", "0.000000001", "92233720368.54775808", "-92233720368.54775809", "true", "null", "1_000", "0x10", "1.2.3", "1\n", "2e2e2"} {
		t.Run("invalid_"+bad, func(t *testing.T) {
			if _, err := ParseDecimal(bad); err == nil {
				t.Fatalf("accepted %q", bad)
			}
		})
	}
}

func TestDecimalJSONPreservesPrecision(t *testing.T) {
	for _, input := range []string{`"123.12345678"`, `123.12345678`, `1.2312345678e2`} {
		var d Decimal
		if err := json.Unmarshal([]byte(input), &d); err != nil {
			t.Fatal(err)
		}
		b, err := json.Marshal(d)
		if err != nil || string(b) != `"123.12345678"` {
			t.Fatalf("%s %v", b, err)
		}
	}
	var d Decimal
	if err := json.Unmarshal([]byte(`null`), &d); err == nil {
		t.Fatal("null accepted")
	}
}

func TestTickTimeRangeUsesUTC(t *testing.T) {
	for _, s := range []string{"1970-01-01T00:00:00+14:00", "9999-12-31T23:59:59-12:00"} {
		when, err := time.Parse(time.RFC3339, s)
		if err != nil {
			t.Fatal(err)
		}
		tick := Tick{ID: "a", Source: "test", Instrument: "AAPL", Price: Decimal(Scale), Time: when}
		if err := tick.Validate(); err == nil {
			t.Fatalf("accepted timestamp whose UTC date is out of range: %s", s)
		}
	}
}

func FuzzDecimalRoundTrip(f *testing.F) {
	for _, v := range []int64{0, 1, -1, Scale, math.MaxInt64, math.MinInt64} {
		f.Add(v)
	}
	f.Fuzz(func(t *testing.T, v int64) {
		d := Decimal(v)
		parsed, err := ParseDecimal(d.String())
		if err != nil || parsed != d {
			t.Fatalf("%d -> %q -> %d, %v", v, d.String(), parsed, err)
		}
	})
}

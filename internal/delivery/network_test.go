package delivery

import (
	"context"
	"errors"
	"net"
	"net/netip"
	"testing"
	"time"
)

func TestAddressPolicy(t *testing.T) {
	cases := []struct {
		ip    string
		allow bool
		http  bool
		ok    bool
	}{
		{"8.8.8.8", false, false, true},
		{"2606:4700:4700::1111", false, false, true},
		{"127.0.0.1", false, false, false},
		{"127.0.0.1", true, true, true},
		{"::1", true, true, true},
		{"::ffff:127.0.0.1", false, false, false},
		{"::ffff:127.0.0.1", true, true, true},
		{"10.0.0.1", false, false, false},
		{"10.0.0.1", true, false, true},
		{"10.0.0.1", true, true, false},
		{"8.8.8.8", true, true, false},
		{"fc00::1", false, false, false},
		{"fc00::1", true, false, true},
		{"169.254.169.254", true, false, false},
		{"fe80::1", true, false, false},
		{"192.0.2.1", false, false, false},
		{"100.64.0.1", true, false, false},
		{"0.0.0.0", true, false, false},
		{"::", true, false, false},
		{"224.0.0.1", true, false, false},
		{"2001:db8::1", false, false, false},
		{"64:ff9b::7f00:1", false, false, false},
		{"2002:7f00:0001::1", false, false, false},
	}
	for _, tc := range cases {
		t.Run(tc.ip, func(t *testing.T) {
			err := permittedIP(netip.MustParseAddr(tc.ip), tc.allow, tc.http)
			if (err == nil) != tc.ok {
				t.Fatalf("permittedIP(%s, %v, %v) = %v", tc.ip, tc.allow, tc.http, err)
			}
		})
	}
}

func TestDNSRebindingAndMixedAnswersAreBlockedBeforeDial(t *testing.T) {
	for _, ips := range [][]string{{"127.0.0.1"}, {"8.8.8.8", "10.0.0.1"}, {"169.254.169.254"}} {
		dialer := newSafeDialer("hooks.example", "443", false, false, time.Second)
		dialer.lookup = func(context.Context, string) ([]net.IPAddr, error) {
			var results []net.IPAddr
			for _, ip := range ips {
				results = append(results, net.IPAddr{IP: net.ParseIP(ip)})
			}
			return results, nil
		}
		dialed := false
		dialer.dial = func(context.Context, string, string) (net.Conn, error) {
			dialed = true
			return nil, errors.New("unexpected actual dial")
		}
		if _, err := dialer.dialContext(context.Background(), "tcp", "hooks.example:443"); err == nil || dialed {
			t.Fatalf("unsafe DNS answers reached dial: %v, dialed=%v", ips, dialed)
		}
	}
}

func TestDialPinsValidatedAddressAndConfiguredHost(t *testing.T) {
	dialer := newSafeDialer("hooks.example", "443", false, false, time.Second)
	lookups := 0
	dialer.lookup = func(context.Context, string) ([]net.IPAddr, error) {
		lookups++
		return []net.IPAddr{{IP: net.ParseIP("8.8.8.8")}}, nil
	}
	var actual string
	dialer.dial = func(ctx context.Context, network, address string) (net.Conn, error) {
		actual = address
		client, server := net.Pipe()
		_ = server.Close()
		return client, nil
	}
	conn, err := dialer.dialContext(context.Background(), "tcp", "hooks.example:443")
	if err != nil {
		t.Fatal(err)
	}
	_ = conn.Close()
	if actual != "8.8.8.8:443" || lookups != 1 {
		t.Fatalf("dial did not pin validated IP: %q lookups=%d", actual, lookups)
	}
	if _, err := dialer.dialContext(context.Background(), "tcp", "attacker.example:443"); err == nil {
		t.Error("accepted a changed connection hostname")
	}
	if _, err := dialer.dialContext(context.Background(), "tcp", "hooks.example:80"); err == nil {
		t.Error("accepted a changed connection port")
	}
}

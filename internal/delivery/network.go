package delivery

import (
	"context"
	"errors"
	"net"
	"net/netip"
	"strings"
	"time"
)

func canonicalHost(host string) string {
	return strings.TrimSuffix(strings.ToLower(host), ".")
}

func parseLiteral(host string) netip.Addr {
	ip, _ := netip.ParseAddr(host)
	return ip.Unmap()
}

// Reject non-routable and special-use destinations in addition to the standard
// private ranges. Addresses are checked again at each actual connection, after
// resolution; a DNS record changing to a private address cannot bypass this.
var reserved = []netip.Prefix{
	netip.MustParsePrefix("0.0.0.0/8"),
	netip.MustParsePrefix("100.64.0.0/10"),
	netip.MustParsePrefix("169.254.0.0/16"),
	netip.MustParsePrefix("192.0.0.0/24"),
	netip.MustParsePrefix("192.0.2.0/24"),
	netip.MustParsePrefix("192.88.99.0/24"),
	netip.MustParsePrefix("198.18.0.0/15"),
	netip.MustParsePrefix("198.51.100.0/24"),
	netip.MustParsePrefix("203.0.113.0/24"),
	netip.MustParsePrefix("224.0.0.0/4"),
	netip.MustParsePrefix("240.0.0.0/4"),
	netip.MustParsePrefix("2001:db8::/32"),
	netip.MustParsePrefix("100::/64"),     // Discard-only prefix.
	netip.MustParsePrefix("2001:2::/48"),  // Benchmarking.
	netip.MustParsePrefix("2001:10::/28"), // ORCHID identifiers, not routable hosts.
	netip.MustParsePrefix("2001:20::/28"), // ORCHIDv2.
	netip.MustParsePrefix("3fff::/20"),    // Documentation prefix.
	netip.MustParsePrefix("2001::/32"),    // Teredo may encapsulate a private IPv4 target.
	netip.MustParsePrefix("2002::/16"),    // 6to4 has the same embedded-address concern.
	netip.MustParsePrefix("64:ff9b::/96"),
	netip.MustParsePrefix("64:ff9b:1::/48"),
}

func permittedIP(ip netip.Addr, allowPrivate, plainHTTP bool) error {
	ip = ip.Unmap()
	if !ip.IsValid() || ip.Zone() != "" || ip.IsUnspecified() || ip.IsMulticast() || ip.IsLinkLocalUnicast() || ip.IsLinkLocalMulticast() {
		return errors.New("webhook destination is not a permitted unicast address")
	}
	if plainHTTP && (!allowPrivate || !ip.IsLoopback()) {
		return errors.New("unencrypted webhook HTTP is limited to explicit loopback demos")
	}
	if ip.IsLoopback() || ip.IsPrivate() {
		if !allowPrivate {
			return errors.New("private webhook destination is blocked")
		}
		return nil
	}
	for _, block := range reserved {
		if block.Contains(ip) {
			return errors.New("special-use webhook destination is blocked")
		}
	}
	if !ip.IsGlobalUnicast() {
		return errors.New("webhook destination is not globally routable")
	}
	return nil
}

type safeDialer struct {
	host         string
	port         string
	allowPrivate bool
	plainHTTP    bool
	lookup       func(context.Context, string) ([]net.IPAddr, error)
	dial         func(context.Context, string, string) (net.Conn, error)
}

func newSafeDialer(host, port string, allowPrivate, plainHTTP bool, timeout time.Duration) *safeDialer {
	d := &net.Dialer{Timeout: timeout, KeepAlive: 30 * time.Second}
	return &safeDialer{
		host: host, port: port, allowPrivate: allowPrivate, plainHTTP: plainHTTP,
		lookup: net.DefaultResolver.LookupIPAddr, dial: d.DialContext,
	}
}

func (d *safeDialer) dialContext(ctx context.Context, network, address string) (net.Conn, error) {
	host, port, err := net.SplitHostPort(address)
	if err != nil || canonicalHost(host) != d.host || port != d.port {
		return nil, errors.New("webhook connection does not match configured destination")
	}
	var candidates []netip.Addr
	if ip := parseLiteral(host); ip.IsValid() {
		candidates = append(candidates, ip)
	} else {
		answers, err := d.lookup(ctx, host)
		if err != nil {
			return nil, errors.New("webhook DNS lookup failed")
		}
		for _, answer := range answers {
			ip, ok := netip.AddrFromSlice(answer.IP)
			if !ok || answer.Zone != "" {
				return nil, errors.New("webhook DNS returned an invalid address")
			}
			candidates = append(candidates, ip.Unmap())
		}
	}
	if len(candidates) == 0 {
		return nil, errors.New("webhook DNS returned no addresses")
	}
	// Reject mixed public/private DNS sets instead of selecting only a public
	// member. It avoids surprising behavior from split-horizon or rebinding DNS.
	for _, ip := range candidates {
		if err := permittedIP(ip, d.allowPrivate, d.plainHTTP); err != nil {
			return nil, err
		}
	}
	for _, ip := range candidates {
		conn, err := d.dial(ctx, network, net.JoinHostPort(ip.String(), port))
		if err == nil {
			return conn, nil
		}
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
	}
	return nil, errors.New("webhook connection failed")
}

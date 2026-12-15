package main

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"regexp"
	"strings"
	"time"
)

var (
	badTarget     = errors.New("untrusted Mattermost destination")
	namePart      = regexp.MustCompile("^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$")
	privateRanges = prefixes("10.0.0.0/8", "172.16.0.0/12", "192.168.0.0/16", "fc00::/7")
	// Never treat link-local, CGNAT, special-use, encapsulated or metadata
	// addresses as operator-approved private destinations.
	special = prefixes("0.0.0.0/8", "100.64.0.0/10", "192.0.0.0/24", "192.0.2.0/24", "192.88.99.0/24", "198.18.0.0/15", "198.51.100.0/24", "203.0.113.0/24", "240.0.0.0/4", "168.63.129.16/32", "fd00:ec2::254/128", "2001::/23", "2001:db8::/32", "2002::/16", "3fff::/20")
	global6 = netip.MustParsePrefix("2000::/3")
)

func prefixes(values ...string) []netip.Prefix {
	out := make([]netip.Prefix, 0, len(values))
	for _, v := range values {
		out = append(out, netip.MustParsePrefix(v))
	}
	return out
}

type policy struct {
	hosts   map[string]bool
	private []netip.Prefix
}

func newPolicy(hosts, cidrs string) (policy, error) {
	p := policy{hosts: map[string]bool{}}
	for _, h := range strings.Split(hosts, ",") {
		h = strings.ToLower(strings.TrimSpace(h))
		if _, err := netip.ParseAddr(h); err == nil || len(h) > 253 {
			return p, badTarget
		}
		for _, part := range strings.Split(h, ".") {
			if !namePart.MatchString(part) {
				return p, badTarget
			}
		}
		p.hosts[h] = true
	}
	if cidrs != "" {
		for _, s := range strings.Split(cidrs, ",") {
			v, err := netip.ParsePrefix(strings.TrimSpace(s))
			if err != nil || v != v.Masked() {
				return p, badTarget
			}
			ok := false
			for _, r := range privateRanges {
				if r.Contains(v.Addr()) && v.Bits() >= r.Bits() {
					ok = true
				}
			}
			if !ok {
				return p, badTarget
			}
			p.private = append(p.private, v)
		}
	}
	return p, nil
}
func (p policy) origin(raw string) (string, error) {
	u, err := url.Parse(raw)
	if err != nil || u.Scheme != "https" || u.User != nil || u.Opaque != "" || u.RawQuery != "" || u.ForceQuery || strings.Contains(raw, "#") || u.RawPath != "" ||
		!p.hosts[strings.ToLower(u.Hostname())] || strings.HasSuffix(u.Host, ":") {
		return "", badTarget
	}
	switch u.Path {
	case "", "/", "/api/v4", "/api/v4/":
	default:
		return "", badTarget
	}
	return "https://" + strings.ToLower(u.Host), nil
}
func (p policy) permits(a netip.Addr) bool {
	a = a.Unmap()
	if !a.IsGlobalUnicast() || a.Zone() != "" {
		return false
	}
	for _, n := range special {
		if n.Contains(a) {
			return false
		}
	}
	if a.IsPrivate() {
		for _, n := range p.private {
			if n.Contains(a) {
				return true
			}
		}
		return false
	}
	return a.Is4() || global6.Contains(a)
}

// Validate the entire DNS response on each new TCP connection. Dial the
// validated literal, not the name a second time. TLS still checks the hostname.
func (p policy) dial(ctx context.Context, network, addr string) (net.Conn, error) {
	host, port, err := net.SplitHostPort(addr)
	if err != nil || !p.hosts[strings.ToLower(host)] {
		return nil, badTarget
	}
	ips, err := net.DefaultResolver.LookupNetIP(ctx, "ip", host)
	if err != nil || len(ips) == 0 {
		return nil, badTarget
	}
	for _, ip := range ips {
		if !p.permits(ip) {
			return nil, badTarget
		}
	}
	var dialer net.Dialer
	for _, ip := range ips {
		conn, e := dialer.DialContext(ctx, network, net.JoinHostPort(ip.String(), port))
		if e == nil {
			return conn, nil
		}
	}
	return nil, badTarget
}
func noRedirect(_ *http.Request, _ []*http.Request) error { return http.ErrUseLastResponse }

// Syncer issues serial requests. Limit even successful pagination, not only
// 429 retries. Do not use the process HTTP proxy for either network boundary.
type pacedTransport struct{ base *http.Transport }

func (t pacedTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	timer := time.NewTimer(100 * time.Millisecond)
	defer timer.Stop()
	select {
	case <-r.Context().Done():
		return nil, r.Context().Err()
	case <-timer.C:
	}
	return t.base.RoundTrip(r)
}
func (t pacedTransport) CloseIdleConnections() { t.base.CloseIdleConnections() }
func (p policy) apiClient() *http.Client {
	tr := &http.Transport{DialContext: p.dial, MaxConnsPerHost: 1, IdleConnTimeout: 30 * time.Second,
		TLSClientConfig: &tls.Config{MinVersion: tls.VersionTLS12}}
	return &http.Client{Timeout: 30 * time.Second, Transport: pacedTransport{tr}, CheckRedirect: noRedirect}
}

const privateRoute = "/control-plane/internal/v1/credentials"

func validRedeemURL(raw string) bool {
	u, err := url.Parse(raw)
	return err == nil && u.Hostname() != "" && u.User == nil && u.Path == privateRoute && u.RawPath == "" && u.RawQuery == "" && !u.ForceQuery && !strings.Contains(raw, "#") &&
		(u.Scheme == "https" || (u.Scheme == "http" && u.Host == "core:8000"))
}

type grant struct {
	Host       string `json:"host"`
	Connection string `json:"connection_id"`
	Cookie     string `json:"cookie_header"`
}

func (s *server) redeem(ctx context.Context, req startRequest) (string, error) {
	// This URL is operator-configured, never taken from the job request.
	r, err := http.NewRequestWithContext(ctx, http.MethodPost, s.cfg.redeemURL+"/"+req.Ref+"/redeem", nil)
	if err != nil {
		return "", badTarget
	}
	r.Header.Set("Authorization", "Bearer "+s.cfg.token)
	resp, err := s.control.Do(r)
	if err != nil {
		return "", badTarget
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return "", badTarget
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, 65537))
	defer clear(body)
	if err != nil || len(body) > 65536 {
		return "", badTarget
	}
	var g grant
	if json.Unmarshal(body, &g) != nil {
		return "", badTarget
	}
	if g.Connection == "" {
		g.Connection = "default"
	}
	origin, err := s.cfg.policy.origin(g.Host)
	if err != nil || origin != req.Host || g.Connection != req.Connection || strings.TrimSpace(g.Cookie) == "" || strings.ContainsAny(g.Cookie, "\r\n") {
		return "", fmt.Errorf("invalid credential binding")
	}
	return g.Cookie, nil
}

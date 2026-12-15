package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"mm-history-dump-go/internal/job"
)

const marker = "synthetic-session-marker"
const token = "synthetic-service"
const ref = "cred_0123456789abcdef0123456789abcdef0123456789abcdef"
const payload = `{"host":"https://chat.example","connection_id":"default","mode":"incremental","credential_ref":"` + ref + `"}`

func fixture(t *testing.T) *server {
	t.Helper()
	p, err := newPolicy("chat.example,other.example", "")
	if err != nil {
		t.Fatal(err)
	}
	s, err := newServer(t.Context(), settings{path: filepath.Join(t.TempDir(), "messages.db"), connection: "default", token: token,
		redeemURL: "http://core:8000" + privateRoute, policy: p, timeout: 3 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func request(t *testing.T, s *server, method, path, body string, code int) status {
	t.Helper()
	r := httptest.NewRequest(method, path, strings.NewReader(body))
	r.Header.Set("Authorization", "Bearer "+token)
	r.Header.Set("X-Protocol-Version", protocol)
	w := httptest.NewRecorder()
	s.ServeHTTP(w, r)
	if w.Code != code {
		t.Fatalf("%s got %d, want %d: %s", path, w.Code, code, w.Body)
	}
	for _, secret := range []string{marker, ref, token} {
		if strings.Contains(w.Body.String(), secret) {
			t.Fatal("credential leaked to response")
		}
	}
	var st status
	if err := json.Unmarshal(w.Body.Bytes(), &st); err != nil {
		t.Fatal(err)
	}
	return st
}

func TestBoundary(t *testing.T) {
	s := fixture(t)
	for _, tc := range []struct {
		auth, version string
		code          int
	}{
		{"", protocol, 401}, {"Bearer wrong", protocol, 401}, {"Bearer " + token, "", 400},
	} {
		r := httptest.NewRequest("POST", "/v1/jobs", strings.NewReader(payload))
		r.Header.Set("Authorization", tc.auth)
		r.Header.Set("X-Protocol-Version", tc.version)
		w := httptest.NewRecorder()
		s.ServeHTTP(w, r)
		if w.Code != tc.code {
			t.Fatal(w.Code)
		}
	}
	for _, b := range []string{payload + " {}", strings.Replace(payload, "chat.example", "other.invalid", 1), strings.Replace(payload, "default", "other", 1), payload[:len(payload)-1] + `,"sqlite_path":"ignored"}`} {
		request(t, s, "POST", "/v1/jobs", b, 400)
	}
	h := httptest.NewServer(s)
	defer h.Close()
	if !probe(h.Listener.Addr().String()) {
		t.Fatal("readiness")
	}
}

func TestPolicy(t *testing.T) {
	p, err := newPolicy("chat.example", "10.2.3.0/24,fd12:3456::/64")
	if err != nil {
		t.Fatal(err)
	}
	for _, raw := range []string{"https://chat.example", "https://CHAT.example:8065/api/v4/"} {
		if _, err := p.origin(raw); err != nil {
			t.Fatal(raw)
		}
	}
	for _, raw := range []string{"http://chat.example", "https://chat.example.invalid", "https://x@chat.example", "https://chat.example/path", "https://chat.example?param=x", "https://chat.example#ref"} {
		if _, err := p.origin(raw); err == nil {
			t.Fatal(raw)
		}
	}
	for _, ip := range []string{"127.0.0.1", "::1", "0.0.0.0", "169.254.169.254", "::ffff:127.0.0.1", "100.64.0.1", "224.0.0.1", "192.168.0.1", "fd00:ec2::254", "10.2.4.3", "fe80::1", "2001:db8::2"} {
		if p.permits(netip.MustParseAddr(ip)) {
			t.Fatal(ip)
		}
	}
	for _, ip := range []string{"10.2.3.4", "fd12:3456::2", "8.8.8.8"} {
		if !p.permits(netip.MustParseAddr(ip)) {
			t.Fatal(ip)
		}
	}
	noPrivate, err := newPolicy("chat.example", "")
	if err != nil || noPrivate.permits(netip.MustParseAddr("10.2.3.4")) {
		t.Fatal("private IP not opt-in")
	}
	if _, err := newPolicy("chat.example", "0.0.0.0/0"); err == nil {
		t.Fatal("wide network")
	}
	if validRedeemURL("http://unknown"+privateRoute) || !validRedeemURL("http://core:8000"+privateRoute) {
		t.Fatal("handoff URL")
	}
}

func TestCancelConflictAndRecovery(t *testing.T) {
	s := fixture(t)
	s.run = func(ctx context.Context, _ startRequest, _ *job.Tracker) result {
		<-ctx.Done()
		return result{state: "failed", code: "fetch_failed"}
	}
	a := request(t, s, "POST", "/v1/jobs", payload, 202)
	if a.ID == "" {
		t.Fatal("missing ID")
	}
	request(t, s, "POST", "/v1/jobs", payload, 409)
	path := "/v1/jobs/" + a.ID
	if request(t, s, "GET", path, "", 200).State != "running" {
		t.Fatal("not running")
	}
	crash, err := os.ReadFile(s.cfg.path + ".worker.json")
	if err != nil {
		t.Fatal(err)
	}
	request(t, s, "POST", path+"/cancel", "{}", 202)
	s.wg.Wait()
	if st := request(t, s, "GET", path, "", 200); st.State != "cancelled" || st.Complete {
		t.Fatal(st)
	}
	request(t, s, "POST", path+"/cancel", "{}", 409)
	if err := os.WriteFile(s.cfg.path+".worker.json", crash, 0600); err != nil {
		t.Fatal(err)
	}
	restart, err := newServer(t.Context(), s.cfg)
	if err != nil {
		t.Fatal(err)
	}
	if st := request(t, restart, "GET", path, "", 200); st.State != "failed" || st.Code != "interrupted" || st.Complete {
		t.Fatal(st)
	}
}

type fakeHTTP func(*http.Request) (*http.Response, error)

func (f fakeHTTP) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }
func response(code int, body string) *http.Response {
	return &http.Response{StatusCode: code, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(body))}
}
func TestHandoff(t *testing.T) {
	s := fixture(t)
	for _, tc := range []struct {
		host, connection string
		ok               bool
	}{{"https://chat.example", "", true}, {"https://other.example", "default", false}, {"https://chat.example", "wrong", false}} {
		calls := 0
		s.control.Transport = fakeHTTP(func(r *http.Request) (*http.Response, error) {
			calls++
			if r.Method != "POST" || r.URL.Path != privateRoute+"/"+ref+"/redeem" || r.Header.Get("Authorization") != "Bearer "+token {
				t.Error("unexpected control request")
			}
			if calls > 1 {
				return response(404, "{}"), nil
			}
			raw, _ := json.Marshal(grant{Host: tc.host, Connection: tc.connection, Cookie: "MMAUTHTOKEN=" + marker})
			return response(200, string(raw)), nil
		})
		r := startRequest{Connection: "default", Host: "https://chat.example", Ref: ref}
		_, err := s.redeem(t.Context(), r)
		if (err == nil) != tc.ok {
			t.Fatal(tc, err)
		}
		if _, err := s.redeem(t.Context(), r); err == nil {
			t.Fatal("already-consumed response accepted")
		}
	}
}

func TestPublishOnlyCompleteSQLite(t *testing.T) {
	s := fixture(t)
	if runtime.GOOS == "linux" {
		unlock, err := lockReplica(s.cfg.path)
		if err != nil {
			t.Fatal(err)
		}
		defer unlock()
		if unlockAgain, err := lockReplica(s.cfg.path); err == nil {
			unlockAgain()
			t.Fatal("concurrent writer")
		}
	}
	partial := false
	cl := &http.Client{Transport: fakeHTTP(func(r *http.Request) (*http.Response, error) {
		if r.Header.Get("Cookie") != "MMAUTHTOKEN="+marker {
			t.Error("session not scoped to API")
		}
		switch r.URL.Path {
		case "/api/v4/users/me":
			return response(200, `{"id":"u1"}`), nil
		case "/api/v4/users/me/teams":
			return response(200, `[{"id":"t1"}]`), nil
		case "/api/v4/users/me/channels":
			return response(200, `[{"id":"c1","name":"general","team_id":"t1"}]`), nil
		case "/api/v4/users":
			return response(200, `[{"id":"u1","username":"reader"}]`), nil
		case "/api/v4/users/u1/teams/t1/threads":
			return response(200, `{"threads":[]}`), nil
		case "/api/v4/channels/c1/members":
			if partial {
				return response(404, "{}"), nil
			}
			return response(200, "[]"), nil
		case "/api/v4/channels/c1/posts":
			if r.URL.Query().Get("before") != "" {
				return response(200, `{"posts":{},"order":[]}`), nil
			}
			return response(200, `{"posts":{"p1":{"id":"p1","user_id":"u1","channel_id":"c1","create_at":100,"update_at":100,"message":"test marker"}},"order":["p1"]}`), nil
		}
		t.Error("unexpected path", r.URL.Path)
		return response(404, "{}"), nil
	})}
	s.run = func(ctx context.Context, req startRequest, t *job.Tracker) result {
		return s.syncReplica(ctx, req, t, "MMAUTHTOKEN="+marker, cl)
	}
	for i, want := range []string{"succeeded", "succeeded", "partial_success", "succeeded"} {
		partial = i == 2
		before, _ := os.Stat(s.cfg.path)
		a := request(t, s, "POST", "/v1/jobs", payload, 202)
		s.wg.Wait()
		st := request(t, s, "GET", "/v1/jobs/"+a.ID, "", 200)
		if st.State != want || st.Complete == partial || st.Channels != 1 {
			t.Fatal(i, st)
		}
		if partial {
			after, err := os.Stat(s.cfg.path)
			if err != nil || !os.SameFile(before, after) {
				t.Fatal("partial fetch replaced replica")
			}
		}
		db, err := sql.Open("sqlite", s.cfg.path+"?mode=ro")
		if err != nil {
			t.Fatal(err)
		}
		var count int
		err = db.QueryRow("SELECT count(*) FROM messages WHERE id='p1' AND message='test marker'").Scan(&count)
		db.Close()
		if err != nil || count != 1 {
			t.Fatal(count, err)
		}
		for _, path := range []string{s.cfg.path, s.cfg.path + ".worker.json"} {
			raw, err := os.ReadFile(path)
			if err != nil || strings.Contains(string(raw), marker) || strings.Contains(string(raw), ref) {
				t.Fatal("storage contains credentials or is missing")
			}
		}
	}
	if _, err := candidate(t.Context(), s.cfg.path, "https://other.example", "default"); err == nil {
		t.Fatal("source switched")
	}
}

func TestLegacyDatabaseNeverSeeded(t *testing.T) {
	s := fixture(t)
	if err := os.WriteFile(s.cfg.path, []byte("unproven legacy data"), 0600); err != nil {
		t.Fatal(err)
	}
	// Re-entering after source.json creation must not make the legacy DB trusted.
	for range 2 {
		next, err := candidate(t.Context(), s.cfg.path, "https://chat.example", "default")
		if err != nil {
			t.Fatal(err)
		}
		if _, err := os.Stat(next); !os.IsNotExist(err) {
			t.Fatal("seeded from untrusted database")
		}
		if b, err := os.ReadFile(s.cfg.path); err != nil || string(b) != "unproven legacy data" {
			t.Fatal("modified active DB")
		}
	}
	if err := os.WriteFile(s.cfg.path+"-wal", []byte("legacy sidecar"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := candidate(t.Context(), s.cfg.path, "https://chat.example", "default"); err == nil {
		t.Fatal("active sidecar accepted")
	}
}

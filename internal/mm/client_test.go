package mm

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"
)

func fastOptions() ClientOptions {
	return ClientOptions{
		Timeout:     2 * time.Second,
		MaxAttempts: 4,
		BaseDelay:   time.Millisecond,
		MaxDelay:    5 * time.Millisecond,
	}
}

func TestGetRetries5xxThenSucceeds(t *testing.T) {
	var calls int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if atomic.AddInt32(&calls, 1) < 3 {
			http.Error(w, "boom", http.StatusBadGateway)
			return
		}
		w.Write([]byte(`{"ok":true}`))
	}))
	defer srv.Close()

	c := NewClientWithOptions(srv.URL, "", fastOptions())
	body, status, err := c.Get(context.Background(), "x", nil)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if status != 200 || string(body) != `{"ok":true}` {
		t.Fatalf("status=%d body=%s", status, body)
	}
	if got := atomic.LoadInt32(&calls); got != 3 {
		t.Fatalf("calls = %d, want 3", got)
	}
}

func TestParseRetryAfterClampsOverflow(t *testing.T) {
	// 999999999999 seconds would overflow time.Duration and wrap into a small
	// positive delay; the parser must clamp instead.
	d, ok := parseRetryAfter("999999999999")
	if !ok {
		t.Fatal("header present but not honoured")
	}
	if d != 24*time.Hour {
		t.Fatalf("clamped delay = %v, want 24h", d)
	}
	if d, ok := parseRetryAfter("0"); !ok || d != 0 {
		t.Fatalf("zero header = (%v, %v), want (0, true)", d, ok)
	}
}

func TestGetHonoursRetryAfter(t *testing.T) {
	var calls int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if atomic.AddInt32(&calls, 1) == 1 {
			w.Header().Set("Retry-After", "1")
			http.Error(w, "slow down", http.StatusTooManyRequests)
			return
		}
		w.Write([]byte(`{}`))
	}))
	defer srv.Close()

	c := NewClientWithOptions(srv.URL, "", ClientOptions{
		Timeout: 2 * time.Second, MaxAttempts: 2,
		BaseDelay: time.Millisecond, MaxDelay: 5 * time.Second,
	})
	start := time.Now()
	if _, _, err := c.Get(context.Background(), "x", nil); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	elapsed := time.Since(start)
	if got := atomic.LoadInt32(&calls); got != 2 {
		t.Fatalf("calls = %d, want 2", got)
	}
	// The server asked for a full second; exponential backoff starts at 1ms, so
	// the elapsed time proves Retry-After was honoured.
	if elapsed < 900*time.Millisecond {
		t.Fatalf("retried after %v, want >= 1s from Retry-After", elapsed)
	}
}

func TestGetDoesNotRetryAuthOrNotFound(t *testing.T) {
	for _, code := range []int{http.StatusUnauthorized, http.StatusForbidden, http.StatusNotFound} {
		var calls int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			atomic.AddInt32(&calls, 1)
			http.Error(w, "nope", code)
		}))
		c := NewClientWithOptions(srv.URL, "", fastOptions())
		_, _, err := c.Get(context.Background(), "x", nil)
		srv.Close()
		if err == nil {
			t.Fatalf("code %d: expected error", code)
		}
		if got := atomic.LoadInt32(&calls); got != 1 {
			t.Fatalf("code %d: calls = %d, want 1", code, got)
		}
		switch code {
		case http.StatusUnauthorized, http.StatusForbidden:
			if !IsAuth(err) {
				t.Fatalf("%d must be an auth error, got %v", code, err)
			}
		case http.StatusNotFound:
			if !IsNotFound(err) {
				t.Fatalf("404 must be not_found, got %v", err)
			}
		}
	}
}

func TestGetDoesNotRetryOtherClientErrors(t *testing.T) {
	for _, code := range []int{http.StatusBadRequest, http.StatusUnprocessableEntity} {
		var calls int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			atomic.AddInt32(&calls, 1)
			http.Error(w, "bad", code)
		}))
		c := NewClientWithOptions(srv.URL, "", fastOptions())
		_, _, err := c.Get(context.Background(), "x", nil)
		srv.Close()
		if KindOf(err) != KindBadRequest {
			t.Fatalf("code %d: want bad_request, got %v", code, err)
		}
		if got := atomic.LoadInt32(&calls); got != 1 {
			t.Fatalf("code %d: calls = %d, want 1 (must not retry)", code, got)
		}
	}
}

func TestGetCancelledDuringBackoff(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "boom", http.StatusInternalServerError)
	}))
	defer srv.Close()

	ctx, cancel := context.WithCancel(context.Background())
	c := NewClientWithOptions(srv.URL, "", ClientOptions{
		Timeout: 2 * time.Second, MaxAttempts: 5,
		BaseDelay: 50 * time.Millisecond, MaxDelay: 100 * time.Millisecond,
	})
	done := make(chan error, 1)
	go func() {
		_, _, err := c.Get(ctx, "x", nil)
		done <- err
	}()
	time.Sleep(20 * time.Millisecond)
	cancel()
	select {
	case err := <-done:
		if !IsCancelled(err) {
			t.Fatalf("want cancelled, got %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Get did not return after cancel")
	}
}

func TestGetRespectsRequestTimeout(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(300 * time.Millisecond)
		w.Write([]byte(`{}`))
	}))
	defer srv.Close()

	c := NewClientWithOptions(srv.URL, "", ClientOptions{
		Timeout: 30 * time.Millisecond, MaxAttempts: 1,
	})
	start := time.Now()
	_, _, err := c.Get(context.Background(), "x", nil)
	if err == nil {
		t.Fatal("expected timeout error")
	}
	if KindOf(err) != KindTimeout {
		t.Fatalf("want timeout kind, got %v", err)
	}
	if IsCancelled(err) {
		t.Fatalf("per-attempt deadline must not be reported as cancellation: %v", err)
	}
	if time.Since(start) > 2*time.Second {
		t.Fatalf("timeout not enforced quickly: %v", time.Since(start))
	}
}

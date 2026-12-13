package mm

import (
	"context"
	"errors"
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
	if calls != 3 {
		t.Fatalf("calls = %d, want 3", calls)
	}
}

func TestGetHonoursRetryAfter(t *testing.T) {
	var calls int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if atomic.AddInt32(&calls, 1) == 1 {
			w.Header().Set("Retry-After", "0")
			http.Error(w, "slow down", http.StatusTooManyRequests)
			return
		}
		w.Write([]byte(`{}`))
	}))
	defer srv.Close()

	c := NewClientWithOptions(srv.URL, "", fastOptions())
	if _, _, err := c.Get(context.Background(), "x", nil); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if calls != 2 {
		t.Fatalf("calls = %d, want 2", calls)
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
		if calls != 1 {
			t.Fatalf("code %d: calls = %d, want 1", code, calls)
		}
		if code == http.StatusUnauthorized && !IsAuth(err) {
			t.Fatalf("401 must be an auth error, got %v", err)
		}
		if code == http.StatusNotFound && !IsNotFound(err) {
			t.Fatalf("404 must be not_found, got %v", err)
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
	if KindOf(err) != KindTimeout && !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("want timeout kind, got %v", err)
	}
	if time.Since(start) > 2*time.Second {
		t.Fatalf("timeout not enforced quickly: %v", time.Since(start))
	}
}

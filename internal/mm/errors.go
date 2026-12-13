package mm

import (
	"context"
	"errors"
	"fmt"
)

// Kind classifies a Mattermost API failure so callers can decide whether a
// problem is fatal, retryable or local to one channel.
type Kind string

// Error kinds. The string values are stable: they end up in job status files.
const (
	KindAuth       Kind = "auth_failed"
	KindForbidden  Kind = "forbidden"
	KindNotFound   Kind = "not_found"
	KindRateLimit  Kind = "rate_limited"
	KindServer     Kind = "server_error"
	KindBadRequest Kind = "bad_request"
	KindTimeout    Kind = "timeout"
	KindTransport  Kind = "transport"
	KindDecode     Kind = "decode"
	KindCancelled  Kind = "cancelled"
	KindConfig     Kind = "config"
)

// Error is a typed API failure. Err keeps the underlying cause for errors.Is.
type Error struct {
	Kind       Kind
	Op         string
	StatusCode int
	Err        error
}

func (e *Error) Error() string {
	if e.StatusCode > 0 {
		return fmt.Sprintf("%s: %s: HTTP %d", e.Kind, e.Op, e.StatusCode)
	}
	if e.Err != nil {
		return fmt.Sprintf("%s: %s: %v", e.Kind, e.Op, e.Err)
	}
	return fmt.Sprintf("%s: %s", e.Kind, e.Op)
}

func (e *Error) Unwrap() error { return e.Err }

// Code returns the stable string form used in status files.
func (e *Error) Code() string { return string(e.Kind) }

// KindOf returns the kind of err, or "" when err is not an API error.
func KindOf(err error) Kind {
	var e *Error
	if errors.As(err, &e) {
		return e.Kind
	}
	return ""
}

// CodeOf returns a stable error code for status reporting.
func CodeOf(err error) string {
	if err == nil {
		return ""
	}
	if k := KindOf(err); k != "" {
		return string(k)
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return string(KindCancelled)
	}
	return "internal"
}

// IsNotFound reports a 404, which callers treat as "the object is gone".
func IsNotFound(err error) bool { return KindOf(err) == KindNotFound }

// IsAuth reports credential-level failures that must abort a whole run.
func IsAuth(err error) bool {
	switch KindOf(err) {
	case KindAuth, KindForbidden:
		return true
	}
	return false
}

// IsCancelled reports context cancellation, including wrapped API errors. A
// typed *Error is judged by its kind, so a per-attempt timeout stays
// KindTimeout instead of masquerading as a job cancellation.
func IsCancelled(err error) bool {
	if k := KindOf(err); k != "" {
		return k == KindCancelled
	}
	return errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)
}

// classifyStatus maps an HTTP status to an error kind.
func classifyStatus(code int) Kind {
	switch {
	case code == 401:
		return KindAuth
	case code == 403:
		return KindForbidden
	case code == 404:
		return KindNotFound
	case code == 429:
		return KindRateLimit
	case code >= 500:
		return KindServer
	case code >= 400:
		return KindBadRequest
	}
	return ""
}

// DecodeErr wraps a JSON decoding failure as a typed KindDecode error.
func DecodeErr(op string, err error) error {
	return &Error{Kind: KindDecode, Op: op, Err: err}
}

// decodeErr is kept for package-local call sites.
func decodeErr(op string, err error) error { return DecodeErr(op, err) }

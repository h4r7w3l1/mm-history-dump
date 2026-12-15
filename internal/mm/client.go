package mm

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

// ClientOptions tunes the HTTP client. Zero values fall back to the defaults
// used by the CLI (30s request timeout, 5 attempts, 500ms..15s backoff).
type ClientOptions struct {
	Timeout     time.Duration
	MaxAttempts int
	BaseDelay   time.Duration
	MaxDelay    time.Duration
}

func (o ClientOptions) withDefaults() ClientOptions {
	if o.Timeout <= 0 {
		o.Timeout = 30 * time.Second
	}
	if o.MaxAttempts <= 0 {
		o.MaxAttempts = 5
	}
	if o.BaseDelay <= 0 {
		o.BaseDelay = 500 * time.Millisecond
	}
	if o.MaxDelay <= 0 {
		o.MaxDelay = 15 * time.Second
	}
	return o
}

// Client is a Mattermost API client. Auth mirrors _setup_session:
// the api_token cookie string is sent back as a Cookie header plus
// Authorization/X-CSRF-Token derived from MMAUTHTOKEN/MMCSRF.
type Client struct {
	base    string
	cookies string
	http    *http.Client
	opts    ClientOptions
}

// NewClient builds a client for apiURL (any trailing-slash form accepted)
// with the raw api_token cookie string.
func NewClient(apiURL, apiToken string) *Client {
	return NewClientWithOptions(apiURL, apiToken, ClientOptions{})
}

// NewClientWithOptions is NewClient with explicit retry/timeout settings.
func NewClientWithOptions(apiURL, apiToken string, opts ClientOptions) *Client {
	opts = opts.withDefaults()
	base := apiURL
	if base != "" && !strings.HasSuffix(base, "/") {
		base += "/"
	}
	return &Client{
		base:    base,
		cookies: buildCookieHeader(apiToken),
		http:    &http.Client{Timeout: opts.Timeout},
		opts:    opts,
	}
}

// NewClientWithHTTP keeps the retry policy but lets a service enforce its own
// egress policy. Callers must supply a non-nil, fully configured client.
func NewClientWithHTTP(apiURL, apiToken string, h *http.Client) *Client {
	if h == nil {
		panic("mm: nil HTTP client")
	}
	c := NewClient(apiURL, apiToken)
	c.http = h
	return c
}

func buildCookieHeader(token string) string {
	var parts []string
	for _, c := range strings.Split(token, ";") {
		c = strings.TrimSpace(c)
		if c == "" || !strings.Contains(c, "=") {
			continue
		}
		parts = append(parts, c)
	}
	return strings.Join(parts, "; ")
}

func cookieValue(header, name string) string {
	for _, c := range strings.Split(header, ";") {
		c = strings.TrimSpace(c)
		k, v, ok := strings.Cut(c, "=")
		if ok && k == name {
			return v
		}
	}
	return ""
}

// Get performs a GET request, returning the body and HTTP status.
//
// 429 and 5xx responses are retried with exponential backoff, honouring
// Retry-After; 401, 403, 404 and other 4xx responses are returned immediately
// as typed errors (auth_failed, forbidden, not_found, bad_request).
// Cancelling ctx aborts the request, the backoff sleep and any retry.
func (c *Client) Get(ctx context.Context, path string, params map[string]string) ([]byte, int, error) {
	u, err := url.Parse(c.base + path)
	if err != nil {
		return nil, 0, &Error{Kind: KindConfig, Op: path, Err: err}
	}
	q := u.Query()
	for k, v := range params {
		q.Set(k, v)
	}
	u.RawQuery = q.Encode()

	if err := ctx.Err(); err != nil {
		return nil, 0, &Error{Kind: KindCancelled, Op: path, Err: err}
	}

	var lastErr error
	for attempt := 1; attempt <= c.opts.MaxAttempts; attempt++ {
		body, status, retryAfter, retryAfterSet, err := c.do(ctx, path, u.String())
		if err != nil {
			lastErr = err
			if IsCancelled(err) {
				return nil, status, err
			}
			if attempt == c.opts.MaxAttempts || !isRetryableKind(KindOf(err)) {
				return nil, status, err
			}
			if err := sleepCtx(ctx, c.backoff(attempt)); err != nil {
				return nil, status, &Error{Kind: KindCancelled, Op: path, Err: err}
			}
			continue
		}
		if status >= 200 && status < 300 {
			return body, status, nil
		}
		kind := classifyStatus(status)
		lastErr = &Error{Kind: kind, Op: path, StatusCode: status}
		if !isRetryableKind(kind) || attempt == c.opts.MaxAttempts {
			return body, status, lastErr
		}
		wait := retryAfter
		if !retryAfterSet || wait < 0 {
			wait = c.backoff(attempt)
		}
		if wait > c.opts.MaxDelay {
			wait = c.opts.MaxDelay
		}
		if err := sleepCtx(ctx, wait); err != nil {
			return body, status, &Error{Kind: KindCancelled, Op: path, Err: err}
		}
	}
	return nil, 0, lastErr
}

// do performs one HTTP round trip and classifies transport failures. Each
// attempt gets its own request deadline so a hung connection cannot pin the
// whole run; the caller's context is kept separate so its cancellation is not
// confused with the per-attempt deadline.
func (c *Client) do(ctx context.Context, path, rawURL string) ([]byte, int, time.Duration, bool, error) {
	reqCtx, cancel := context.WithTimeout(ctx, c.opts.Timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, rawURL, nil)
	if err != nil {
		return nil, 0, 0, false, &Error{Kind: KindConfig, Op: path, Err: err}
	}
	req.Header.Set("Accept", "*/*")
	req.Header.Set("Accept-Language", "ru")
	req.Header.Set("User-Agent", "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/139.0.0.0 Safari/537.36")
	req.Header.Set("X-Requested-With", "XMLHttpRequest")
	req.Header.Set("Sec-CH-UA", `"Not;A=Brand";v="99", "Google Chrome";v="139", "Chromium";v="139"`)
	req.Header.Set("Sec-CH-UA-Mobile", "?0")
	req.Header.Set("Sec-CH-UA-Platform", `"Windows"`)
	req.Header.Set("Sec-Fetch-Dest", "empty")
	req.Header.Set("Sec-Fetch-Mode", "cors")
	req.Header.Set("Sec-Fetch-Site", "same-origin")
	req.Header.Set("Priority", "u=1, i")
	if c.cookies != "" {
		req.Header.Set("Cookie", c.cookies)
		if tok := cookieValue(c.cookies, "MMAUTHTOKEN"); tok != "" {
			req.Header.Set("Authorization", "Bearer "+tok)
		}
		if csrf := cookieValue(c.cookies, "MMCSRF"); csrf != "" {
			req.Header.Set("X-CSRF-Token", csrf)
		}
	}
	resp, err := c.http.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return nil, 0, 0, false, &Error{Kind: KindCancelled, Op: path, Err: ctx.Err()}
		}
		if reqCtx.Err() != nil || isTimeout(err) {
			return nil, 0, 0, false, &Error{Kind: KindTimeout, Op: path, Err: err}
		}
		return nil, 0, 0, false, &Error{Kind: KindTransport, Op: path, Err: err}
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 256<<20))
	if err != nil {
		if ctx.Err() != nil {
			return nil, resp.StatusCode, 0, false, &Error{Kind: KindCancelled, Op: path, Err: ctx.Err()}
		}
		if reqCtx.Err() != nil || isTimeout(err) {
			return nil, resp.StatusCode, 0, false, &Error{Kind: KindTimeout, Op: path, Err: err}
		}
		return nil, resp.StatusCode, 0, false, &Error{Kind: KindTransport, Op: path, Err: err}
	}
	retryAfter, retryAfterSet := parseRetryAfter(resp.Header.Get("Retry-After"))
	return body, resp.StatusCode, retryAfter, retryAfterSet, nil
}

type timeoutError interface{ Timeout() bool }

func isTimeout(err error) bool {
	var t timeoutError
	return errors.As(err, &t) && t.Timeout()
}

func isRetryableKind(k Kind) bool {
	return k == KindRateLimit || k == KindServer || k == KindTransport || k == KindTimeout
}

// backoff returns the delay before the given attempt (1-based).
func (c *Client) backoff(attempt int) time.Duration {
	d := c.opts.BaseDelay << (attempt - 1)
	if d <= 0 || d > c.opts.MaxDelay {
		d = c.opts.MaxDelay
	}
	return d
}

// parseRetryAfter accepts both the seconds form and the HTTP-date form. The
// boolean reports whether the header was present and valid, so an explicit
// "Retry-After: 0" means "retry immediately" rather than "use backoff".
func parseRetryAfter(v string) (time.Duration, bool) {
	v = strings.TrimSpace(v)
	if v == "" {
		return 0, false
	}
	if secs, err := strconv.Atoi(v); err == nil {
		if secs < 0 {
			return 0, false
		}
		// Bound before the conversion: an absurd server value would overflow
		// time.Duration and wrap into a tiny positive delay.
		const maxRetryAfterSecs = 24 * 60 * 60
		if secs > maxRetryAfterSecs {
			secs = maxRetryAfterSecs
		}
		return time.Duration(secs) * time.Second, true
	}
	if t, err := http.ParseTime(v); err == nil {
		if d := time.Until(t); d > 0 {
			return d, true
		}
	}
	return 0, false
}

// sleepCtx sleeps for d unless ctx is cancelled first.
func sleepCtx(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

// ErrorPrefix formats a short status for logs.
func ErrorPrefix(err error) string {
	if k := KindOf(err); k != "" {
		return fmt.Sprintf("[%s] %v", k, err)
	}
	return err.Error()
}

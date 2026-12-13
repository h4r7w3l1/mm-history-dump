package mm

import (
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)

// Client is a Mattermost API client. Auth mirrors _setup_session:
// the api_token cookie string is sent back as a Cookie header plus
// Authorization/X-CSRF-Token derived from MMAUTHTOKEN/MMCSRF.
type Client struct {
	base    string
	cookies string
	http    *http.Client
}

// NewClient builds a client for apiURL (any trailing-slash form accepted)
// with the raw api_token cookie string.
func NewClient(apiURL, apiToken string) *Client {
	base := apiURL
	if base != "" && !strings.HasSuffix(base, "/") {
		base += "/"
	}
	return &Client{
		base:    base,
		cookies: buildCookieHeader(apiToken),
		http:    &http.Client{Timeout: 30 * time.Second},
	}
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
// Statuses >= 400 are errors, except callers may treat 404 specially.
func (c *Client) Get(path string, params map[string]string) ([]byte, int, error) {
	u, err := url.Parse(c.base + path)
	if err != nil {
		return nil, 0, err
	}
	q := u.Query()
	for k, v := range params {
		q.Set(k, v)
	}
	u.RawQuery = q.Encode()
	req, err := http.NewRequest(http.MethodGet, u.String(), nil)
	if err != nil {
		return nil, 0, err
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
		return nil, 0, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 256<<20))
	if err != nil {
		return nil, resp.StatusCode, err
	}
	if resp.StatusCode >= 400 {
		return body, resp.StatusCode, fmt.Errorf("GET %s: HTTP %d", path, resp.StatusCode)
	}
	return body, resp.StatusCode, nil
}

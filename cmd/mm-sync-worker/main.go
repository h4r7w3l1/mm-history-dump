// Command mm-sync-worker exposes only the private ctx-stack v1 job protocol.
package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"
)

var version = "dev"

type settings struct {
	token, connection, path, redeemURL string
	policy                             policy
	timeout                            time.Duration
}

func env(k, def string) string {
	if v := strings.TrimSpace(os.Getenv(k)); v != "" {
		return v
	}
	return def
}
func load() (settings, error) {
	c := settings{token: env("MM_SYNC_SERVICE_TOKEN", ""), connection: env("MATTERMOST_SYNC_CONNECTION_ID", "default"),
		path: env("SQLITE_PATH", "/data/messages.db"), redeemURL: strings.TrimSuffix(env("CREDENTIAL_REDEEM_URL", ""), "/")}
	c.timeout, _ = time.ParseDuration(env("MATTERMOST_SYNC_TIMEOUT", "2h"))
	if c.token == "" || strings.ContainsAny(c.token, "\r\n") || !validRedeemURL(c.redeemURL) || !identity.MatchString(c.connection) ||
		!filepath.IsAbs(c.path) || filepath.Clean(c.path) != c.path || strings.ContainsAny(c.path, "?#") || c.path == "/" || c.timeout <= 0 {
		return c, errors.New("invalid worker settings")
	}
	var err error
	c.policy, err = newPolicy(env("MATTERMOST_SYNC_HOST_ALLOWLIST", ""), env("MATTERMOST_SYNC_PRIVATE_CIDRS", ""))
	return c, err
}
func probe(addr string) bool {
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		return false
	}
	if host == "" || host == "0.0.0.0" || host == "::" {
		host = "127.0.0.1"
	}
	h := &http.Client{Timeout: 3 * time.Second, Transport: &http.Transport{}, CheckRedirect: noRedirect}
	resp, err := h.Get("http://" + net.JoinHostPort(host, port) + "/healthz")
	if err != nil {
		return false
	}
	defer resp.Body.Close()
	return resp.StatusCode == http.StatusOK
}

func main() {
	addr := env("LISTEN_ADDR", "0.0.0.0:8081")
	if len(os.Args) > 1 {
		switch os.Args[1] {
		case "--version":
			fmt.Println(version)
			return
		case "--healthcheck":
			if probe(addr) {
				return
			}
			os.Exit(1)
		default:
			os.Exit(2)
		}
	}
	// Never relay the CLI's verbose per-channel logging to the service.
	log.SetOutput(io.Discard)
	if err := serve(addr); err != nil {
		fmt.Fprintln(os.Stderr, "mm-sync-worker: startup or shutdown failed; check configuration and storage")
		os.Exit(1)
	}
}
func serve(addr string) error {
	cfg, err := load()
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	release, err := lockReplica(cfg.path)
	if err != nil {
		return err
	}
	defer release()
	s, err := newServer(ctx, cfg)
	if err != nil {
		return err
	}
	httpd := &http.Server{Addr: addr, Handler: s, ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 10 * time.Second,
		WriteTimeout: 15 * time.Second, IdleTimeout: 30 * time.Second, MaxHeaderBytes: 16384, ErrorLog: log.Default()}
	done := make(chan error, 1)
	go func() { done <- httpd.ListenAndServe() }()
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
	}
	shutdown, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := httpd.Shutdown(shutdown); err != nil {
		return err
	}
	drained := make(chan struct{})
	go func() { s.wg.Wait(); close(drained) }()
	select {
	case <-drained:
		return nil
	case <-shutdown.Done():
		return shutdown.Err()
	}
}

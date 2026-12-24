package hfclient

import (
	"context"
	"errors"
	"net/http"
	"net/url"
	"strings"

	"github.com/guilt/xet-server/internal/auth"
)

// ParseMirrors parses a comma-separated list of mirror base URLs, trimming
// whitespace and trailing slashes, and keeping only valid http/https URLs
// with a non-empty host.
func ParseMirrors(raw string) []string {
	var out []string
	for _, part := range strings.Split(raw, ",") {
		s := strings.TrimRight(strings.TrimSpace(part), "/")
		if s == "" {
			continue
		}
		u, err := url.Parse(s)
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
			continue
		}
		out = append(out, s)
	}
	return out
}

// isRetryableMirrorErr reports whether err from the primary Hub (or a prior
// mirror) should trigger fallback to the next configured mirror.
// Auth/not-found errors (401/403/404) and caller cancellation never fail over.
func isRetryableMirrorErr(err error) bool {
	if err == nil || errors.Is(err, context.Canceled) {
		return false
	}
	var statusErr *StatusError
	if errors.As(err, &statusErr) {
		return statusErr.Status == http.StatusTooManyRequests || statusErr.Status >= 500
	}
	return true
}

func (c *Client) withMirrorFallback(ctx context.Context, cred auth.CredentialHelper, fn func(baseURL string, cred auth.CredentialHelper) error) error {
	err := fn(c.HubBaseURL, cred)
	if !isRetryableMirrorErr(err) || len(c.Mirrors) == 0 {
		return err
	}
	mirrorCred := cred
	if !c.MirrorsAllowAuth {
		// Never leak a user's HF_TOKEN to third-party public mirrors.
		mirrorCred = auth.NoopCredentialHelper{}
	}
	for _, mirror := range c.Mirrors {
		if ctx.Err() != nil {
			return err
		}
		if c.OnMirrorFallback != nil {
			c.OnMirrorFallback(mirror)
		}
		mErr := fn(mirror, mirrorCred)
		if !isRetryableMirrorErr(mErr) {
			return mErr
		}
		err = mErr
	}
	return err
}

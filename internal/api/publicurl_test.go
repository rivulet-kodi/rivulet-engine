// SPDX-FileCopyrightText: 2026 The rivulet-engine Authors
//
// SPDX-License-Identifier: MIT

package api

import (
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"github.com/rivulet-kodi/rivulet-engine/internal/types"
)

// landingLocation runs handleLanding for the given target URL and returns the
// Location header it produced. peer is the immediate TCP peer (r.RemoteAddr);
// an empty value leaves httptest's default (a public address), so forwarded
// headers are ignored unless a trusted peer is given.
func landingLocation(t *testing.T, cfg types.Config, target, peer string, headers map[string]string) string {
	t.Helper()
	s := &server{cfg: cfg}
	req := httptest.NewRequest(http.MethodGet, target, nil)
	if peer != "" {
		req.RemoteAddr = peer
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	rec := httptest.NewRecorder()
	s.handleLanding(rec, req)
	if rec.Code != http.StatusTemporaryRedirect {
		t.Fatalf("handleLanding status = %d; want %d", rec.Code, http.StatusTemporaryRedirect)
	}
	return rec.Header().Get("Location")
}

// landingWant is the expected Location: the web UI with both the shell's
// `streamingServer` and stremio-web's `streamingServerUrl` set to base.
func landingWant(webUI, base string) string {
	escaped := url.QueryEscape(base)
	return webUI + "?streamingServer=" + escaped + "&streamingServerUrl=" + escaped
}

func TestLandingUsesPublicURL(t *testing.T) {
	cfg := types.Config{WebUI: "https://web.stremio.com/", PublicURL: "https://stremio.example.com"}
	got := landingLocation(t, cfg, "http://127.0.0.1:11470/", "", nil)
	if want := landingWant(cfg.WebUI, "https://stremio.example.com"); got != want {
		t.Errorf("Location = %q; want %q", got, want)
	}
}

func TestLandingHonoursForwardedHeaders(t *testing.T) {
	cfg := types.Config{WebUI: "https://web.stremio.com/"}
	got := landingLocation(t, cfg, "http://stremio.example.com/", "127.0.0.1:1234", map[string]string{
		"X-Forwarded-Proto": "https",
		"X-Forwarded-Host":  "stremio.example.com",
	})
	if want := landingWant(cfg.WebUI, "https://stremio.example.com"); got != want {
		t.Errorf("Location = %q; want %q", got, want)
	}
}

// TestLandingIgnoresForwardedHeadersFromPublicPeer guards the trusted-proxy
// rule: a public client must not be able to spoof the base via
// X-Forwarded-Proto/Host.
func TestLandingIgnoresForwardedHeadersFromPublicPeer(t *testing.T) {
	cfg := types.Config{WebUI: "https://web.stremio.com/"}
	got := landingLocation(t, cfg, "http://stremio.example.com/", "203.0.113.1:1234", map[string]string{
		"X-Forwarded-Proto": "https",
		"X-Forwarded-Host":  "evil.example.com",
	})
	if want := landingWant(cfg.WebUI, "http://stremio.example.com"); got != want {
		t.Errorf("Location = %q; want %q (forwarded headers from a public peer must be ignored)", got, want)
	}
}

func TestLandingUsesTLSWhenPresent(t *testing.T) {
	cfg := types.Config{WebUI: "https://web.stremio.com/"}
	got := landingLocation(t, cfg, "https://stremio.example.com/", "", nil)
	if want := landingWant(cfg.WebUI, "https://stremio.example.com"); got != want {
		t.Errorf("Location = %q; want %q", got, want)
	}
}

func TestLandingFallsBackToRequest(t *testing.T) {
	cfg := types.Config{WebUI: "https://web.stremio.com/"}
	got := landingLocation(t, cfg, "http://127.0.0.1:11470/", "", nil)
	if want := landingWant(cfg.WebUI, "http://127.0.0.1:11470"); got != want {
		t.Errorf("Location = %q; want %q", got, want)
	}
}

func TestBaseURLUsesPublicURL(t *testing.T) {
	s := &server{cfg: types.Config{HTTPPort: 11470, PublicURL: "https://stremio.example.com"}}
	if got := s.baseURL(nil); got != "https://stremio.example.com" {
		t.Errorf("baseURL = %q; want %q", got, "https://stremio.example.com")
	}
}

// TestLandingTakesFirstForwardedProto guards against a comma-joined
// X-Forwarded-Proto ("https, http") producing a malformed base: only the first
// element counts.
func TestLandingTakesFirstForwardedProto(t *testing.T) {
	cfg := types.Config{WebUI: "https://web.stremio.com/"}
	got := landingLocation(t, cfg, "http://stremio.example.com/", "127.0.0.1:1234", map[string]string{
		"X-Forwarded-Proto": "https, http",
	})
	if want := landingWant(cfg.WebUI, "https://stremio.example.com"); got != want {
		t.Errorf("Location = %q; want %q", got, want)
	}
}

// TestLandingIgnoresBogusForwardedProto accepts only http/https; anything else
// falls back to the request scheme.
func TestLandingIgnoresBogusForwardedProto(t *testing.T) {
	cfg := types.Config{WebUI: "https://web.stremio.com/"}
	got := landingLocation(t, cfg, "http://stremio.example.com/", "127.0.0.1:1234", map[string]string{
		"X-Forwarded-Proto": "ftp",
	})
	if want := landingWant(cfg.WebUI, "http://stremio.example.com"); got != want {
		t.Errorf("Location = %q; want %q", got, want)
	}
}

// TestSettingsBaseURLUsesPublicURL is the handler-level check that
// RIVULET_PUBLIC_URL also drives the /settings baseUrl (not only the landing
// redirect).
func TestSettingsBaseURLUsesPublicURL(t *testing.T) {
	h := newHandlerWithCfg(t, func(c *types.Config) {
		c.HTTPPort = 11470
		c.PublicURL = "https://stremio.example.com"
	})
	rec := serve(t, h, http.MethodGet, "/settings", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("/settings = %d; want 200", rec.Code)
	}
	if got := decodeJSON(t, rec.Body.Bytes())["baseUrl"]; got != "https://stremio.example.com" {
		t.Errorf("/settings baseUrl = %v; want the public URL", got)
	}
}

func prefixedReq(target, peer, prefix string) *http.Request {
	req := httptest.NewRequest(http.MethodGet, target, nil)
	req.RemoteAddr = peer
	req.Header.Set("X-Forwarded-Proto", "https")
	req.Header.Set("X-Forwarded-Host", "media.example.com")
	if prefix != "" {
		req.Header.Set("X-Forwarded-Prefix", prefix)
	}
	return req
}

// TestPathPrefixInGeneratedURLs: behind a reverse proxy that mounts the server
// under a path, the landing redirect and /settings baseUrl carry the prefix;
// RIVULET_PUBLIC_URL (which may itself include one) wins verbatim.
func TestPathPrefixInGeneratedURLs(t *testing.T) {
	cfg := types.Config{WebUI: "https://web.stremio.com/", HTTPPort: 11470}
	s := &server{cfg: cfg}

	rec := httptest.NewRecorder()
	s.handleLanding(rec, prefixedReq("/", "127.0.0.1:9", "/stremio"))
	if want := landingWant(cfg.WebUI, "https://media.example.com/stremio"); rec.Header().Get("Location") != want {
		t.Errorf("landing Location = %q; want %q", rec.Header().Get("Location"), want)
	}

	if got := s.baseURL(prefixedReq("/settings", "127.0.0.1:9", "/stremio/")); got != "https://media.example.com/stremio" {
		t.Errorf("baseURL = %q; want prefixed proxy base", got)
	}
	if got := s.baseURL(prefixedReq("/settings", "203.0.113.5:9", "/stremio")); strings.Contains(got, "stremio") || strings.Contains(got, "media.example.com") {
		t.Errorf("baseURL from a public peer honoured forwarded headers: %q", got)
	}

	pub := &server{cfg: types.Config{PublicURL: "https://stremio.example.com/sub", HTTPPort: 11470}}
	if got := pub.baseURL(prefixedReq("/settings", "127.0.0.1:9", "/ignored")); got != "https://stremio.example.com/sub" {
		t.Errorf("baseURL = %q; want PublicURL with its own prefix verbatim", got)
	}
	rec = httptest.NewRecorder()
	(&server{cfg: types.Config{WebUI: cfg.WebUI, PublicURL: "https://stremio.example.com/sub"}}).handleLanding(rec, prefixedReq("/", "127.0.0.1:9", "/ignored"))
	if want := landingWant(cfg.WebUI, "https://stremio.example.com/sub"); rec.Header().Get("Location") != want {
		t.Errorf("landing with PublicURL prefix = %q; want %q", rec.Header().Get("Location"), want)
	}
}

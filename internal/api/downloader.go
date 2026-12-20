// SPDX-FileCopyrightText: 2026 The rivulet-engine Authors
//
// SPDX-License-Identifier: MIT

package api

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"

	"github.com/rivulet-kodi/rivulet-engine/internal/downloads"
	"github.com/rivulet-kodi/rivulet-engine/internal/streamproxy"
	"github.com/rivulet-kodi/rivulet-engine/internal/types"
)

// The /{ipcKey}/downloader/* API of stremio-core 0.71
// (src/models/ctx/update_downloads.rs, src/models/streaming_server.rs
// get_all_downloads/get_download_by_id/pause/resume, downloads_index.rs
// downloader_url). core builds every URL as <server>/<ipcKey>/downloader/<route>
// with GET for getAll/get/pause/resume/remove (answered {"success":true}
// where there is no body), POST {url,package,assets[]} for add, and plays
// finished downloads from .../stream?id=&external=1 and .../asset?id=&key=.

// downloaderMediaAction reports the actions that are plain media loads.
func downloaderMediaAction(a string) bool { return a == "stream" || a == "asset" }

const downloaderMaxBody = 8 << 20 // an inline "meta" asset carries a whole MetaItem

// downloader lazily opens the manager under <cacheRoot>/downloads.
func (s *server) downloader() (*downloads.Manager, error) {
	s.dlOnce.Do(func() {
		root := s.cfg.CacheRoot
		if root == "" {
			root = s.cfg.AppPath
		}
		if root == "" {
			s.dlErr = errors.New("no cache root configured")
			return
		}
		s.dl, s.dlErr = downloads.New(downloads.Config{
			Dir:    filepath.Join(root, "downloads"),
			Client: &http.Client{Transport: &downloadTransport{s: s, ext: s.dlExt}},
		})
	})
	return s.dl, s.dlErr
}

// ipcKeyOK validates the {ipcKey} path segment against RIVULET_IPC_KEY, the
// shared secret the shell provides to core (SetIpcKey), in constant time.
// Callers have already refused the request when no key is configured.
func (s *server) ipcKeyOK(key string) bool {
	return key != "" && subtle.ConstantTimeCompare([]byte(key), []byte(s.cfg.IPCKey)) == 1
}

// handleDownloader serves /{ipcKey}/downloader/*. The downloader is off
// until RIVULET_IPC_KEY is set: it writes arbitrary remote files to disk, so
// it must not be reachable by any local process that can guess a path. With
// no key every route answers 404, as if the API did not exist (core then
// shows downloads as unavailable), and the manager is never opened, so
// downloads left from an earlier keyed run do not resume.
func (s *server) handleDownloader(w http.ResponseWriter, r *http.Request, seg []string) {
	if s.cfg.IPCKey == "" {
		writeJSON(w, http.StatusNotFound, map[string]any{"error": "downloader disabled: RIVULET_IPC_KEY is not set"})
		return
	}
	key, err := url.PathUnescape(seg[0])
	if err != nil || !s.ipcKeyOK(key) {
		writeJSON(w, http.StatusForbidden, map[string]any{"error": "invalid ipc key"})
		return
	}
	if len(seg) != 3 {
		http.NotFound(w, r)
		return
	}
	action := seg[2]
	switch action {
	case "getAll", "get", "add", "pause", "resume", "remove", "stream", "asset":
	default:
		http.NotFound(w, r)
		return
	}
	mutating := action == "add" || action == "pause" || action == "resume" || action == "remove"
	if mutating && !s.settingsWriteAllowed(r) {
		writeJSON(w, http.StatusForbidden, map[string]any{"error": "downloader writes require a browser origin, a loopback peer, or api_password"})
		return
	}
	switch r.Method {
	case http.MethodGet, http.MethodHead:
	case http.MethodPost:
		if action != "add" && downloaderMediaAction(action) {
			w.Header().Set("Allow", "GET, HEAD")
			writeJSON(w, http.StatusMethodNotAllowed, map[string]any{"error": "method not allowed"})
			return
		}
	default:
		w.Header().Set("Allow", "GET, HEAD, POST")
		writeJSON(w, http.StatusMethodNotAllowed, map[string]any{"error": "method not allowed"})
		return
	}
	m, err := s.downloader()
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]any{"error": "downloads unavailable: " + err.Error()})
		return
	}
	q := r.URL.Query()
	id := q.Get("id")
	switch action {
	case "getAll":
		list := m.List()
		for i := range list {
			s.fillSubtitles(r, key, &list[i])
		}
		writeJSON(w, http.StatusOK, list)
	case "get":
		d, err := m.Get(id)
		if err != nil {
			downloaderErr(w, err)
			return
		}
		s.fillSubtitles(r, key, &d)
		writeJSON(w, http.StatusOK, d)
	case "add":
		s.downloaderAdd(w, r, m, key)
	case "pause", "resume", "remove":
		var err error
		switch action {
		case "pause":
			err = m.Pause(id)
		case "resume":
			err = m.Resume(id)
		default:
			err = m.Remove(id)
		}
		if err != nil {
			downloaderErr(w, err)
			return
		}
		writeJSON(w, http.StatusOK, types.SuccessResponse{Success: true})
	case "stream":
		file, name, err := m.Media(id)
		if err != nil {
			downloaderErr(w, err)
			return
		}
		serveDownloadFile(w, r, file, mimeByName(name), name)
	case "asset":
		file, ctype, err := m.Asset(id, q.Get("key"))
		if err != nil {
			downloaderErr(w, err)
			return
		}
		serveDownloadFile(w, r, file, ctype, "")
	}
}

func downloaderErr(w http.ResponseWriter, err error) {
	code := http.StatusInternalServerError
	switch {
	case errors.Is(err, downloads.ErrNotFound):
		code = http.StatusNotFound
	case errors.Is(err, downloads.ErrNotFinished):
		code = http.StatusConflict
	case errors.Is(err, downloads.ErrBadRequest):
		code = http.StatusBadRequest
	}
	writeJSON(w, code, map[string]any{"error": err.Error()})
}

func (s *server) downloaderAdd(w http.ResponseWriter, r *http.Request, m *downloads.Manager, key string) {
	var req types.AddDownloadRequest
	if r.Method == http.MethodPost {
		dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, downloaderMaxBody))
		if err := dec.Decode(&req); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]any{"error": "invalid JSON body: " + err.Error()})
			return
		}
	} else {
		// Pre-0.71 core (streaming_server.rs add_download) sends GET add?url=.
		req.URL = r.URL.Query().Get("url")
	}
	selfHost := ""
	if u, err := url.Parse(strings.TrimSpace(req.URL)); err == nil && s.isSelfURL(r, u) {
		selfHost = u.Host
	}
	d, err := m.Add(req, selfHost)
	if err != nil {
		downloaderErr(w, err)
		return
	}
	s.fillSubtitles(r, key, &d)
	writeJSON(w, http.StatusOK, d)
}

// fillSubtitles lists finished subtitles assets the way core's DownloadInfo
// expects (ExternalSubtitle), pointing at this server's asset route so they
// play offline.
func (s *server) fillSubtitles(r *http.Request, key string, d *types.Download) {
	for _, a := range d.Assets {
		if !strings.HasPrefix(a.Key, "subtitles-") || a.Status != types.DownloadAssetFinished || a.ID == "" || a.Lang == "" {
			continue
		}
		label := a.Label
		if label == "" {
			label = a.Lang
		}
		u := s.externalBase(r) + "/" + url.PathEscape(key) + "/downloader/asset?" +
			url.Values{"id": {d.ID}, "key": {a.Key}}.Encode()
		d.Subtitles = append(d.Subtitles, types.DownloadSubtitle{ID: a.ID, Lang: a.Lang, URL: u, Label: label})
	}
}

// externalBase is the base URL clients reach this server at, including a
// reverse-proxy path prefix.
func (s *server) externalBase(r *http.Request) string {
	if s.cfg.PublicURL != "" {
		return strings.TrimRight(s.cfg.PublicURL, "/")
	}
	return streamproxy.ExternalBase(r)
}

func serveDownloadFile(w http.ResponseWriter, r *http.Request, file, ctype, name string) {
	f, err := os.Open(file)
	if err != nil {
		writeJSON(w, http.StatusNotFound, map[string]any{"error": "file missing"})
		return
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]any{"error": err.Error()})
		return
	}
	hdr := w.Header()
	setActiveContentGuards(hdr)
	if ctype == "" {
		ctype = "application/octet-stream"
	}
	hdr.Set("Content-Type", ctype)
	hdr.Set("Cache-Control", "no-store")
	if name != "" && r.URL.Query().Get("download") != "" {
		hdr.Set("Content-Disposition", contentDisposition(name))
	}
	http.ServeContent(w, r, "", st.ModTime(), f)
}

// isSelfURL reports whether u addresses this server: the very host the add
// request reached it at, or a loopback/own-interface/public-URL host on one
// of its own ports. Such URLs (engine torrent stream URLs, which core points
// at the server it talks to) cannot go through the SSRF-guarded dialer, which
// refuses loopback and private addresses, so they are served in-process.
func (s *server) isSelfURL(r *http.Request, u *url.URL) bool {
	if u.Host == "" || (u.Scheme != "http" && u.Scheme != "https") {
		return false
	}
	if strings.EqualFold(u.Host, r.Host) {
		return true
	}
	port := u.Port()
	if port == "" {
		port = map[string]string{"http": "80", "https": "443"}[u.Scheme]
	}
	if p, err := strconv.Atoi(port); err != nil || (p != s.cfg.HTTPPort && p != s.cfg.HTTPSPort) {
		return false
	}
	host := strings.ToLower(u.Hostname())
	if host == "localhost" || originHostAllowed(host) {
		return true
	}
	if s.cfg.PublicURL != "" {
		if pu, err := url.Parse(s.cfg.PublicURL); err == nil && strings.EqualFold(pu.Host, u.Host) {
			return true
		}
	}
	return false
}

// downloadTransport sends requests flagged with downloads.WithSelf to this
// server's own handler and everything else through the guarded transport.
type downloadTransport struct {
	s   *server
	ext http.RoundTripper
}

func (t *downloadTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	// A redirect off the flagged host (the flag survives redirects through the
	// request context) must go back to the network.
	if host, ok := downloads.SelfHost(req.Context()); ok && strings.EqualFold(host, req.URL.Host) {
		return t.s.roundTripSelf(req)
	}
	return t.ext.RoundTrip(req)
}

// roundTripSelf runs req against s.ServeHTTP with the response body streamed
// through a pipe, so no loopback socket (and no port assumption) is involved.
func (s *server) roundTripSelf(req *http.Request) (*http.Response, error) {
	ctx, cancel := context.WithCancel(req.Context())
	pr, pw := io.Pipe()
	rw := &pipeResponseWriter{hdr: http.Header{}, pw: pw, ready: make(chan struct{})}
	r2 := req.Clone(ctx)
	r2.RemoteAddr = "127.0.0.1:0"
	r2.Host = req.URL.Host
	r2.Body = http.NoBody
	r2.RequestURI = req.URL.RequestURI()
	go func() {
		defer func() { _ = pw.Close() }() // PipeWriter.Close always returns nil
		s.ServeHTTP(rw, r2)
		rw.begin(http.StatusOK)
	}()
	select {
	case <-rw.ready:
	case <-ctx.Done():
		cancel()
		_ = pr.Close()
		return nil, ctx.Err()
	}
	resp := &http.Response{
		Status:        strconv.Itoa(rw.code) + " " + http.StatusText(rw.code),
		StatusCode:    rw.code,
		Proto:         "HTTP/1.1",
		ProtoMajor:    1,
		ProtoMinor:    1,
		Header:        rw.hdr,
		Body:          &selfBody{PipeReader: pr, cancel: cancel},
		ContentLength: -1,
		Request:       req,
	}
	if n, err := strconv.ParseInt(rw.hdr.Get("Content-Length"), 10, 64); err == nil {
		resp.ContentLength = n
	}
	return resp, nil
}

type selfBody struct {
	*io.PipeReader
	cancel context.CancelFunc
}

func (b *selfBody) Close() error {
	b.cancel()
	return b.PipeReader.Close()
}

// pipeResponseWriter hands the handler's headers over once it writes (or
// returns) and pipes the body to the consumer.
type pipeResponseWriter struct {
	hdr   http.Header
	pw    *io.PipeWriter
	once  sync.Once
	ready chan struct{}
	code  int
}

func (w *pipeResponseWriter) Header() http.Header { return w.hdr }

// begin freezes the status and releases the consumer; headers set afterwards
// are not seen, as with a real response.
func (w *pipeResponseWriter) begin(code int) {
	w.once.Do(func() {
		w.code = code
		w.hdr = w.hdr.Clone()
		close(w.ready)
	})
}

func (w *pipeResponseWriter) WriteHeader(code int) { w.begin(code) }

func (w *pipeResponseWriter) Write(p []byte) (int, error) {
	w.begin(http.StatusOK)
	return w.pw.Write(p)
}

func (w *pipeResponseWriter) Flush() {}

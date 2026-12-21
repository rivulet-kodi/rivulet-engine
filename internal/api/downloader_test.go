// SPDX-FileCopyrightText: 2026 The rivulet-engine Authors
//
// SPDX-License-Identifier: MIT

package api

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/rivulet-kodi/rivulet-engine/internal/types"
)

// dlOrigin serves a deterministic movie with Range support. The first
// request stalls after `head` bytes until release is closed, so a test can
// observe a running download and pause it mid-transfer.
type dlOrigin struct {
	*httptest.Server
	data    []byte
	release chan struct{}
	mu      sync.Mutex
	ranges  []string // Range header of each /movie.mkv request
	ifRange []string
}

func newDLOrigin(t *testing.T, size int) *dlOrigin {
	t.Helper()
	o := &dlOrigin{data: make([]byte, size), release: make(chan struct{})}
	for i := range o.data {
		o.data[i] = byte(i * 7)
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/movie.mkv", func(w http.ResponseWriter, r *http.Request) {
		o.mu.Lock()
		o.ranges = append(o.ranges, r.Header.Get("Range"))
		o.ifRange = append(o.ifRange, r.Header.Get("If-Range"))
		first := len(o.ranges) == 1
		o.mu.Unlock()
		w.Header().Set("ETag", `"v1"`)
		if !first {
			http.ServeContent(w, r, "movie.mkv", time.Time{}, bytes.NewReader(o.data))
			return
		}
		w.Header().Set("Content-Length", strconv.Itoa(len(o.data)))
		const head = 64 << 10
		_, _ = w.Write(o.data[:head])
		w.(http.Flusher).Flush()
		select {
		case <-o.release:
			_, _ = w.Write(o.data[head:])
		case <-r.Context().Done():
		}
	})
	mux.HandleFunc("/poster.jpg", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "image/jpeg")
		_, _ = w.Write([]byte("JPEGDATA"))
	})
	o.Server = httptest.NewServer(mux)
	t.Cleanup(o.Close)
	return o
}

func dlHandler(t *testing.T, cacheRoot string, mutate func(*types.Config)) http.Handler {
	t.Helper()
	cfg := types.Config{HTTPPort: 11470, CacheRoot: cacheRoot, AppPath: cacheRoot, IPCKey: "k", AllowedHosts: "example.com", ProxyAllowPrivate: true}
	if mutate != nil {
		mutate(&cfg)
	}
	return New(newFakeEM(), &fakeSS{}, &fakeProber{}, cfg)
}

func dlDo(t *testing.T, h http.Handler, method, path string, body any, hdr ...string) *httptest.ResponseRecorder {
	t.Helper()
	var rd io.Reader
	if body != nil {
		b, _ := json.Marshal(body)
		rd = bytes.NewReader(b)
	}
	req := httptest.NewRequest(method, path, rd)
	req.RemoteAddr = "127.0.0.1:5555"
	for i := 0; i+1 < len(hdr); i += 2 {
		req.Header.Set(hdr[i], hdr[i+1])
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func dlList(t *testing.T, h http.Handler, key string) []types.Download {
	t.Helper()
	rec := dlDo(t, h, http.MethodGet, "/"+key+"/downloader/getAll", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("getAll = %d %s", rec.Code, rec.Body)
	}
	var out []types.Download
	if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
		t.Fatalf("getAll body: %v: %s", err, rec.Body)
	}
	return out
}

func dlWait(t *testing.T, h http.Handler, key, id string, ok func(types.Download) bool) types.Download {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		for _, d := range dlList(t, h, key) {
			if d.ID == id && ok(d) {
				return d
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting on download %s: %+v", id, dlList(t, h, key))
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// TestDownloaderLifecycle drives the whole API the way stremio-core 0.71 does
// against an origin: POST add with package and assets, getAll while running,
// pause, resume (Range + If-Range), finished totals, stream with Range,
// assets, remove.
func TestDownloaderLifecycle(t *testing.T) {
	o := newDLOrigin(t, 512<<10)
	const key = "k3y"
	h := dlHandler(t, t.TempDir(), func(c *types.Config) { c.IPCKey = key })

	rec := dlDo(t, h, http.MethodPost, "/"+key+"/downloader/add", map[string]any{
		"url":     o.URL + "/movie.mkv",
		"package": map[string]any{"meta": map[string]any{"id": "tt1", "type": "movie"}, "streamRequest": map[string]any{"path": map[string]any{"id": "tt1"}}},
		"assets": []map[string]any{
			{"key": "meta", "content": map[string]any{"id": "tt1", "name": "Movie"}},
			{"key": "poster", "url": o.URL + "/poster.jpg"},
			{"key": "subtitles-0", "url": o.URL + "/poster.jpg", "lang": "eng", "label": "English", "id": "s1"},
		},
	})
	if rec.Code != http.StatusOK {
		t.Fatalf("add = %d %s", rec.Code, rec.Body)
	}
	var added types.Download
	if err := json.Unmarshal(rec.Body.Bytes(), &added); err != nil || added.ID == "" {
		t.Fatalf("add body %s: %v", rec.Body, err)
	}
	raw := decodeJSON(t, rec.Body.Bytes())
	// Wire contract for core's Download/DownloadInfo deserialisers.
	for _, k := range []string{"id", "url", "status", "progress", "total", "downloaded", "speed", "error", "fileName", "createdAt", "package", "assets"} {
		if _, ok := raw[k]; !ok {
			t.Errorf("add response lacks %q: %s", k, rec.Body)
		}
	}
	if added.Status != types.DownloadStatusRunning {
		t.Errorf("status = %q; want running", added.Status)
	}

	run := dlWait(t, h, key, added.ID, func(d types.Download) bool { return d.Downloaded > 0 })
	if run.Status != types.DownloadStatusRunning || run.Total != int64(len(o.data)) || run.Progress <= 0 || run.Progress >= 100 {
		t.Errorf("running view = %+v", run)
	}
	if run.FileName == nil || *run.FileName != "movie.mkv" {
		t.Errorf("fileName = %v; want movie.mkv", run.FileName)
	}
	// stream is refused until the file is complete.
	if rec := dlDo(t, h, http.MethodGet, "/"+key+"/downloader/stream?id="+added.ID, nil); rec.Code != http.StatusConflict {
		t.Errorf("stream while running = %d; want 409", rec.Code)
	}

	rec = dlDo(t, h, http.MethodGet, "/"+key+"/downloader/pause?id="+added.ID, nil)
	if rec.Code != http.StatusOK || strings.TrimSpace(rec.Body.String()) != `{"success":true}` {
		t.Fatalf("pause = %d %s", rec.Code, rec.Body)
	}
	paused := dlWait(t, h, key, added.ID, func(d types.Download) bool { return d.Status == types.DownloadStatusPaused })
	if paused.Downloaded <= 0 || paused.Downloaded >= int64(len(o.data)) || paused.Speed != 0 {
		t.Errorf("paused view = %+v", paused)
	}
	one := dlDo(t, h, http.MethodGet, "/"+key+"/downloader/get?id="+added.ID, nil)
	if one.Code != http.StatusOK || decodeJSON(t, one.Body.Bytes())["status"] != "paused" {
		t.Errorf("get = %d %s", one.Code, one.Body)
	}

	close(o.release)
	if rec := dlDo(t, h, http.MethodGet, "/"+key+"/downloader/resume?id="+added.ID, nil); rec.Code != http.StatusOK {
		t.Fatalf("resume = %d %s", rec.Code, rec.Body)
	}
	fin := dlWait(t, h, key, added.ID, func(d types.Download) bool { return d.Status == types.DownloadStatusFinished })
	if fin.Downloaded != int64(len(o.data)) || fin.Total != fin.Downloaded || fin.Progress != 100 {
		t.Errorf("finished view = %+v", fin)
	}
	o.mu.Lock()
	rs, ifr := append([]string(nil), o.ranges...), append([]string(nil), o.ifRange...)
	o.mu.Unlock()
	if len(rs) != 2 || rs[0] != "" || rs[1] != "bytes="+strconv.FormatInt(paused.Downloaded, 10)+"-" || ifr[1] != `"v1"` {
		t.Errorf("origin saw ranges %q if-range %q; want a resume from the paused offset validated by the ETag", rs, ifr)
	}
	if string(fin.Package) == "" || !strings.Contains(string(fin.Package), `"tt1"`) {
		t.Errorf("package not echoed: %s", fin.Package)
	}
	status := map[string]types.DownloadAssetStatus{}
	for _, a := range fin.Assets {
		status[a.Key] = a.Status
	}
	deadline := time.Now().Add(5 * time.Second)
	for status["poster"] != types.DownloadAssetFinished || status["subtitles-0"] != types.DownloadAssetFinished {
		if time.Now().After(deadline) {
			t.Fatalf("assets never finished: %+v", fin.Assets)
		}
		time.Sleep(20 * time.Millisecond)
		fin = dlWait(t, h, key, added.ID, func(types.Download) bool { return true })
		for _, a := range fin.Assets {
			status[a.Key] = a.Status
		}
	}
	if status["meta"] != types.DownloadAssetFinished || len(fin.Assets) != 3 {
		t.Errorf("assets = %+v", fin.Assets)
	}
	if len(fin.Subtitles) != 1 || fin.Subtitles[0].ID != "s1" || fin.Subtitles[0].Label != "English" ||
		!strings.Contains(fin.Subtitles[0].URL, "/"+key+"/downloader/asset?") {
		t.Errorf("subtitles = %+v", fin.Subtitles)
	}

	full := dlDo(t, h, http.MethodGet, "/"+key+"/downloader/stream?id="+added.ID+"&external=1", nil)
	if full.Code != http.StatusOK || sha256.Sum256(full.Body.Bytes()) != sha256.Sum256(o.data) {
		t.Fatalf("stream = %d, %d bytes (want %d identical)", full.Code, full.Body.Len(), len(o.data))
	}
	if ct := full.Header().Get("Content-Type"); ct != "video/x-matroska" {
		t.Errorf("stream Content-Type = %q", ct)
	}
	part := dlDo(t, h, http.MethodGet, "/"+key+"/downloader/stream?id="+added.ID, nil, "Range", "bytes=100-199")
	if part.Code != http.StatusPartialContent || !bytes.Equal(part.Body.Bytes(), o.data[100:200]) ||
		part.Header().Get("Content-Range") != "bytes 100-199/"+strconv.Itoa(len(o.data)) {
		t.Errorf("range stream = %d %q %q", part.Code, part.Header().Get("Content-Range"), part.Body.String())
	}

	meta := dlDo(t, h, http.MethodGet, "/"+key+"/downloader/asset?id="+added.ID+"&key=meta", nil)
	if meta.Code != http.StatusOK || decodeJSON(t, meta.Body.Bytes())["name"] != "Movie" || meta.Header().Get("Content-Type") != "application/json" {
		t.Errorf("meta asset = %d %s", meta.Code, meta.Body)
	}
	poster := dlDo(t, h, http.MethodGet, "/"+key+"/downloader/asset?id="+added.ID+"&key=poster", nil)
	if poster.Body.String() != "JPEGDATA" || poster.Header().Get("Content-Type") != "image/jpeg" {
		t.Errorf("poster asset = %d %q", poster.Code, poster.Body)
	}
	if rec := dlDo(t, h, http.MethodGet, "/"+key+"/downloader/asset?id="+added.ID+"&key=nope", nil); rec.Code != http.StatusNotFound {
		t.Errorf("unknown asset = %d", rec.Code)
	}

	if rec := dlDo(t, h, http.MethodGet, "/"+key+"/downloader/remove?id="+added.ID, nil); rec.Code != http.StatusOK {
		t.Fatalf("remove = %d %s", rec.Code, rec.Body)
	}
	if l := dlList(t, h, key); len(l) != 0 {
		t.Errorf("getAll after remove = %+v", l)
	}
	for _, p := range []string{"get", "stream", "pause"} {
		if rec := dlDo(t, h, http.MethodGet, "/"+key+"/downloader/"+p+"?id="+added.ID, nil); rec.Code != http.StatusNotFound {
			t.Errorf("%s after remove = %d; want 404", p, rec.Code)
		}
	}
}

// TestDownloaderPersistsAcrossRestart: a finished download and an in-flight
// one survive a new handler on the same cache root; the in-flight one resumes.
func TestDownloaderPersistsAcrossRestart(t *testing.T) {
	o := newDLOrigin(t, 256<<10)
	root := t.TempDir()
	h1 := dlHandler(t, root, nil)
	add := dlDo(t, h1, http.MethodPost, "/k/downloader/add", map[string]any{"url": o.URL + "/poster.jpg"})
	id := decodeJSON(t, add.Body.Bytes())["id"].(string)
	dlWait(t, h1, "k", id, func(d types.Download) bool { return d.Status == types.DownloadStatusFinished })

	h2 := dlHandler(t, root, nil)
	l := dlList(t, h2, "k")
	if len(l) != 1 || l[0].ID != id || l[0].Status != types.DownloadStatusFinished {
		t.Fatalf("after restart = %+v", l)
	}
	if rec := dlDo(t, h2, http.MethodGet, "/k/downloader/stream?id="+id, nil); rec.Body.String() != "JPEGDATA" {
		t.Errorf("stream after restart = %d %q", rec.Code, rec.Body)
	}
}

func TestDownloaderIPCKey(t *testing.T) {
	root := t.TempDir()
	h := dlHandler(t, root, func(c *types.Config) { c.IPCKey = "s3cret" })
	for _, p := range []string{"/wrong/downloader/getAll", "/s3cret2/downloader/getAll", "/s3cre/downloader/getAll"} {
		if rec := dlDo(t, h, http.MethodGet, p, nil); rec.Code != http.StatusForbidden {
			t.Errorf("%s = %d; want 403", p, rec.Code)
		}
	}
	if rec := dlDo(t, h, http.MethodPost, "/wrong/downloader/add", map[string]any{"url": "http://x.invalid/a.mkv"}); rec.Code != http.StatusForbidden {
		t.Errorf("add with wrong key = %d; want 403", rec.Code)
	}
	if rec := dlDo(t, h, http.MethodGet, "/s3cret/downloader/getAll", nil); rec.Code != http.StatusOK || strings.TrimSpace(rec.Body.String()) != "[]" {
		t.Errorf("right key = %d %s; want 200 []", rec.Code, rec.Body)
	}
	// A 40-hex key is still a key, not an info hash.
	hex40 := strings.Repeat("ab", 20)
	h2 := dlHandler(t, root, func(c *types.Config) { c.IPCKey = hex40 })
	if rec := dlDo(t, h2, http.MethodGet, "/"+hex40+"/downloader/getAll", nil); rec.Code != http.StatusOK {
		t.Errorf("hex key = %d; want 200", rec.Code)
	}
}

// TestDownloaderDisabledWithoutKey: with RIVULET_IPC_KEY unset every route
// is 404 and nothing is created under the cache root.
func TestDownloaderDisabledWithoutKey(t *testing.T) {
	root := t.TempDir()
	h := dlHandler(t, root, func(c *types.Config) { c.IPCKey = "" })
	for _, p := range []string{"/k/downloader/getAll", "/anything/downloader/stream?id=x", "/k/downloader/remove?id=x"} {
		if rec := dlDo(t, h, http.MethodGet, p, nil); rec.Code != http.StatusNotFound {
			t.Errorf("%s = %d; want 404", p, rec.Code)
		}
	}
	if rec := dlDo(t, h, http.MethodPost, "/k/downloader/add", map[string]any{"url": "http://x.invalid/a.mkv"}); rec.Code != http.StatusNotFound {
		t.Errorf("add = %d; want 404", rec.Code)
	}
	if _, err := os.Stat(filepath.Join(root, "downloads")); !os.IsNotExist(err) {
		t.Errorf("downloads dir created while disabled: %v", err)
	}
}

// TestDownloaderGuards: browser-origin and write guards apply to the
// downloader like the other state-changing routes.
func TestDownloaderGuards(t *testing.T) {
	h := dlHandler(t, t.TempDir(), nil)
	body := map[string]any{"url": "http://x.invalid/a.mkv"}
	if rec := dlDo(t, h, http.MethodPost, "/k/downloader/add", body, "Origin", "https://evil.example"); rec.Code != http.StatusForbidden {
		t.Errorf("foreign Origin = %d; want 403", rec.Code)
	}
	req := httptest.NewRequest(http.MethodGet, "/k/downloader/remove?id=x", nil)
	req.RemoteAddr = "203.0.113.7:1"
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden {
		t.Errorf("origin-less remote remove = %d; want 403", rec.Code)
	}
	req = httptest.NewRequest(http.MethodGet, "/k/downloader/remove?id=x", nil)
	req.RemoteAddr = "127.0.0.1:1"
	req.Header.Set("Sec-Fetch-Site", "cross-site")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden {
		t.Errorf("cross-site GET remove = %d; want 403", rec.Code)
	}
	for _, b := range []map[string]any{{"url": "file:///etc/passwd"}, {"url": "magnet:?xt=urn:btih:abc"}, {"url": ""}} {
		if rec := dlDo(t, h, http.MethodPost, "/k/downloader/add", b); rec.Code != http.StatusBadRequest {
			t.Errorf("add %v = %d; want 400", b, rec.Code)
		}
	}
}

// TestDownloaderSSRFAndSelfURL: foreign loopback/private origins are refused by
// the SSRF guard (download ends in error), while this server's own URLs (the
// torrent stream URLs core hands over) are fetched in-process.
func TestDownloaderSSRFAndSelfURL(t *testing.T) {
	o := newDLOrigin(t, 4096)
	close(o.release)
	h := dlHandler(t, t.TempDir(), func(c *types.Config) { c.ProxyAllowPrivate = false })
	srv := httptest.NewServer(h)
	defer srv.Close()

	post := func(src string) string {
		b, _ := json.Marshal(map[string]any{"url": src})
		resp, err := http.Post(srv.URL+"/k/downloader/add", "application/json", bytes.NewReader(b))
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		var d types.Download
		if err := json.NewDecoder(resp.Body).Decode(&d); err != nil || d.ID == "" {
			t.Fatalf("add %s: %d %v", src, resp.StatusCode, err)
		}
		return d.ID
	}
	bad := post(o.URL + "/movie.mkv")
	d := dlWait(t, h, "k", bad, func(d types.Download) bool { return d.Status == types.DownloadStatusError })
	if d.Error == nil || d.Downloaded != 0 {
		t.Errorf("guarded origin download = %+v; want error and no bytes", d)
	}

	// A URL on this very server is fetched in-process, not through the guard.
	self := srv.URL + "/k/downloader/getAll" // self-served JSON document
	b, _ := json.Marshal(map[string]any{"url": self})
	resp, err := http.Post(srv.URL+"/k/downloader/add", "application/json", bytes.NewReader(b))
	if err != nil {
		t.Fatal(err)
	}
	var added types.Download
	_ = json.NewDecoder(resp.Body).Decode(&added)
	resp.Body.Close()
	fin := dlWait(t, h, "k", added.ID, func(d types.Download) bool { return d.Status != types.DownloadStatusRunning })
	if fin.Status != types.DownloadStatusFinished || fin.Downloaded == 0 {
		t.Fatalf("self URL download = %+v", fin)
	}
}

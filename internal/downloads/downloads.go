// SPDX-FileCopyrightText: 2026 The rivulet-engine Authors
//
// SPDX-License-Identifier: MIT

// Package downloads is the persistent, resumable HTTP downloader behind the
// stremio-core 0.71 /{ipcKey}/downloader/* API.
//
// A download fetches one http(s) URL (plain media, or this server's own
// torrent stream URL) into <Dir>/<id>/media, plus optional assets (artwork,
// subtitles, an inline "meta" document) into <Dir>/<id>/asset-<n>. The index
// (<Dir>/index.json, atomic temp+rename) survives restarts: finished and
// paused downloads stay as they are, downloads that were running when the
// process stopped resume on the next start from the bytes already on disk.
package downloads

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"mime"
	"net/http"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/rivulet-kodi/rivulet-engine/internal/logging"
	"github.com/rivulet-kodi/rivulet-engine/internal/types"
)

var (
	// ErrNotFound means no download has the requested id.
	ErrNotFound = errors.New("download not found")
	// ErrBadRequest wraps validation failures of an add request.
	ErrBadRequest = errors.New("bad download request")
	// ErrNotFinished means the media file is not complete yet.
	ErrNotFinished = errors.New("download not finished")
)

const (
	indexVersion       = 1
	defaultConcurrency = 3
	defaultAssetMax    = 16 << 20
	persistEvery       = 2 * time.Second
	mediaFile          = "media"
)

type selfKey struct{}

// WithSelf marks ctx as a request for a URL served by this very process on
// host, so the transport can dispatch it in-process instead of dialling the
// (SSRF-guarded) network.
func WithSelf(ctx context.Context, host string) context.Context {
	return context.WithValue(ctx, selfKey{}, strings.ToLower(host))
}

// SelfHost returns the host a request was flagged as self-served for.
func SelfHost(ctx context.Context) (string, bool) {
	h, ok := ctx.Value(selfKey{}).(string)
	return h, ok
}

// Config configures a Manager.
type Config struct {
	// Dir holds the index and one subdirectory per download.
	Dir string
	// Client performs every fetch. Its transport is where the SSRF guard and
	// the in-process dispatch of self URLs live; it must not set an overall
	// Timeout (downloads are long) and must not transparently decompress
	// (Range arithmetic is on wire bytes).
	Client *http.Client
	// MaxConcurrent bounds simultaneously transferring downloads (default 3);
	// the rest stay "running" and wait for a slot.
	MaxConcurrent int
	// MaxAssetBytes bounds one asset fetch (default 16 MiB).
	MaxAssetBytes int64
}

type assetRec struct {
	types.DownloadAsset
	File string `json:"file,omitempty"`
	Type string `json:"contentType,omitempty"`
}

// record is the persisted form of one download.
type record struct {
	types.Download
	Assets       []assetRec `json:"assets"`
	SelfHost     string     `json:"selfHost,omitempty"`
	ETag         string     `json:"etag,omitempty"`
	LastModified string     `json:"lastModified,omitempty"`
}

type item struct {
	rec    record
	cancel context.CancelFunc
	done   chan struct{} // closed when the media worker has exited; nil when none runs
	// speed window
	winAt    time.Time
	winBytes int64
}

// Manager owns the downloads of one Dir.
type Manager struct {
	cfg    Config
	log    *slog.Logger
	sem    chan struct{}
	ctx    context.Context
	cancel context.CancelFunc

	mu        sync.Mutex
	items     map[string]*item
	lastSave  time.Time
	assetWG   sync.WaitGroup
	closeOnce sync.Once
}

// New opens (creating if needed) the downloads directory, loads the index and
// resumes downloads that were running.
func New(cfg Config) (*Manager, error) {
	if cfg.Dir == "" || cfg.Client == nil {
		return nil, errors.New("downloads: Dir and Client are required")
	}
	if cfg.MaxConcurrent <= 0 {
		cfg.MaxConcurrent = defaultConcurrency
	}
	if cfg.MaxAssetBytes <= 0 {
		cfg.MaxAssetBytes = defaultAssetMax
	}
	if err := os.MkdirAll(cfg.Dir, 0o755); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(context.Background())
	m := &Manager{
		cfg:    cfg,
		log:    logging.For("downloads"),
		sem:    make(chan struct{}, cfg.MaxConcurrent),
		ctx:    ctx,
		cancel: cancel,
		items:  map[string]*item{},
	}
	if err := m.load(); err != nil {
		cancel()
		return nil, err
	}
	m.mu.Lock()
	for _, it := range m.items {
		m.resumeAssetsLocked(it)
		if it.rec.Status == types.DownloadStatusRunning {
			m.startLocked(it)
		}
	}
	m.mu.Unlock()
	return m, nil
}

// Close stops all transfers without changing any status, so running
// downloads resume on the next start, and waits for the workers to exit.
func (m *Manager) Close() {
	m.closeOnce.Do(func() {
		m.cancel()
		m.mu.Lock()
		var dones []chan struct{}
		for _, it := range m.items {
			if it.done != nil {
				dones = append(dones, it.done)
			}
		}
		m.mu.Unlock()
		for _, d := range dones {
			<-d
		}
		m.assetWG.Wait()
		m.mu.Lock()
		m.saveLocked()
		m.mu.Unlock()
	})
}

func (m *Manager) indexPath() string { return filepath.Join(m.cfg.Dir, "index.json") }

type indexFile struct {
	Version   int      `json:"version"`
	Downloads []record `json:"downloads"`
}

func (m *Manager) load() error {
	b, err := os.ReadFile(m.indexPath())
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	var idx indexFile
	if err := json.Unmarshal(b, &idx); err != nil {
		// A corrupt index must not wedge the API; keep it for inspection.
		m.log.Error("downloads index unreadable, starting empty", "err", err)
		_ = os.Rename(m.indexPath(), m.indexPath()+".corrupt")
		return nil
	}
	for _, r := range idx.Downloads {
		if !validID(r.ID) {
			continue
		}
		// Asset names are always "asset-N" (see add); anything else in an
		// edited index must never become a path under the download dir.
		assets := r.Assets[:0]
		for _, a := range r.Assets {
			if validAssetFile(a.File) {
				assets = append(assets, a)
			}
		}
		r.Assets = assets
		if r.Status != types.DownloadStatusFinished {
			// The file on disk is the truth for a transfer that may have been
			// killed between index writes.
			if st, err := os.Stat(filepath.Join(m.cfg.Dir, r.ID, mediaFile)); err == nil {
				r.Downloaded = st.Size()
			} else {
				r.Downloaded = 0
			}
			r.Progress = percent(r.Downloaded, r.Total)
		}
		r.Speed = 0
		m.items[r.ID] = &item{rec: r}
	}
	return nil
}

func validAssetFile(name string) bool {
	n, ok := strings.CutPrefix(name, "asset-")
	if !ok || n == "" || len(n) > 6 {
		return false
	}
	for i := range len(n) {
		if n[i] < '0' || n[i] > '9' {
			return false
		}
	}
	return true
}

func validID(id string) bool {
	if id == "" || len(id) > 64 {
		return false
	}
	for i := range len(id) {
		c := id[i]
		if (c < 'a' || c > 'z') && (c < '0' || c > '9') && c != '-' {
			return false
		}
	}
	return true
}

// saveLocked writes the index atomically. Callers hold m.mu.
func (m *Manager) saveLocked() {
	idx := indexFile{Version: indexVersion, Downloads: make([]record, 0, len(m.items))}
	for _, it := range m.items {
		idx.Downloads = append(idx.Downloads, it.rec)
	}
	sort.Slice(idx.Downloads, func(i, j int) bool { return idx.Downloads[i].CreatedAt < idx.Downloads[j].CreatedAt })
	b, err := json.Marshal(idx)
	if err != nil {
		m.log.Error("downloads index marshal failed", "err", err)
		return
	}
	tmp := m.indexPath() + ".tmp"
	if err := os.WriteFile(tmp, b, 0o644); err != nil {
		m.log.Error("downloads index write failed", "err", err)
		return
	}
	if err := os.Rename(tmp, m.indexPath()); err != nil {
		m.log.Error("downloads index rename failed", "err", err)
	}
	m.lastSave = time.Now()
}

func (m *Manager) maybeSaveLocked() {
	if time.Since(m.lastSave) >= persistEvery {
		m.saveLocked()
	}
}

func percent(done, total int64) float64 {
	if total <= 0 {
		return 0
	}
	p := float64(done) * 100 / float64(total)
	if p > 100 {
		p = 100
	}
	return p
}

func newID() string {
	var b [12]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}

// view returns the wire form of it. Callers hold m.mu.
func (it *item) view() types.Download {
	d := it.rec.Download
	d.Assets = make([]types.DownloadAsset, len(it.rec.Assets))
	for i, a := range it.rec.Assets {
		d.Assets[i] = a.DownloadAsset
	}
	if d.Package != nil {
		d.Package = append([]byte(nil), d.Package...)
	}
	d.Subtitles = nil
	return d
}

// Add registers a new download of req.URL and starts it. selfHost, when
// non-empty, is the host of a URL served by this process (see WithSelf).
func (m *Manager) Add(req types.AddDownloadRequest, selfHost string) (types.Download, error) {
	u, err := url.Parse(strings.TrimSpace(req.URL))
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return types.Download{}, fmt.Errorf("%w: url must be an absolute http(s) URL", ErrBadRequest)
	}
	seen := map[string]bool{}
	assets := make([]assetRec, 0, len(req.Assets))
	for _, a := range req.Assets {
		if a.Key == "" || len(a.Key) > 64 {
			return types.Download{}, fmt.Errorf("%w: asset key must be 1-64 characters", ErrBadRequest)
		}
		if seen[a.Key] {
			continue
		}
		seen[a.Key] = true
		if a.URL == "" && len(a.Content) == 0 {
			return types.Download{}, fmt.Errorf("%w: asset %q needs url or content", ErrBadRequest, a.Key)
		}
		if a.URL != "" {
			au, err := url.Parse(a.URL)
			if err != nil || (au.Scheme != "http" && au.Scheme != "https") || au.Host == "" {
				return types.Download{}, fmt.Errorf("%w: asset %q url must be http(s)", ErrBadRequest, a.Key)
			}
		}
		assets = append(assets, assetRec{
			DownloadAsset: types.DownloadAsset{
				Key: a.Key, Status: types.DownloadAssetPending, URL: a.URL,
				Lang: a.Lang, Label: a.Label, ID: a.ID,
			},
			File: "asset-" + strconv.Itoa(len(assets)),
		})
	}
	id := newID()
	dir := filepath.Join(m.cfg.Dir, id)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return types.Download{}, err
	}
	// Inline content assets are complete as soon as they are on disk.
	for i := range assets {
		a := &assets[i]
		for _, ra := range req.Assets {
			if ra.Key != a.Key || len(ra.Content) == 0 || ra.URL != "" {
				continue
			}
			if err := os.WriteFile(filepath.Join(dir, a.File), ra.Content, 0o644); err != nil {
				a.Status = types.DownloadAssetError
			} else {
				a.Status, a.Type = types.DownloadAssetFinished, "application/json"
			}
			break
		}
	}
	rec := record{
		Download: types.Download{
			ID: id, URL: u.String(), Status: types.DownloadStatusRunning,
			CreatedAt: time.Now().UnixMilli(),
		},
		Assets:   assets,
		SelfHost: strings.ToLower(selfHost),
	}
	if len(req.Package) > 0 && string(req.Package) != "null" {
		rec.Package = append(json.RawMessage(nil), req.Package...)
	}
	it := &item{rec: rec}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.items[id] = it
	m.resumeAssetsLocked(it)
	m.startLocked(it)
	m.saveLocked()
	return it.view(), nil
}

// List returns every download, oldest first.
func (m *Manager) List() []types.Download {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]types.Download, 0, len(m.items))
	for _, it := range m.items {
		out = append(out, it.view())
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].CreatedAt != out[j].CreatedAt {
			return out[i].CreatedAt < out[j].CreatedAt
		}
		return out[i].ID < out[j].ID
	})
	return out
}

// Get returns one download.
func (m *Manager) Get(id string) (types.Download, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	it, ok := m.items[id]
	if !ok {
		return types.Download{}, ErrNotFound
	}
	return it.view(), nil
}

// Pause stops the transfer, keeping the partial file. Pausing a finished
// download is a no-op success, like the official server.
func (m *Manager) Pause(id string) error {
	m.mu.Lock()
	it, ok := m.items[id]
	if !ok {
		m.mu.Unlock()
		return ErrNotFound
	}
	if it.rec.Status == types.DownloadStatusFinished {
		m.mu.Unlock()
		return nil
	}
	it.rec.Status = types.DownloadStatusPaused
	it.rec.Speed = 0
	done := it.done
	if it.cancel != nil {
		it.cancel()
	}
	m.saveLocked()
	m.mu.Unlock()
	if done != nil {
		<-done
	}
	return nil
}

// Resume continues a paused or failed download from the bytes on disk.
func (m *Manager) Resume(id string) error {
	m.mu.Lock()
	it, ok := m.items[id]
	if !ok {
		m.mu.Unlock()
		return ErrNotFound
	}
	if it.rec.Status == types.DownloadStatusFinished || it.rec.Status == types.DownloadStatusRunning {
		m.mu.Unlock()
		return nil
	}
	done := it.done
	m.mu.Unlock()
	if done != nil {
		<-done // a pause is still unwinding its worker
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.items[id] != it || it.rec.Status == types.DownloadStatusRunning || it.rec.Status == types.DownloadStatusFinished {
		return nil
	}
	it.rec.Status = types.DownloadStatusRunning
	it.rec.Error = nil
	m.startLocked(it)
	m.saveLocked()
	return nil
}

// Remove stops a download and deletes its files.
func (m *Manager) Remove(id string) error {
	m.mu.Lock()
	it, ok := m.items[id]
	if !ok {
		m.mu.Unlock()
		return ErrNotFound
	}
	delete(m.items, id)
	done := it.done
	if it.cancel != nil {
		it.cancel()
	}
	m.saveLocked()
	m.mu.Unlock()
	if done != nil {
		<-done
	}
	return os.RemoveAll(filepath.Join(m.cfg.Dir, id))
}

// Media returns the finished media file of a download and its display name.
func (m *Manager) Media(id string) (file, name string, err error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	it, ok := m.items[id]
	if !ok {
		return "", "", ErrNotFound
	}
	if it.rec.Status != types.DownloadStatusFinished {
		return "", "", ErrNotFinished
	}
	if it.rec.FileName != nil {
		name = *it.rec.FileName
	}
	return filepath.Join(m.cfg.Dir, id, mediaFile), name, nil
}

// Asset returns a finished asset file and its content type.
func (m *Manager) Asset(id, key string) (file, contentType string, err error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	it, ok := m.items[id]
	if !ok {
		return "", "", ErrNotFound
	}
	for _, a := range it.rec.Assets {
		if a.Key == key && a.Status == types.DownloadAssetFinished {
			return filepath.Join(m.cfg.Dir, id, a.File), a.Type, nil
		}
	}
	return "", "", ErrNotFound
}

// ---- workers --------------------------------------------------------------

// startLocked launches the media worker for it. Callers hold m.mu and have
// set the status to running; a previous worker has exited.
func (m *Manager) startLocked(it *item) {
	ctx, cancel := context.WithCancel(m.ctx)
	it.cancel = cancel
	done := make(chan struct{})
	it.done = done
	it.winAt, it.winBytes = time.Now(), it.rec.Downloaded
	go func() {
		defer close(done)
		defer cancel()
		err := m.transfer(ctx, it)
		m.mu.Lock()
		defer m.mu.Unlock()
		if ctx.Err() != nil {
			return // paused, removed or shutting down: the caller owns the status
		}
		it.rec.Speed = 0
		if err != nil {
			msg := err.Error()
			it.rec.Status, it.rec.Error = types.DownloadStatusError, &msg
			m.log.Warn("download failed", "id", it.rec.ID, "err", err)
		} else {
			it.rec.Status, it.rec.Error = types.DownloadStatusFinished, nil
			it.rec.Progress = 100
		}
		m.saveLocked()
	}()
}

func (m *Manager) fetchCtx(ctx context.Context, it *item) context.Context {
	if it.rec.SelfHost != "" {
		return WithSelf(ctx, it.rec.SelfHost)
	}
	return ctx
}

func (m *Manager) transfer(ctx context.Context, it *item) error {
	select {
	case m.sem <- struct{}{}:
		defer func() { <-m.sem }()
	case <-ctx.Done():
		return ctx.Err()
	}
	m.mu.Lock()
	id, srcURL := it.rec.ID, it.rec.URL
	m.mu.Unlock()
	file := filepath.Join(m.cfg.Dir, id, mediaFile)
	if err := os.MkdirAll(filepath.Dir(file), 0o755); err != nil {
		return err
	}
	f, err := os.OpenFile(file, os.O_RDWR|os.O_CREATE, 0o644)
	if err != nil {
		return err
	}
	defer f.Close()
	for attempt := 0; ; attempt++ {
		size, err := f.Seek(0, io.SeekEnd)
		if err != nil {
			return err
		}
		req, err := http.NewRequestWithContext(m.fetchCtx(ctx, it), http.MethodGet, srcURL, nil)
		if err != nil {
			return err
		}
		m.mu.Lock()
		etag, lm := it.rec.ETag, it.rec.LastModified
		m.mu.Unlock()
		if size > 0 {
			req.Header.Set("Range", "bytes="+strconv.FormatInt(size, 10)+"-")
			if v := firstNonEmpty(etag, lm); v != "" {
				req.Header.Set("If-Range", v)
			}
		}
		resp, err := m.cfg.Client.Do(req)
		if err != nil {
			return err
		}
		restart, err := m.consume(ctx, it, f, resp, size)
		_ = resp.Body.Close()
		if err != nil {
			return err
		}
		if !restart {
			return nil
		}
		if attempt >= 1 {
			return errors.New("origin keeps refusing the resume range")
		}
		if err := f.Truncate(0); err != nil {
			return err
		}
	}
}

func firstNonEmpty(a ...string) string {
	for _, s := range a {
		if s != "" {
			return s
		}
	}
	return ""
}

// consume handles one response. It returns restart=true when the partial file
// must be discarded and the download retried from byte 0.
func (m *Manager) consume(ctx context.Context, it *item, f *os.File, resp *http.Response, size int64) (restart bool, err error) {
	switch resp.StatusCode {
	case http.StatusPartialContent:
		start, total, ok := parseContentRange(resp.Header.Get("Content-Range"))
		if !ok || start != size {
			return true, nil
		}
		m.mu.Lock()
		it.rec.Total = total
		m.mu.Unlock()
	case http.StatusOK:
		if size > 0 {
			// Origin ignored the Range (or the validator changed): start over.
			return true, nil
		}
		total := resp.ContentLength
		if total < 0 {
			total = 0
		}
		m.mu.Lock()
		it.rec.Total = total
		m.mu.Unlock()
	case http.StatusRequestedRangeNotSatisfiable:
		m.mu.Lock()
		total := it.rec.Total
		m.mu.Unlock()
		if total > 0 && size == total {
			return false, nil
		}
		return true, nil
	default:
		return false, fmt.Errorf("origin answered HTTP %d", resp.StatusCode)
	}
	m.mu.Lock()
	it.rec.ETag = resp.Header.Get("ETag")
	it.rec.LastModified = resp.Header.Get("Last-Modified")
	if it.rec.FileName == nil {
		if n := fileNameOf(resp, it.rec.URL); n != "" {
			it.rec.FileName = &n
		}
	}
	it.rec.Downloaded = size
	m.saveLocked()
	m.mu.Unlock()

	buf := make([]byte, 256<<10)
	for {
		n, rerr := resp.Body.Read(buf)
		if n > 0 {
			if _, werr := f.Write(buf[:n]); werr != nil {
				return false, werr
			}
			m.progress(it, int64(n))
		}
		if rerr == io.EOF {
			break
		}
		if rerr != nil {
			return false, rerr
		}
		if ctx.Err() != nil {
			return false, ctx.Err()
		}
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if it.rec.Total <= 0 {
		it.rec.Total = it.rec.Downloaded
	} else if it.rec.Downloaded != it.rec.Total {
		return false, io.ErrUnexpectedEOF
	}
	return false, nil
}

func (m *Manager) progress(it *item, n int64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	it.rec.Downloaded += n
	it.rec.Progress = percent(it.rec.Downloaded, it.rec.Total)
	if dt := time.Since(it.winAt); dt >= 500*time.Millisecond {
		it.rec.Speed = int64(float64(it.rec.Downloaded-it.winBytes) / dt.Seconds())
		it.winAt, it.winBytes = time.Now(), it.rec.Downloaded
	}
	m.maybeSaveLocked()
}

// parseContentRange parses "bytes START-END/TOTAL" ("*" total yields 0).
func parseContentRange(v string) (start, total int64, ok bool) {
	rest, found := strings.CutPrefix(strings.TrimSpace(v), "bytes ")
	if !found {
		return 0, 0, false
	}
	span, tot, found := strings.Cut(rest, "/")
	if !found {
		return 0, 0, false
	}
	s, _, found := strings.Cut(span, "-")
	if !found {
		return 0, 0, false
	}
	start, err := strconv.ParseInt(strings.TrimSpace(s), 10, 64)
	if err != nil || start < 0 {
		return 0, 0, false
	}
	if tot = strings.TrimSpace(tot); tot != "*" {
		if total, err = strconv.ParseInt(tot, 10, 64); err != nil || total < 0 {
			return 0, 0, false
		}
	}
	return start, total, true
}

// fileNameOf derives a display name: Content-Disposition first, then the last
// URL path segment when it looks like a file name.
func fileNameOf(resp *http.Response, rawURL string) string {
	if cd := resp.Header.Get("Content-Disposition"); cd != "" {
		if _, params, err := mime.ParseMediaType(cd); err == nil {
			if n := cleanName(params["filename"]); n != "" {
				return n
			}
		}
	}
	if u, err := url.Parse(rawURL); err == nil {
		if base := path.Base(u.Path); strings.Contains(base, ".") {
			return cleanName(base)
		}
	}
	return ""
}

func cleanName(n string) string {
	n = strings.Map(func(r rune) rune {
		if r < 0x20 || r == 0x7f || r == '/' || r == '\\' {
			return -1
		}
		return r
	}, n)
	n = strings.TrimSpace(n)
	if n == "." || n == ".." || len(n) > 255 {
		return ""
	}
	return n
}

// ---- assets ---------------------------------------------------------------

// resumeAssetsLocked fetches every pending URL asset of it in the background.
func (m *Manager) resumeAssetsLocked(it *item) {
	for i := range it.rec.Assets {
		a := it.rec.Assets[i]
		if a.Status != types.DownloadAssetPending || a.URL == "" {
			continue
		}
		m.assetWG.Add(1)
		go func(key string) {
			defer m.assetWG.Done()
			m.fetchAsset(it, key)
		}(a.Key)
	}
}

func (m *Manager) fetchAsset(it *item, key string) {
	m.mu.Lock()
	id := it.rec.ID
	var rec assetRec
	for _, a := range it.rec.Assets {
		if a.Key == key {
			rec = a
		}
	}
	ctx := m.fetchCtx(m.ctx, it)
	m.mu.Unlock()
	ctype, err := m.downloadAsset(ctx, filepath.Join(m.cfg.Dir, id, rec.File), rec.URL)
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.items[id] != it || m.ctx.Err() != nil {
		return
	}
	for i := range it.rec.Assets {
		if it.rec.Assets[i].Key != key {
			continue
		}
		if err != nil {
			m.log.Warn("download asset failed", "id", id, "key", key, "err", err)
			it.rec.Assets[i].Status = types.DownloadAssetError
		} else {
			it.rec.Assets[i].Status, it.rec.Assets[i].Type = types.DownloadAssetFinished, ctype
		}
	}
	m.saveLocked()
}

func (m *Manager) downloadAsset(ctx context.Context, file, src string) (string, error) {
	if err := os.MkdirAll(filepath.Dir(file), 0o755); err != nil {
		return "", err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, src, nil)
	if err != nil {
		return "", err
	}
	resp, err := m.cfg.Client.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("origin answered HTTP %d", resp.StatusCode)
	}
	tmp := file + ".part"
	out, err := os.Create(tmp)
	if err != nil {
		return "", err
	}
	n, err := io.Copy(out, io.LimitReader(resp.Body, m.cfg.MaxAssetBytes+1))
	if cerr := out.Close(); err == nil {
		err = cerr
	}
	if err == nil && n > m.cfg.MaxAssetBytes {
		err = errors.New("asset exceeds size limit")
	}
	if err != nil {
		_ = os.Remove(tmp)
		return "", err
	}
	if err := os.Rename(tmp, file); err != nil {
		return "", err
	}
	ct := resp.Header.Get("Content-Type")
	if ct == "" {
		ct = "application/octet-stream"
	}
	return ct, nil
}

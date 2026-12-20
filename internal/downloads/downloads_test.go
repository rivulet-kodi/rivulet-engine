// SPDX-FileCopyrightText: 2026 The rivulet-engine Authors
//
// SPDX-License-Identifier: MIT

package downloads

import (
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/rivulet-kodi/rivulet-engine/internal/types"
)

func waitFor(t *testing.T, m *Manager, id string, ok func(types.Download) bool) types.Download {
	t.Helper()
	for end := time.Now().Add(10 * time.Second); time.Now().Before(end); time.Sleep(10 * time.Millisecond) {
		if d, err := m.Get(id); err == nil && ok(d) {
			return d
		}
	}
	d, _ := m.Get(id)
	t.Fatalf("timeout; last state %+v", d)
	return d
}

func TestParseContentRange(t *testing.T) {
	cases := []struct {
		in           string
		start, total int64
		ok           bool
	}{
		{"bytes 100-199/1000", 100, 1000, true},
		{"bytes 0-9/*", 0, 0, true},
		{"bytes */1000", 0, 0, false},
		{"items 1-2/3", 0, 0, false},
		{"bytes a-b/c", 0, 0, false},
	}
	for _, c := range cases {
		s, tot, ok := parseContentRange(c.in)
		if s != c.start || tot != c.total || ok != c.ok {
			t.Errorf("%q = %d,%d,%v; want %d,%d,%v", c.in, s, tot, ok, c.start, c.total, c.ok)
		}
	}
}

// TestResumeRestartsWhenOriginIgnoresRange: an origin that answers a Range
// request with a full 200 must not get its body appended to the partial file.
func TestResumeRestartsWhenOriginIgnoresRange(t *testing.T) {
	data := make([]byte, 100<<10)
	for i := range data {
		data[i] = byte(i)
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Length", strconv.Itoa(len(data)))
		_, _ = w.Write(data) // never honours Range
	}))
	defer srv.Close()
	dir := t.TempDir()
	m, err := New(Config{Dir: dir, Client: srv.Client()})
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	d, err := m.Add(types.AddDownloadRequest{URL: srv.URL + "/a.bin"}, "")
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, m, d.ID, func(d types.Download) bool { return d.Status == types.DownloadStatusFinished })
	// Simulate a partial file left by an earlier run, then resume.
	if err := m.Pause(d.ID); err != nil {
		t.Fatal(err)
	}
	file := filepath.Join(dir, d.ID, mediaFile)
	if err := os.Truncate(file, 1000); err != nil {
		t.Fatal(err)
	}
	m.mu.Lock()
	m.items[d.ID].rec.Status = types.DownloadStatusPaused
	m.items[d.ID].rec.Downloaded = 1000
	m.mu.Unlock()
	if err := m.Resume(d.ID); err != nil {
		t.Fatal(err)
	}
	fin := waitFor(t, m, d.ID, func(d types.Download) bool { return d.Status == types.DownloadStatusFinished })
	if st, _ := os.Stat(file); st.Size() != int64(len(data)) || fin.Downloaded != int64(len(data)) {
		t.Errorf("file %d bytes, downloaded %d; want %d (no duplicated prefix)", st.Size(), fin.Downloaded, len(data))
	}
}

func TestAddRejectsBadInput(t *testing.T) {
	m, err := New(Config{Dir: t.TempDir(), Client: http.DefaultClient})
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	for _, req := range []types.AddDownloadRequest{
		{URL: "ftp://h/x"},
		{URL: "http://h/x", Assets: []types.AddDownloadAsset{{Key: ""}}},
		{URL: "http://h/x", Assets: []types.AddDownloadAsset{{Key: "k"}}},
		{URL: "http://h/x", Assets: []types.AddDownloadAsset{{Key: "k", URL: "file:///etc/passwd"}}},
	} {
		if _, err := m.Add(req, ""); err == nil {
			t.Errorf("Add(%+v) accepted", req)
		}
	}
	if l := m.List(); len(l) != 0 {
		t.Errorf("rejected adds left downloads behind: %+v", l)
	}
}

func TestLoadDropsAssetsWithForeignFileNames(t *testing.T) {
	dir := t.TempDir()
	idx := `{"version":1,"downloads":[{"id":"abc","status":"finished","assets":[` +
		`{"key":"ok","status":"finished","file":"asset-0"},` +
		`{"key":"evil","status":"finished","file":"../../etc/passwd"},` +
		`{"key":"abs","status":"finished","file":"/etc/passwd"}]}]}`
	if err := os.WriteFile(filepath.Join(dir, "index.json"), []byte(idx), 0o600); err != nil {
		t.Fatal(err)
	}
	m, err := New(Config{Dir: dir, Client: http.DefaultClient})
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	if f, _, err := m.Asset("abc", "ok"); err != nil || f != filepath.Join(dir, "abc", "asset-0") {
		t.Fatalf("asset-0: %q %v", f, err)
	}
	for _, key := range []string{"evil", "abs"} {
		if f, _, err := m.Asset("abc", key); err == nil {
			t.Fatalf("%s resolved to %q", key, f)
		}
	}
}

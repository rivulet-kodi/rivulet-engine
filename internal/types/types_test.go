// SPDX-FileCopyrightText: 2026 The rivulet-engine Authors
//
// SPDX-License-Identifier: MIT

package types

import (
	"encoding/json"
	"strings"
	"testing"
)

// TestOptionsJSONShape locks the stats.opts wire shape: the typed Options must
// marshal to exactly the keys stremio-core's strict Statistics.opts expects,
// with optional numeric fields rendered as JSON null (matching the legacy
// map[string]any that this struct replaced).
func TestOptionsJSONShape(t *testing.T) {
	b, err := json.Marshal(Options{
		DHT:        true,
		Path:       "/cache",
		PeerSearch: PeerSearch{Min: 40, Max: 200, Sources: []string{"dht:abc"}},
		Tracker:    true,
	})
	if err != nil {
		t.Fatal(err)
	}
	got := string(b)
	want := []string{
		`"connections":null`,
		`"dht":true`,
		`"growler":{"flood":0,"pulse":null}`,
		`"handshakeTimeout":null`,
		`"path":"/cache"`,
		`"peerSearch":{"min":40,"max":200,"sources":["dht:abc"]}`,
		`"swarmCap":{"maxSpeed":null,"minPeers":null}`,
		`"timeout":null`,
		`"tracker":true`,
		`"virtual":false`,
	}
	for _, sub := range want {
		if !strings.Contains(got, sub) {
			t.Errorf("opts JSON missing %s\n got: %s", sub, got)
		}
	}
}

// TestStatsJSONShape locks the Stats wire shape for the three fields that were
// previously typed as interface{}: Selections, Sources, and Opts. The JSON
// output of the typed fields MUST be byte-identical to what the former
// interface{} fields produced for the same underlying values.
func TestStatsJSONShape(t *testing.T) {
	src := Source{
		LastStarted:  "2024-01-01T00:00:00Z",
		URL:          "udp://tracker.example.com:1337",
		NumFound:     5,
		NumFoundUniq: 5,
		NumRequests:  1,
	}
	opts := Options{
		DHT:        true,
		Path:       "/cache",
		PeerSearch: PeerSearch{Min: 40, Max: 200, Sources: []string{"dht:abc"}},
		Tracker:    true,
	}
	st := Stats{
		InfoHash:          "aabbccdd",
		Name:              "test",
		Selections:        []any{},
		Wires:             []Wire{},
		Files:             []FileInfo{},
		Sources:           []Source{src},
		Opts:              opts,
		PeerSearchRunning: true,
	}
	b, err := json.Marshal(st)
	if err != nil {
		t.Fatal(err)
	}
	got := string(b)

	// Selections typed as []any{} must produce an empty JSON array, not null.
	// Selections typed as nil must produce null — tested separately below.
	want := []string{
		`"selections":[]`,
		`"sources":[{"lastStarted":"2024-01-01T00:00:00Z","url":"udp://tracker.example.com:1337","numFound":5,"numFoundUniq":5,"numRequests":1}]`,
		`"opts":{"connections":null,"dht":true,"growler":{"flood":0,"pulse":null},"handshakeTimeout":null,"path":"/cache","peerSearch":{"min":40,"max":200,"sources":["dht:abc"]},"swarmCap":{"maxSpeed":null,"minPeers":null},"timeout":null,"tracker":true,"virtual":false}`,
		`"peerSearchRunning":true`,
	}
	for _, sub := range want {
		if !strings.Contains(got, sub) {
			t.Errorf("stats JSON missing %s\n got: %s", sub, got)
		}
	}

	// Nil Selections must marshal as null (not omitted — the field has no omitempty).
	st2 := Stats{Selections: nil}
	b2, err := json.Marshal(st2)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(b2), `"selections":null`) {
		t.Errorf("nil Selections should marshal as null, got: %s", string(b2))
	}
}

// TestDownloadJSONShape locks the downloader wire contract against
// stremio-core 0.71's Download/DownloadInfo deserialisers: camelCase keys,
// `error`/`fileName` always present (nullable), lower-case statuses.
func TestDownloadJSONShape(t *testing.T) {
	name := "movie.mkv"
	b, err := json.Marshal(Download{
		ID: "d1", URL: "http://h/x", Status: DownloadStatusPaused, Progress: 12.5,
		Total: 100, Downloaded: 12, FileName: &name, CreatedAt: 1700000000000,
		Package: json.RawMessage(`{"meta":{"id":"tt1"}}`),
		Assets:  []DownloadAsset{{Key: "poster", Status: DownloadAssetFinished, URL: "http://h/p.jpg"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	var m map[string]any
	if err := json.Unmarshal(b, &m); err != nil {
		t.Fatal(err)
	}
	for _, k := range []string{"id", "url", "status", "progress", "total", "downloaded", "speed", "error", "fileName", "createdAt", "package", "assets"} {
		if _, ok := m[k]; !ok {
			t.Errorf("missing key %q in %s", k, b)
		}
	}
	if _, ok := m["subtitles"]; ok {
		t.Errorf("empty subtitles must be omitted (core skips when empty): %s", b)
	}
	if m["status"] != "paused" || m["error"] != nil || m["fileName"] != "movie.mkv" {
		t.Errorf("unexpected values: %s", b)
	}
	asset := m["assets"].([]any)[0].(map[string]any)
	if asset["status"] != "finished" || asset["url"] != "http://h/p.jpg" {
		t.Errorf("asset = %v", asset)
	}
	if _, ok := asset["lang"]; ok {
		t.Errorf("absent optional asset fields must be omitted: %v", asset)
	}
}

// TestAddDownloadRequestDecodesCorePayload decodes the exact body core's
// post_download serialises (download.rs AddDownloadRequest).
func TestAddDownloadRequestDecodesCorePayload(t *testing.T) {
	body := `{"url":"http://s/x?external=1&download=1","package":{"metaRequest":{},"stream":{}},
	"assets":[{"key":"meta","content":{"id":"tt1"}},{"key":"subtitles-0","url":"http://s/a.srt","lang":"eng","label":"E","id":"a"}]}`
	var req AddDownloadRequest
	if err := json.Unmarshal([]byte(body), &req); err != nil {
		t.Fatal(err)
	}
	if req.URL == "" || len(req.Assets) != 2 || string(req.Assets[0].Content) != `{"id":"tt1"}` ||
		req.Assets[1].Lang != "eng" || req.Assets[1].ID != "a" || !strings.Contains(string(req.Package), "metaRequest") {
		t.Errorf("decoded = %+v", req)
	}
	if b, _ := json.Marshal(SuccessResponse{Success: true}); string(b) != `{"success":true}` {
		t.Errorf("success = %s", b)
	}
}

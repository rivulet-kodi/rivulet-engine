// SPDX-FileCopyrightText: 2026 The rivulet-engine Authors
//
// SPDX-License-Identifier: MIT

package media

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestParseHWDecodeCodecs(t *testing.T) {
	cases := []struct {
		in              string
		codecs, unknown []string
	}{
		{"", nil, nil},
		{" , ,", nil, nil},
		{"h264,hevc", []string{"h264", "hevc"}, nil},
		{" HEVC , h264,hevc ", []string{"hevc", "h264"}, nil},
		{"h265,av1,1", []string{"av1"}, []string{"h265", "1"}},
	}
	for _, c := range cases {
		codecs, unknown := ParseHWDecodeCodecs(c.in)
		if !slices.Equal(codecs, c.codecs) || !slices.Equal(unknown, c.unknown) {
			t.Errorf("ParseHWDecodeCodecs(%q) = %q, %q; want %q, %q", c.in, codecs, unknown, c.codecs, c.unknown)
		}
	}
	got := HLSConfig{HWDecodeCodecs: []string{"HEVC", "nope"}}.normalize(1).HWDecodeCodecs
	if !slices.Equal(got, []string{"hevc"}) {
		t.Errorf("normalize: HWDecodeCodecs = %q, want hevc alone", got)
	}
}

func TestHWDecodable(t *testing.T) {
	codecs := []string{"h264", "hevc"}
	cases := []struct {
		f    videoFormat
		want bool
	}{
		{videoFormat{codec: "h264", pixFmt: "yuv420p"}, true},
		{videoFormat{codec: "hevc", pixFmt: "yuv420p10le"}, true},
		{videoFormat{codec: "av1", pixFmt: "yuv420p"}, false}, // not listed
		{videoFormat{codec: "h264", pixFmt: "yuv444p"}, false},
		{videoFormat{codec: "h264", pixFmt: "yuv422p10le"}, false},
		{videoFormat{codec: "hevc", pixFmt: "yuv420p12le"}, false},
		{videoFormat{codec: "h264", pixFmt: "yuvj420p"}, false},
		{videoFormat{codec: "h264"}, false},
		{videoFormat{codec: "h264", pixFmt: "yuv420p", transformed: true}, false},
		{videoFormat{}, false}, // a session.json from before the field
	}
	for _, c := range cases {
		if got := c.f.hwDecodable(codecs); got != c.want {
			t.Errorf("%+v: hwDecodable = %v, want %v", c.f, got, c.want)
		}
	}
}

func TestParseProbeOutputVideoFormat(t *testing.T) {
	const probe = `{"format":{"duration":"90","format_name":"mov,mp4"},"streams":[
		{"codec_type":"audio","codec_name":"aac"},
		{"codec_type":"video","codec_name":"hevc","pix_fmt":"yuv420p10le","width":1920,"height":1080%s},
		{"codec_type":"video","codec_name":"mjpeg","pix_fmt":"yuvj420p","disposition":{"attached_pic":1}}]}`
	cases := []struct {
		name, extra string
		want        videoFormat
	}{
		{"plain", ``, videoFormat{codec: "hevc", pixFmt: "yuv420p10le"}},
		{"rotated", `,"side_data_list":[{"side_data_type":"Display Matrix","rotation":-90}]`,
			videoFormat{codec: "hevc", pixFmt: "yuv420p10le", transformed: true}},
		{"cropped", `,"side_data_list":[{"side_data_type":"Frame Cropping","crop_left":8}]`,
			videoFormat{codec: "hevc", pixFmt: "yuv420p10le", transformed: true}},
		{"other side data", `,"side_data_list":[7,{"side_data_type":"DOVI configuration record","dv_profile":8}]`,
			videoFormat{codec: "hevc", pixFmt: "yuv420p10le"}},
		{"cover art first", `,"disposition":{"attached_pic":1}`, videoFormat{}},
	}
	for _, c := range cases {
		if got := parseProbeOutput(fmt.Appendf(nil, probe, c.extra)).video; got != c.want {
			t.Errorf("%s: video = %+v, want %+v", c.name, got, c.want)
		}
	}
}

// TestBuildSegmentArgsHWDecodeGolden pins the whole argv of the GPU path, and
// its video filter for each kind of source.
func TestBuildSegmentArgsHWDecodeGolden(t *testing.T) {
	m := &hlsManager{cfg: DefaultHLSConfig().normalize(1)}
	qsv := hwEncoder{codec: "h264_qsv", isHW: true}
	j := testSegmentJob(m, 7, segMuxed)
	j.hwDecode, j.srcW, j.srcH = true, 3840, 2160
	got := strings.Join(m.buildSegmentArgs(j, qsv, 10, "out.ts"), " ")
	want := "-hide_banner -loglevel error -y -fflags +genpts -analyzeduration 2000000 -probesize 2000000 " +
		"-hwaccel d3d11va -hwaccel_output_format d3d11 -extra_hw_frames 16 " +
		"-ss 18.000 -protocol_whitelist http,tcp -i http://127.0.0.1:11470/src -ss 10.000 " +
		"-map 0:v:0? -map 0:a:0? " +
		"-vf trim=start=10.000,setpts=round(PTS-10.000/TB)," +
		"hwmap=derive_device=qsv,format=qsv,vpp_qsv=w='if(eq(iw,3840)*eq(ih,2160),3840,-9)':h=2160:scale_mode=low_power:format=nv12," +
		"settb=1/90000,setpts=round(PTS+10.000/TB) -c:v h264_qsv -preset veryfast " +
		"-g 120 -b:v 8M -maxrate 8M -bufsize 16M " +
		"-c:a aac -ac 2 -b:a 192k -af aresample=async=1:first_pts=0,apad -sn " +
		"-output_ts_offset 28.000 -muxdelay 0 -t 4.000 -mpegts_copyts 1 -f mpegts out.ts"
	if got != want {
		t.Errorf("argv:\n got %s\nwant %s", got, want)
	}

	const same = "hwmap=derive_device=qsv,format=qsv,vpp_qsv=w='if(eq(iw,3840)*eq(ih,2160),3840,-9)':h=2160:scale_mode=low_power:format="
	const down = "hwmap=derive_device=qsv,format=qsv,vpp_qsv=w='if(eq(iw,3840)*eq(ih,2160),1920,-9)':h=1080:scale_mode=low_power:format="
	hdr := tonemapPlan{algo: "mobius", color: videoColor{transfer: "smpte2084"}}
	const tonemapped = "hwdownload,format=p010le," +
		"zscale=tin=smpte2084:pin=bt2020:p=bt2020:min=bt2020nc:rin=tv:t=linear:npl=100,format=gbrpf32le," +
		"zscale=p=bt709,tonemap=tonemap=mobius:desat=0,zscale=t=bt709:m=bt709:r=tv,format=yuv420p"
	cases := []struct {
		name     string
		deep     bool
		scaled   bool
		tm       tonemapPlan
		seamless bool
		preRoll  float64
		want     string
	}{
		{name: "10 bit", deep: true, want: same + "nv12"},
		{name: "scaled", scaled: true, want: down + "nv12"},
		{name: "tone mapped", deep: true, tm: hdr, want: same + "p010," + tonemapped},
		{name: "tone mapped, scaled, pre-roll", deep: true, scaled: true, tm: hdr, preRoll: 10,
			want: "trim=start=10.000,setpts=round(PTS-10.000/TB)," + down + "p010," + tonemapped + ",settb=1/90000,setpts=round(PTS+10.000/TB)"},
		{name: "seamless audio", deep: true, seamless: true,
			want: "trim=start=0:end=4.160000,trim=start=0.160,setpts=round(PTS-0.160/TB)," + same + "nv12,settb=1/90000,setpts=round(PTS+0.160/TB)"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			m := &hlsManager{cfg: m.cfg, seamless: c.seamless}
			j := testSegmentJob(m, 7, segMuxed)
			j.hwDecode, j.highBitDepth, j.tm = true, c.deep, c.tm
			j.srcW, j.srcH = 3840, 2160
			if c.scaled {
				j.scaled, j.outW, j.outH = true, 1920, 1080
			}
			args := m.buildSegmentArgs(j, qsv, c.preRoll, "out.ts")
			i := slices.Index(args, "-vf")
			if i < 0 || args[i+1] != c.want {
				t.Errorf("-vf:\n got %s\nwant %s", args[i+1], c.want)
			}
			if got := slices.Contains(args, "-color_trc:v"); got != c.tm.enabled() {
				t.Errorf("BT.709 tags: %v, want %v", got, c.tm.enabled())
			}
		})
	}
}

func TestResolveHWDecode(t *testing.T) {
	const accels = "Hardware acceleration methods:\ndxva2\nd3d11va\n"
	const filters = " .. hwdownload V->V x\n .. hwmap V->V x\n .. vpp_qsv V->V x\n"
	qsv := hwEncoder{codec: "h264_qsv", isHW: true}
	cases := []struct {
		name            string
		enc             hwEncoder
		goos            string
		accels, filters string
		verify          error
		want            bool
		log             string
	}{
		{"works", qsv, "windows", accels, filters, nil, true, "hardware decode enabled"},
		{"not on Linux", qsv, "linux", accels, filters, nil, false, "only available on Windows"},
		{"software encoder", hwEncoder{codec: "libx264"}, "windows", accels, filters, nil, false, "only available on Windows"},
		{"no d3d11va", qsv, "windows", "d3d11va_copy\n", filters, nil, false, "lacks d3d11va"},
		{"no vpp_qsv", qsv, "windows", accels, strings.ReplaceAll(filters, "vpp_qsv", "vpp_amf"), nil, false, "missing=vpp_qsv"},
		{"the check fails", qsv, "windows", accels, filters, errors.New("no device"), false, "no device"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			logs := captureLogs(t)
			got := resolveHWDecode([]string{"h264"}, c.enc, c.goos, hwDecodeProbes{
				hwaccels: func() string { return c.accels },
				filters:  func() string { return c.filters },
				verify:   func() error { return c.verify },
			})
			if got != c.want || !strings.Contains(logs.String(), c.log) || strings.Count(logs.String(), "\n") != 1 {
				t.Errorf("got %v, want %v; log should be one line with %q:\n%s", got, c.want, c.log, logs)
			}
		})
	}
	t.Run("not configured: nothing asked, nothing logged", func(t *testing.T) {
		logs := captureLogs(t)
		if resolveHWDecode(nil, qsv, "windows", hwDecodeProbes{}) || logs.Len() > 0 {
			t.Errorf("want off and silent; log: %s", logs)
		}
	})
}

// fakeRun is what the fake ffmpeg does for one kind of attempt.
type fakeRun struct {
	out    []byte
	stderr string
	err    error
	before func() // runs first
}

// TestTranscodeSegmentHWDecode checks which attempts follow a failed hardware
// decode, and when the session stops trying it.
func TestTranscodeSegmentHWDecode(t *testing.T) {
	good := segTS(96, 0, 4)
	fail := fakeRun{stderr: "\nhwmap: http://127.0.0.1:1/r/token no\nmore\n", err: errors.New("exit status 1")}
	noVideo := fakeRun{out: segTS(0, 0, 4)}
	ok := fakeRun{out: good}
	type fixture struct {
		m      *hlsManager
		s      *hlsSession
		cancel context.CancelFunc
		input  *string // the -i argument, once ffmpeg has run
	}
	cases := []struct {
		name    string
		runs    map[string]fakeRun // by attempt: gpu, qsv, x264
		setup   func(f fixture, runs map[string]fakeRun)
		want    string // attempts
		off     bool   // hardware decode off afterwards
		wantErr bool
		log     string // "" = no warning about hardware decode
	}{
		{name: "works", runs: map[string]fakeRun{"gpu": ok}, want: "gpu"},
		{name: "exits non-zero", runs: map[string]fakeRun{"gpu": fail, "qsv": ok}, want: "gpu qsv", off: true,
			log: "exit status 1: hwmap: <url> no\""},
		{name: "exits 0 without video", runs: map[string]fakeRun{"gpu": noVideo, "qsv": ok}, want: "gpu qsv", off: true,
			log: "no video frames"},
		{name: "exits 0 with the video cut short", runs: map[string]fakeRun{"gpu": {out: segTS(24, 0, 4)}, "qsv": ok}, want: "gpu qsv", off: true,
			log: "video ends 3.04s before the segment end"},
		{name: "the source's video has a gap", want: "gpu qsv",
			runs: map[string]fakeRun{"gpu": {out: segTS(24, 0, 4)}, "qsv": {out: segTS(24, 0, 4)}}},
		{name: "size unknown", runs: map[string]fakeRun{"qsv": ok}, want: "qsv",
			setup: func(f fixture, _ map[string]fakeRun) { f.s.srcHeight = 0 }},
		{name: "exits 0 with frames dropped", want: "gpu qsv", off: true, log: "Static surface pool size exceeded",
			runs: map[string]fakeRun{"gpu": {out: good, stderr: "[h264] x\n[ctx @ 0] Static surface pool size exceeded.\n"}, "qsv": ok}},
		{name: "exits 0 without output", runs: map[string]fakeRun{"gpu": {}, "qsv": ok}, want: "gpu qsv", off: true,
			log: "unusable segment output"},
		{name: "software has no video either", runs: map[string]fakeRun{"gpu": noVideo, "qsv": noVideo}, want: "gpu qsv"},
		{name: "the encoder fails too", runs: map[string]fakeRun{"gpu": fail, "qsv": fail, "x264": ok}, want: "gpu qsv x264"},
		{name: "input error in the GPU attempt", want: "gpu qsv",
			runs: map[string]fakeRun{"gpu": {stderr: "x: File ended prematurely\n", err: errors.New("exit status 1")}, "qsv": ok}},
		{name: "source cut short", runs: map[string]fakeRun{"gpu": {out: segTS(24, 0, 4), stderr: "x: File ended prematurely\n"}}, want: "gpu"},
		{name: "input error in the software attempt", want: "gpu qsv",
			runs: map[string]fakeRun{"gpu": fail, "qsv": {out: good, stderr: "Error during demuxing\n"}}},
		{name: "the relay saw the source fail", runs: map[string]fakeRun{"qsv": ok}, want: "gpu qsv",
			setup: func(f fixture, runs map[string]fakeRun) {
				gpu := fail
				gpu.before = func() {
					req, _ := http.NewRequestWithContext(context.Background(), http.MethodGet, *f.input, http.NoBody)
					globalRelay.recordFailure(req, path.Base(*f.input), "upstream status 503", false)
				}
				runs["gpu"] = gpu
			}},
		{name: "the caller goes away", runs: map[string]fakeRun{"qsv": ok}, want: "gpu", wantErr: true,
			setup: func(f fixture, runs map[string]fakeRun) {
				gpu := fail
				gpu.before = f.cancel
				runs["gpu"] = gpu
			}},
		{name: "shutdown", runs: map[string]fakeRun{"qsv": ok}, want: "gpu", wantErr: true,
			setup: func(f fixture, runs map[string]fakeRun) {
				gpu := fail
				gpu.before = f.m.BeginShutdown
				runs["gpu"] = gpu
			}},
		{name: "not on this machine", runs: map[string]fakeRun{"qsv": ok}, want: "qsv",
			setup: func(f fixture, _ map[string]fakeRun) { f.m.hwDecode = false }},
		{name: "codec not listed", runs: map[string]fakeRun{"qsv": ok}, want: "qsv",
			setup: func(f fixture, _ map[string]fakeRun) { f.s.video.codec = "vp9" }},
		{name: "rotated source", runs: map[string]fakeRun{"qsv": ok}, want: "qsv",
			setup: func(f fixture, _ map[string]fakeRun) { f.s.video.transformed = true }},
		{name: "hardware off in /settings", runs: map[string]fakeRun{"x264": ok}, want: "x264",
			setup: func(f fixture, _ map[string]fakeRun) { f.s.tc.hwEnabled = false }},
		{name: "already off", runs: map[string]fakeRun{"qsv": ok}, want: "qsv", off: true,
			setup: func(f fixture, _ map[string]fakeRun) { f.s.hwDecodeOff.Store(true) }},
		{name: "past the end of the video", runs: map[string]fakeRun{"qsv": noVideo}, want: "qsv",
			setup: func(f fixture, _ map[string]fakeRun) { f.s.videoEnd = 0.5 }},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			logs := captureLogs(t)
			m := newTestHLSManager(t)
			m.selfBase = "http://127.0.0.1:11470"
			m.enc = hwEncoder{codec: "h264_qsv", isHW: true}
			m.cfg.HWDecodeCodecs = []string{"h264"}
			m.hwDecode = true
			s := injectSession(t, m, "gpu")
			s.mediaURL = m.selfBase + testSelfPath
			s.tc = m.effectiveSessionConfig(sessionOverrides{})
			s.hasVideo = true
			s.srcWidth, s.srcHeight = 1920, 1080
			s.video = videoFormat{codec: "h264", pixFmt: "yuv420p"}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			var input string
			if c.setup != nil {
				c.setup(fixture{m, s, cancel, &input}, c.runs)
			}
			var attempts []string
			m.runFFmpeg = func(_ context.Context, args []string, stderr io.Writer) error {
				input = args[slices.Index(args, "-i")+1]
				kind := "x264"
				if slices.Contains(args, "h264_qsv") {
					kind = "qsv"
				}
				if slices.Contains(args, "-hwaccel") {
					kind = "gpu"
				}
				attempts = append(attempts, kind)
				r := c.runs[kind]
				if r.before != nil {
					r.before()
				}
				_, _ = io.WriteString(stderr, r.stderr)
				if err := os.WriteFile(args[len(args)-1], r.out, 0o600); err != nil {
					t.Error(err)
				}
				return r.err
			}

			p, err := m.transcodeSegment(ctx, s, 0, segMuxed, 0, segLive)
			if (err != nil) != c.wantErr {
				t.Fatalf("err = %v, want an error: %v", err, c.wantErr)
			}
			if err == nil && !dirExists(p) {
				t.Errorf("served path %q does not exist", p)
			}
			if got := strings.Join(attempts, " "); got != c.want {
				t.Errorf("attempts = %q, want %q", got, c.want)
			}
			if got := s.hwDecodeOff.Load(); got != c.off {
				t.Errorf("hardware decode off = %v, want %v", got, c.off)
			}
			warned := strings.Contains(logs.String(), "hardware decode failed")
			if warned != (c.log != "") || !strings.Contains(logs.String(), c.log) {
				t.Errorf("log should have %q:\n%s", c.log, logs)
			}
		})
	}
}

// TestHLSPersistVideoFormat: what decides hardware decode survives a restart,
// and stays out of session.json without the option: an engine from before
// the field existed deletes a session that has it.
func TestHLSPersistVideoFormat(t *testing.T) {
	format := videoFormat{codec: "hevc", pixFmt: "yuv420p10le", transformed: true}
	for _, codecs := range [][]string{nil, {"hevc"}} {
		t.Run(fmt.Sprintf("codecs=%v", codecs), func(t *testing.T) {
			work := t.TempDir()
			cfg := HLSConfig{HWDecodeCodecs: codecs}
			m1 := newTestPersistManager(t, work, cfg, nil)
			dir := seedPersistedSessionWith(t, m1, "gpu", time.Now(), func(s *hlsSession) { s.video = format })
			data, err := os.ReadFile(filepath.Join(dir, sessionFileName))
			if err != nil {
				t.Fatal(err)
			}
			if got := strings.Contains(string(data), "pixFmt"); got != (codecs != nil) {
				t.Errorf("video in session.json: %v, want %v: %s", got, codecs != nil, data)
			}
			m1.CloseHLS()

			// The option changing doesn't discard the session.
			for _, next := range [][]string{codecs, {"h264"}, nil} {
				m2 := newTestPersistManager(t, work, HLSConfig{HWDecodeCodecs: next}, nil)
				m2.mu.Lock()
				s := m2.sessions["gpu"]
				m2.mu.Unlock()
				if s == nil {
					t.Fatalf("codecs %v: session discarded", next)
				}
				want := videoFormat{}
				if codecs != nil {
					want = format
				}
				if s.video != want {
					t.Errorf("codecs %v: restored video = %+v, want %+v", next, s.video, want)
				}
				m2.CloseHLS()
			}
		})
	}
}

func TestFirstLine(t *testing.T) {
	long := strings.Repeat("x", 2*firstLineLimit)
	cases := []struct {
		writes []string
		want   string
	}{
		{nil, ""},
		{[]string{"\n \r\n"}, ""},
		{[]string{"\n", "one", " two\r\nthree\n", "four"}, "one two"},
		{[]string{"no newline"}, "no newline"},
		{[]string{long, "y"}, long[:firstLineLimit]},
		{[]string{long[:firstLineLimit-1], "yz"}, long[:firstLineLimit-1] + "y"},
	}
	for _, c := range cases {
		var l firstLine
		for _, w := range c.writes {
			if n, err := l.Write([]byte(w)); n != len(w) || err != nil {
				t.Errorf("Write = %d, %v; want %d", n, err, len(w))
			}
		}
		if got := l.String(); got != c.want {
			t.Errorf("%.40q: first line = %.40q, want %.40q", c.writes, got, c.want)
		}
	}
}

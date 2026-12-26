// SPDX-FileCopyrightText: 2026 The rivulet-engine Authors
//
// SPDX-License-Identifier: MIT

package media

import (
	"context"
	"math"
	"strings"
	"testing"
)

func seamlessManager(preroll bool) *hlsManager {
	cfg := DefaultHLSConfig()
	cfg.SeamlessAudio = true
	if !preroll {
		cfg.SeekPreroll = SeekPrerollNone
	}
	return &hlsManager{cfg: cfg.normalize(1), seamless: true}
}

// TestCutAudioJoins: over a film, each segment's first frame is the one
// after the previous segment's last, wherever the encoder was started, and
// the kept packets land where their frames are on the timeline.
func TestCutAudioJoins(t *testing.T) {
	next := int64(0)
	for n := range 3000 {
		start := float64(n) * segDur
		c := cutAudio(start, segDur)
		first := (c.from + c.keep) / aacFrame
		if first != next {
			t.Fatalf("segment %d starts at frame %d, want %d", n, first, next)
		}
		next = (c.from + c.keepEnd) / aacFrame
		if got := next - first; got != 187 && got != 188 {
			t.Fatalf("segment %d keeps %d frames", n, got)
		}
		// Every kept frame is encoded between its neighbours.
		if c.samples < c.keepEnd+aacFrame {
			t.Fatalf("segment %d: %d samples fed, too few for a frame after %d", n, c.samples, c.keepEnd)
		}
		if c.from%aacFrame != 0 || c.keep%aacFrame != 0 || c.keepEnd%aacFrame != 0 {
			t.Fatalf("segment %d is off the frame row: %+v", n, c)
		}
		// Shifted, the first kept packet starts inside the segment, less than
		// a frame after its start, where its frame is on the timeline.
		at := c.keep - c.shift
		if at < 0 || at >= aacFrame {
			t.Fatalf("segment %d: first frame %d samples into the segment", n, at)
		}
		if at+int64(start*seamlessRate) != first*aacFrame {
			t.Fatalf("segment %d: frame %d placed at sample %d", n, first, at+int64(start*seamlessRate))
		}
	}
}

// TestInputSeekMilliseconds: whatever the pre-roll, the input is opened on
// a whole millisecond, so the samples skipped are counted from where ftoa
// tells ffmpeg to seek.
func TestInputSeekMilliseconds(t *testing.T) {
	for _, preRoll := range []float64{0, 0.0333, 2.5, 3.0005, 10, 30} {
		for n := range 2000 {
			start := float64(n) * segDur
			c := cutAudio(start, segDur)
			usual, _ := hybridSeek(start, preRoll)
			got := c.inputSeek(usual)
			if ms := got * 1000; math.Abs(ms-math.Round(ms)) > 1e-6 {
				t.Fatalf("pre-roll %v, segment %d: seeks to %v", preRoll, n, got)
			}
			if got > usual || int64(math.Round(got*seamlessRate)) > c.from {
				t.Fatalf("pre-roll %v, segment %d: seeks to %v, after %v or sample %d", preRoll, n, got, usual, c.from)
			}
		}
	}
}

func TestCutAudioEnds(t *testing.T) {
	// The start of the film has no frames before it: only the lead-in goes.
	if c := cutAudio(0, segDur); c.from != 0 || c.keep != 0 || c.shift != 0 || c.inputSeek(0) != 0 {
		t.Errorf("first segment: %+v", c)
	}
	// A short last segment still ends where the source does, to the frame…
	if c := cutAudio(40, 2.5); c.keepEnd-c.keep != 118*aacFrame {
		t.Errorf("last segment of 2.5 s keeps %d frames, want 118", (c.keepEnd-c.keep)/aacFrame)
	}
	// …and one shorter than a frame isn't left without audio.
	if c := cutAudio(40, 0.001); c.keepEnd-c.keep != aacFrame {
		t.Errorf("last segment of 1 ms keeps %d samples, want one frame", c.keepEnd-c.keep)
	}
}

func TestBuildSegmentArgsSeamless(t *testing.T) {
	const (
		head = "-hide_banner -loglevel error -y -fflags +genpts -analyzeduration 2000000 -probesize 2000000 "
		x264 = "-c:v libx264 -preset veryfast -crf 23 -profile:v high -sc_threshold 0 " +
			"-g 120 -keyint_min 120 -b:v 8M -maxrate 8M -bufsize 16M "
		aac  = "-c:a aac -ac 2 -b:a 192k "
		tail = "-output_ts_offset 28.000 -muxdelay 0 -mpegts_copyts 1 -f mpegts out.ts"
		src  = "-protocol_whitelist http,tcp -i http://127.0.0.1:11470/src "
	)
	// Segment 7 starts at 28 s, sample 1344000: its first frame is 1313,
	// fed from frame 1305 at 27.84 s.
	snap := func(offset string) string {
		return "-af asetpts='st(0,PTS+NB_SAMPLES+(" + offset + ")*SR);" +
			"st(1,round(ld(0)/NB_SAMPLES)*NB_SAMPLES-ld(0));" +
			"round(PTS+ld(1)*gt(mod(NB_SAMPLES*1000,SR),0)*gt(NB_SAMPLES,SR/200)*lt(abs(ld(1)),SR/1000))'," +
			"aresample=48000:async=1:min_comp=0.00001:first_pts=0,"
	}
	const bsf = "-bsf:a noise=drop='lt(pts,8192)+gte(pts,199680)',setts=ts=TS-7680 "
	cases := []struct {
		name       string
		preroll    bool
		kind       segKind
		audioStart float64
		want       string
	}{
		{"audio, no pre-roll", false, segAudioOnly, 0, head + "-noaccurate_seek -ss 27.840 " + src + "-map 0:a:0 -vn " + aac +
			snap("27.840000") + "atrim=start_sample=0,apad=whole_len=200704,atrim=end_sample=200704,asetpts=N+0 " + bsf + tail},
		{"audio, full pre-roll, late track", true, segAudioOnly, 0.065, head + "-noaccurate_seek -ss 18.000 " + src + "-map 0:a:0 -vn " + aac +
			snap("17.935000") + "atrim=start_sample=472320,apad=whole_len=200704,atrim=end_sample=200704,asetpts=N+0 " + bsf + tail},
		{"muxed, no pre-roll", false, segMuxed, 0, head + "-noaccurate_seek -ss 27.840 " + src + "-ss 0.160 -map 0:v:0? -map 0:a:0? " +
			"-vf trim=start=0:end=4.160000,format=yuv420p " + x264 + aac +
			snap("27.840000") + "atrim=start_sample=0,apad=whole_len=200704,atrim=end_sample=200704,asetpts=N+7680 " + bsf + "-sn " + tail},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			m := seamlessManager(c.preroll)
			pre := m.segPreRollPlan(false, true)
			j := testSegmentJob(m, 7, c.kind)
			j.audioStart = c.audioStart
			got := strings.Join(m.buildSegmentArgs(j, hwEncoder{codec: "libx264"}, pre.first, "out.ts"), " ")
			if got != c.want {
				t.Errorf("argv:\n got %s\nwant %s", got, c.want)
			}
		})
	}

	// Video-only segments have no audio to join: nothing changes for them.
	on, off := seamlessManager(true), &hlsManager{cfg: DefaultHLSConfig().normalize(1)}
	enc := hwEncoder{codec: "libx264"}
	a := strings.Join(on.buildSegmentArgs(testSegmentJob(on, 7, segVideoOnly), enc, fullPreRoll, "out.ts"), " ")
	b := strings.Join(off.buildSegmentArgs(testSegmentJob(off, 7, segVideoOnly), enc, fullPreRoll, "out.ts"), " ")
	if a != b {
		t.Errorf("video-only argv changed:\n got %s\nwant %s", a, b)
	}
}

// TestBuildSegmentArgsSeamlessEncoders: whichever encoder runs, and with or
// without a video filter of its own, the picture still ends with the
// segment, once.
func TestBuildSegmentArgsSeamlessEncoders(t *testing.T) {
	m := seamlessManager(false)
	for _, codec := range []string{"libx264", "h264_qsv", "h264_nvenc", "h264_vaapi", "h264_videotoolbox", "h264_v4l2m2m"} {
		for _, deep := range []bool{false, true} {
			j := testSegmentJob(m, 7, segMuxed)
			j.highBitDepth = deep
			args := m.buildSegmentArgs(j, hwEncoder{codec: codec}, 0, "out.ts")
			joined := strings.Join(args, " ")
			if strings.Count(joined, "-vf ") != 1 || strings.Count(joined, "-vf trim=start=0:end=4.160000") != 1 {
				t.Errorf("%s (deep %v): want one -vf, starting with the trim: %s", codec, deep, joined)
			}
		}
	}
}

func TestOutputFingerprintSeamless(t *testing.T) {
	off := &hlsManager{cfg: DefaultHLSConfig().normalize(1)}
	on := seamlessManager(true)
	tc := off.effectiveSessionConfig(sessionOverrides{})
	plan := off.segPreRollPlan(false, true)
	if a, b := on.outputFingerprint(tc, plan), off.outputFingerprint(tc, plan); a != b+" audio=seamless" {
		t.Errorf("fingerprint = %q, want %q and the option", a, b)
	}
}

// TestSnapFramesFirstSegment: the first segment opens the input at its
// start, and a track that starts late is counted from below 0 there.
func TestSnapFramesFirstSegment(t *testing.T) {
	m := seamlessManager(false)
	j := testSegmentJob(m, 0, segAudioOnly)
	j.audioStart = 0.065
	args := strings.Join(m.buildSegmentArgs(j, hwEncoder{codec: "libx264"}, 0, "out.ts"), " ")
	if strings.Contains(args, "-noaccurate_seek") || !strings.Contains(args, "NB_SAMPLES+(-0.065000)*SR") {
		t.Errorf("argv: %s", args)
	}
}

// TestTrackStart: a track's start is counted from the media's, and anything
// ffprobe doesn't know leaves it at 0.
func TestTrackStart(t *testing.T) {
	cases := []struct {
		stream, format string
		want           float64
	}{
		{"0.000000", "0.000000", 0},
		{"0.065000", "0.000000", 0.065},
		{"-0.021000", "-0.021000", 0},
		{"1.500000", "1.400000", 0.1},
		{"N/A", "0.000000", 0},
		{"0.065000", "", 0},
		{"nan", "0", 0},
		{"inf", "0", 0},
	}
	for _, c := range cases {
		if got := trackStart(c.stream, c.format); math.Abs(got-c.want) > 1e-9 {
			t.Errorf("trackStart(%q, %q) = %v, want %v", c.stream, c.format, got, c.want)
		}
	}
	res := parseProbeOutput([]byte(`{"format":{"start_time":"0.000000","format_name":"matroska,webm"},"streams":[` +
		`{"index":0,"codec_type":"video","start_time":"0.000000"},` +
		`{"index":1,"codec_type":"audio","start_time":"0.000000"},` +
		`{"index":2,"codec_type":"audio","start_time":"0.065000"}]}`))
	if len(res.audioStreams) != 2 || res.audioStreams[0].StartTime != 0 || res.audioStreams[1].StartTime != 0.065 {
		t.Errorf("audio streams: %+v", res.audioStreams)
	}
}

func TestResolveSeamlessAudio(t *testing.T) {
	const (
		noise = "Bit stream filter noise\nnoise AVOptions:\n  -amount            <string>     ...VA...B..\n" +
			"  -drop              <string>     ...VA...B..\n  -dropamount        <int>        ...VA...B..\n"
		noDrop = "Bit stream filter noise\nnoise AVOptions:\n  -amount            <int>        ...VA...B..\n" +
			"  -dropamount        <int>        ...VA...B..\n"
		setts = "Bit stream filter setts\nsetts_bsf AVOptions:\n  -ts                <string>     ...VAS..B..\n"
	)
	cases := []struct {
		name         string
		requested    bool
		noise, setts string
		err          error
		want         bool
	}{
		{"supported", true, noise, setts, nil, true},
		{"not requested", false, noise, setts, nil, false},
		{"noise can't drop by expression", true, noDrop, setts, nil, false},
		{"no setts", true, noise, "Unknown bit stream filter 'setts'.\n", nil, false},
		// Not an answer: the persisted sessions must survive it.
		{"couldn't ask", true, "", "", context.DeadlineExceeded, true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			asked := false
			got := resolveSeamlessAudio(c.requested, func(name string) (string, error) {
				asked = true
				return map[string]string{"noise": c.noise, "setts": c.setts}[name], c.err
			})
			if got != c.want {
				t.Errorf("got %v, want %v", got, c.want)
			}
			if asked != c.requested {
				t.Errorf("ffmpeg asked: %v, want %v", asked, c.requested)
			}
		})
	}
}

// TestSeamlessUnsupported: with an ffmpeg that can't do it, the option
// changes neither the segments nor the fingerprint they are kept under.
func TestSeamlessUnsupported(t *testing.T) {
	cfg := DefaultHLSConfig()
	off := &hlsManager{cfg: cfg.normalize(1)}
	cfg.SeamlessAudio = true
	on := &hlsManager{cfg: cfg.normalize(1)}
	enc := hwEncoder{codec: "libx264"}
	for _, kind := range []segKind{segMuxed, segAudioOnly} {
		a := strings.Join(on.buildSegmentArgs(testSegmentJob(on, 7, kind), enc, 0, "out.ts"), " ")
		b := strings.Join(off.buildSegmentArgs(testSegmentJob(off, 7, kind), enc, 0, "out.ts"), " ")
		if a != b {
			t.Errorf("argv:\n got %s\nwant %s", a, b)
		}
	}
	tc, plan := off.effectiveSessionConfig(sessionOverrides{}), off.segPreRollPlan(false, true)
	if a, b := on.outputFingerprint(tc, plan), off.outputFingerprint(tc, plan); a != b {
		t.Errorf("fingerprint = %q, want %q", a, b)
	}
}

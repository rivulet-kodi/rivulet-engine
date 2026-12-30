// SPDX-FileCopyrightText: 2026 The rivulet-engine Authors
//
// SPDX-License-Identifier: MIT

package media

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os/exec"
	"regexp"
	"slices"
	"strings"

	"github.com/rivulet-kodi/rivulet-engine/internal/logging"
)

// Hardware decode for HLS transcodes (HLSConfig.HWDecodeCodecs).
//
// By default the source is decoded, scaled and converted in software, and
// only the encode runs on the GPU. With the option on, segments of a source
// the GPU can decode stay in GPU memory from decoder to encoder. One path is
// implemented: on Windows, D3D11VA decode → hwmap to QSV → vpp_qsv (scaling
// and 10→8 bit) → h264_qsv. It decodes with D3D11VA and not with ffmpeg's
// QSV decoders because those return pictures a few frames off after a seek,
// and every segment starts with one.
//
// A segment whose hardware decode fails is transcoded as without the option,
// and the rest of its session is too (see transcodeSegment).

// HWDecodeCodecs lists the source video codecs, by ffprobe's codec_name,
// that HLSConfig.HWDecodeCodecs may name.
var HWDecodeCodecs = []string{"h264", "hevc", "av1", "vp9", "mpeg2video", "vc1", "wmv3"}

// ParseHWDecodeCodecs splits a comma-separated list of codec names into
// those in HWDecodeCodecs (without repeats) and the rest.
func ParseHWDecodeCodecs(list string) (codecs, unknown []string) {
	for _, name := range strings.Split(list, ",") {
		name = strings.ToLower(strings.TrimSpace(name))
		switch {
		case name == "" || slices.Contains(codecs, name):
		case slices.Contains(HWDecodeCodecs, name):
			codecs = append(codecs, name)
		default:
			unknown = append(unknown, name)
		}
	}
	return codecs, unknown
}

// videoFormat is what decides whether the GPU can decode a source's first
// video stream.
type videoFormat struct {
	codec  string // ffprobe codec_name
	pixFmt string // ffprobe pix_fmt
	// transformed is true when the container asks for the picture to be
	// rotated, flipped or cropped. ffmpeg does that with software filters
	// that it leaves out for GPU frames, without an error: the picture would
	// come out sideways.
	transformed bool
}

// hwDecodePixFmts are the pixel formats decoded on the GPU: 4:2:0 with 8 or
// 10 bits. D3D11VA decodes most others in software without saying so. The
// full-range yuvj420p is left to software, which converts it.
var hwDecodePixFmts = []string{"yuv420p", "nv12", "yuv420p10le", "p010le"}

// hwDecodable reports whether a source with format f may be decoded on the
// GPU when codecs are listed.
func (f videoFormat) hwDecodable(codecs []string) bool {
	return slices.Contains(codecs, f.codec) && slices.Contains(hwDecodePixFmts, f.pixFmt) && !f.transformed
}

// transformedBySideData reports whether a stream's side_data_list (ffprobe)
// has a display matrix or a crop. ffmpeg only reports a matrix that changes
// the picture.
func transformedBySideData(list []json.RawMessage) bool {
	for _, raw := range list {
		var sd struct {
			SideDataType string `json:"side_data_type"`
		}
		if json.Unmarshal(raw, &sd) == nil && (sd.SideDataType == "Display Matrix" || sd.SideDataType == "Frame Cropping") {
			return true
		}
	}
	return false
}

// d3d11vaInput are the input options that decode to D3D11 frames.
//
// The decoder's frames come from a pool of fixed size, and hwmap hands them
// on without a copy, so vpp_qsv and the encoder hold some while the decoder
// needs others as references. With the default pool, sources with many
// references (H.264 with 16, VP9, MPEG-2) ran out: ffmpeg then drops frames
// and may still exit 0. 8 more were enough for all of them.
var d3d11vaInput = []string{"-hwaccel", "d3d11va", "-hwaccel_output_format", "d3d11", "-extra_hw_frames", "16"}

// hwDecodeErrMarkers are ffmpeg log lines that mean the GPU failed to decode
// a frame, or had no room for it. ffmpeg drops the frame and can exit 0.
var hwDecodeErrMarkers = []string{
	"Static surface pool size exceeded",
	"get_buffer() failed",
	"hardware accelerator failed to decode picture",
	"HW accel ",             // AV1: "HW accel start frame fail." and the like
	"Failed to execute: 0x", // D3D11VA, submitting a frame
}

// gpuVideoFilter builds the -vf chain that takes D3D11 frames of srcW x srcH
// (the probed size) to h264_qsv. w, h, scaled and tm are as for
// buildVideoFilter, and seek is the output seek (seconds).
//
// vpp_qsv is always there, because its width checks the frame size: a crop of
// the left or top edge that is written in the bitstream itself isn't applied
// to GPU frames either, and shows only in their size. -9 isn't a valid width,
// so ffmpeg fails and the segment is decoded in software.
//
// vpp_qsv rounds timestamps to the source's frame rate. ffmpeg does that too,
// for the encoder, but after the output seek, which it applies at the end of
// the filters. Rounded before it, a frame can change sides, and one is
// repeated or lost where two segments join. So the frames before seek are
// dropped first, and seek is taken off the timestamps while they are rounded.
//
// scale_mode=low_power is the fixed-function scaler: as fast as the default
// one, and closer to the software scaler's picture.
//
// Tone mapping stays on the CPU: the GPU only scales, in 10 bits, and
// tonemapChain gets the frames at the output size.
func gpuVideoFilter(srcW, srcH, w, h int, scaled bool, seek float64, tm tonemapPlan) string {
	if !scaled {
		w, h = srcW, srcH
	}
	vpp := fmt.Sprintf("hwmap=derive_device=qsv,format=qsv,vpp_qsv=w='if(eq(iw,%d)*eq(ih,%d),%d,-9)':h=%d:scale_mode=low_power:format=",
		srcW, srcH, w, h)
	if tm.enabled() {
		tm.trimStart = 0
		vpp += "p010,hwdownload,format=p010le," + tonemapChain(tm, 0, 0, false) + ",format=yuv420p"
	} else {
		vpp += "nv12"
	}
	if seek <= 0 {
		return vpp
	}
	s := ftoa(seek)
	return "trim=start=" + s + ",setpts=round(PTS-" + s + "/TB)," + vpp +
		",settb=1/90000,setpts=round(PTS+" + s + "/TB)"
}

// gpuVideoEncodeArgs is videoEncodeArgs for D3D11 frames and h264_qsv. seek
// is as for gpuVideoFilter.
func gpuVideoEncodeArgs(j segmentJob, cfg HLSConfig, seek float64, tm tonemapPlan) []string {
	a := []string{"-vf", gpuVideoFilter(j.srcW, j.srcH, j.outW, j.outH, j.scaled, seek, tm)}
	a = append(a, videoEncodeArgs("h264_qsv", false, 0, 0, false, j.tc, cfg, tonemapPlan{})...)
	if tm.enabled() {
		a = append(a, tonemapOutputTags...)
	}
	return a
}

// ── startup check ─────────────────────────────────────────────────────────────

// hwDecodeRequiredFilters are the ffmpeg filters gpuVideoFilter needs.
var hwDecodeRequiredFilters = []string{"hwmap", "vpp_qsv", "hwdownload"}

// hwDecodeProbes are the questions resolveHWDecode asks ffmpeg.
type hwDecodeProbes struct {
	hwaccels func() string // `ffmpeg -hwaccels`
	filters  func() string // `ffmpeg -filters`
	verify   func() error  // one frame through the GPU filter chain
}

// resolveHWDecode reports whether the sources whose codec is listed in codecs
// are decoded on the GPU: whether there is a path for the encoder enc on goos
// and ffmpeg can run it. If not, it logs one warning. With no codecs listed
// it asks nothing.
func resolveHWDecode(codecs []string, enc hwEncoder, goos string, p hwDecodeProbes) bool {
	if len(codecs) == 0 {
		return false
	}
	off := func(why string, args ...any) bool {
		logging.For("media").Warn("hardware decode disabled: "+why, args...)
		return false
	}
	if goos != "windows" || enc.codec != "h264_qsv" {
		return off("only available on Windows with the h264_qsv encoder", "os", goos, "encoder", enc.codec)
	}
	if !slices.Contains(strings.Fields(p.hwaccels()), "d3d11va") {
		return off("ffmpeg lacks d3d11va")
	}
	filters := p.filters()
	var missing []string
	for _, f := range hwDecodeRequiredFilters {
		if !hasFilter(filters, f) {
			missing = append(missing, f)
		}
	}
	if len(missing) > 0 {
		return off("ffmpeg lacks required filters", "missing", strings.Join(missing, ","))
	}
	if err := p.verify(); err != nil {
		return off("the GPU filter chain failed", "err", err)
	}
	logging.For("media").Info("hardware decode enabled for HLS transcodes", "codecs", strings.Join(codecs, ","))
	return true
}

// ffmpegHWDecodeProbes asks the ffmpeg on PATH.
var ffmpegHWDecodeProbes = hwDecodeProbes{
	hwaccels: func() string {
		ctx, cancel := context.WithTimeout(context.Background(), ffmpegDetectTimeout)
		defer cancel()
		out, _ := exec.CommandContext(ctx, "ffmpeg", "-hide_banner", "-hwaccels").Output()
		return string(out)
	},
	filters: filtersList,
	verify:  verifyGPUFilters,
}

// verifyGPUFilters runs one synthetic 10-bit frame, uploaded to a D3D11
// texture in place of a decoded one, through the GPU filter chain and
// h264_qsv.
func verifyGPUFilters() error {
	ctx, cancel := context.WithTimeout(context.Background(), ffmpegDetectTimeout)
	defer cancel()
	cmd := exec.CommandContext(ctx, "ffmpeg", "-hide_banner", "-loglevel", "error",
		"-init_hw_device", "d3d11va=d", "-filter_hw_device", "d",
		"-f", "lavfi", "-i", "testsrc2=size=64x64:rate=1:duration=1",
		"-frames:v", "1", "-an",
		"-vf", "format=p010le,hwupload,"+gpuVideoFilter(64, 64, 0, 0, false, 0, tonemapPlan{}),
		"-c:v", "h264_qsv", "-f", "null", "-")
	var line firstLine
	cmd.Stderr = &line
	if err := cmd.Run(); err != nil {
		return line.explain(err)
	}
	return nil
}

// ── ffmpeg's first error line ─────────────────────────────────────────────────

// firstLineLimit bounds how much of the line firstLine keeps.
const firstLineLimit = 300

// firstLine is an io.Writer that keeps the first non-empty line written to
// it, up to firstLineLimit bytes, and discards the rest.
type firstLine struct {
	buf  []byte
	done bool
}

func (l *firstLine) Write(p []byte) (int, error) {
	n := len(p)
	for !l.done && len(p) > 0 {
		line, rest, ended := bytes.Cut(p, []byte("\n"))
		l.buf = append(l.buf, line[:min(len(line), firstLineLimit-len(l.buf))]...)
		if len(l.buf) == firstLineLimit {
			ended = true
		}
		if ended && len(bytes.TrimSpace(l.buf)) == 0 {
			l.buf = l.buf[:0]
		} else {
			l.done = ended
		}
		p = rest
	}
	return n, nil
}

func (l *firstLine) String() string { return strings.TrimSpace(string(l.buf)) }

// urlRe matches a URL in an ffmpeg log line, up to where the line was cut.
var urlRe = regexp.MustCompile(`[a-z]+://\S*`)

// explain returns err with the line, if there is one, without its URLs: they
// can hold a token.
func (l *firstLine) explain(err error) error {
	if s := l.String(); s != "" {
		return fmt.Errorf("%w: %s", err, urlRe.ReplaceAllString(s, "<url>"))
	}
	return err
}

// SPDX-FileCopyrightText: 2026 The rivulet-engine Authors
//
// SPDX-License-Identifier: MIT

package media

import (
	"context"
	"fmt"
	"math"
	"os/exec"
	"slices"
	"strconv"
	"strings"

	"github.com/rivulet-kodi/rivulet-engine/internal/logging"
)

// Seamless audio (HLSConfig.SeamlessAudio).
//
// Every segment is a separate ffmpeg run, so every segment's audio is a
// separate AAC encode. An AAC encoder starts with a frame of lead-in, and a
// frame only decodes to what went in together with the frames either side of
// it. Encoded as 4 s apart from its neighbours, a segment therefore opens
// with a frame of lead-in that a player lays over the end of the segment
// before, and holds 189 frames (4.032 s) where 187.5 fit: a click or a
// short drop-out at every join.
//
// With the option on, all segments of a rendition cut one common row of
// frames instead. Frame i covers samples [1024i, 1024(i+1)) of the
// timeline, and a segment carries the frames that start in it: 187 or 188.
// Its encoder is fed the source from a few frames before the first to one
// frame after the last, so that each frame it keeps is encoded between its
// real neighbours; the lead-in and the extra frames are dropped from the
// output (a bitstream filter, so nothing is encoded twice), and the rest
// gets its place on the timeline. Joined, the segments decode like one
// encode of the whole track, as far as the source's timestamps allow (see
// snapFrames).

const (
	// aacFrame is the samples in an AAC frame, and in the encoder's lead-in.
	aacFrame = 1024
	// seamlessRate is the output sample rate of seamless audio: the frame
	// row needs one rate for the session, known without asking the source.
	seamlessRate = 48000
	// audioLeadFrames is how many frames ahead of a segment's first the
	// encoder starts, for its window and rate control to settle: with 4, the
	// first frame kept can still be coded more coarsely than its neighbours.
	audioLeadFrames = 8
)

// audioCut is one segment's share of the frame row, in samples.
type audioCut struct {
	from    int64 // first sample fed to the encoder (a multiple of aacFrame)
	samples int64 // how many it is fed
	// The encoder's packets kept, by timestamp: [keep, keepEnd), counted
	// from from. The lead-in is packet -aacFrame.
	keep, keepEnd int64
	// shift is how far the fed audio starts before the segment does:
	// subtracted from the packets' timestamps.
	shift int64
}

// firstFrame returns the first frame of the row that starts at or after
// sample.
func firstFrame(sample int64) int64 { return (sample + aacFrame - 1) / aacFrame }

// cutAudio returns the cut for the segment [start, start+dur) (seconds).
func cutAudio(start, dur float64) audioCut {
	at := int64(math.Round(start * seamlessRate))
	first := firstFrame(at)
	end := max(first+1, firstFrame(int64(math.Round((start+dur)*seamlessRate))))
	lead := min(first, audioLeadFrames)
	from := (first - lead) * aacFrame
	return audioCut{
		from:    from,
		samples: (end - first + lead + 1) * aacFrame,
		keep:    lead * aacFrame,
		keepEnd: (lead + end - first) * aacFrame,
		shift:   at - from,
	}
}

// inputSeek returns where to seek the input for the cut, given the seek the
// segment would use otherwise: no later than the audio it needs, and on a
// whole millisecond, which is what ftoa passes on and what containers with
// millisecond timestamps (Matroska) can place exactly.
func (c audioCut) inputSeek(otherwise float64) float64 {
	ms := min(math.Floor(otherwise*1000+1e-6), float64(c.from*1000/seamlessRate))
	return ms / 1000
}

// filter returns the audio filter that feeds the encoder the cut from an
// input opened at inputSeek without cutting into frames (-noaccurate_seek),
// with timestamps from base (seconds): the output seek, which drops
// everything before it. trackStart is audioStream.StartTime. first_pts
// discards what the input has before inputSeek, and min_comp makes aresample
// honour a first timestamp less than 1 ms late, which it ignores by
// default. The timestamps (in samples, aresample's time base) come last, so
// that padding alone (the audio track has ended) gets them too.
func (c audioCut) filter(inputSeek, base, trackStart float64) string {
	skip := c.from - int64(math.Round(inputSeek*seamlessRate))
	return fmt.Sprintf("%s,aresample=%d:async=1:min_comp=0.00001:first_pts=0,atrim=start_sample=%d,apad=whole_len=%d,atrim=end_sample=%d,asetpts=N+%d",
		snapFrames(inputSeek-trackStart), seamlessRate, skip, c.samples, c.samples, int64(math.Round(base*seamlessRate)))
}

// snapFrames returns the filter that undoes a container's rounding of the
// audio's timestamps. Matroska keeps whole milliseconds, but an AAC frame
// lasts 21.33: a run of ffmpeg places all its audio by the first packets it
// reads, so two segments could disagree by up to a millisecond.
//
// In a track without gaps every source frame ends on a multiple of the
// frame size, counted from the start of the track; offset is where the
// input's timestamp 0 is on that count, in seconds. A frame less than 1 ms
// off (the packet's rounding and the track start's) is moved onto it; one
// further off comes after a gap and is left alone. So are frames that last
// whole milliseconds (AC-3, E-AC-3, Opus), whose timestamps are exact, and
// those too short to tell which multiple is meant (TrueHD).
//
// This needs whole frames: one that an accurate input seek has cut into has
// the wrong size to go by.
func snapFrames(offset float64) string {
	return "asetpts='st(0,PTS+NB_SAMPLES+(" + strconv.FormatFloat(offset, 'f', 6, 64) + ")*SR);" +
		"st(1,round(ld(0)/NB_SAMPLES)*NB_SAMPLES-ld(0));" +
		"round(PTS+ld(1)*gt(mod(NB_SAMPLES*1000,SR),0)*gt(NB_SAMPLES,SR/200)*lt(abs(ld(1)),SR/1000))'"
}

// bitstreamFilter returns the filter that keeps the segment's own frames
// and puts them in their place. It goes by timestamp and not by count: when
// the source's audio format changes inside the segment, ffmpeg starts the
// audio filter over and feeds the encoder some of the segment twice.
func (c audioCut) bitstreamFilter() string {
	return fmt.Sprintf("noise=drop='lt(pts,%d)+gte(pts,%d)',setts=ts=TS-%d", c.keep, c.keepEnd, c.shift)
}

// resolveSeamlessAudio returns requested when ffmpeg has the bitstream
// filter options seamless audio needs, and false (today's audio) otherwise,
// logging one warning. help returns ffmpeg's description of a bitstream
// filter (normally bsfHelp), and isn't called when the option is off.
//
// Failing to ask (a busy machine's timeout) says nothing about ffmpeg, so
// the option stays on: turning it off for one run would discard every
// persisted session, and the next run would discard them again.
func resolveSeamlessAudio(requested bool, help func(name string) (string, error)) bool {
	if !requested {
		return false
	}
	var missing []string
	for _, o := range [][2]string{{"noise", "-drop"}, {"setts", "-ts"}} {
		out, err := help(o[0])
		if err != nil {
			logging.For("media").Warn("seamless HLS audio enabled, but ffmpeg could not be asked whether it supports it", "filter", o[0], "err", err)
			return true
		}
		if !slices.Contains(strings.Fields(out), o[1]) {
			missing = append(missing, o[0]+" "+o[1])
		}
	}
	if len(missing) > 0 {
		logging.For("media").Warn("seamless HLS audio disabled: ffmpeg lacks required bitstream filter options",
			"missing", strings.Join(missing, ","), "hint", "use a newer ffmpeg")
		return false
	}
	logging.For("media").Info("seamless HLS audio enabled")
	return true
}

// bsfHelp returns the stdout of `ffmpeg -hide_banner -h bsf=<name>`. ffmpeg
// exits 0 for a filter it doesn't have, so an error means it couldn't be
// asked.
func bsfHelp(name string) (string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), ffmpegDetectTimeout)
	defer cancel()
	out, err := exec.CommandContext(ctx, "ffmpeg", "-hide_banner", "-h", "bsf="+name).Output()
	return string(out), err
}

// cutVideo makes the video filter in args (videoEncodeArgs) start at 0 and
// stop at end seconds of input time. The start stands in for the accurate
// input seek, which would cut into audio frames; the end for the output's
// -t, which would cut the audio's extra frames too.
func cutVideo(args []string, end float64) []string {
	trim := "trim=start=0:end=" + strconv.FormatFloat(end, 'f', 6, 64)
	if i := slices.Index(args, "-vf"); i >= 0 {
		args[i+1] = trim + "," + args[i+1]
		return args
	}
	return append([]string{"-vf", trim}, args...)
}

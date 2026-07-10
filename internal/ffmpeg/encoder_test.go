package ffmpeg

import (
	"slices"
	"strings"
	"testing"

	"github.com/ctrlaltcloud008-hub/prj-apex-transcode-worker-service/internal/models"
)

func argValue(args []string, flag string) (string, bool) {
	for i, a := range args {
		if a == flag && i+1 < len(args) {
			return args[i+1], true
		}
	}
	return "", false
}

func TestBuildArgsSDR(t *testing.T) {
	spec := &models.RenditionSpec{Name: "1080p", Width: 1920, Height: 1080, TargetBitrateKbps: 6000, Codec: "h264"}
	args := buildArgs(t.TempDir(), spec, 6)

	if v, _ := argValue(args, "-c:v"); v != "libx264" {
		t.Errorf("codec = %q, want libx264", v)
	}

	// Capped CRF: crf + maxrate/bufsize, never -b:v (contradictory rate control).
	if slices.Contains(args, "-b:v") {
		t.Error("args must not contain -b:v alongside -crf")
	}
	if v, ok := argValue(args, "-maxrate"); !ok || v != "6000k" {
		t.Errorf("maxrate = %q, want 6000k", v)
	}
	if v, ok := argValue(args, "-bufsize"); !ok || v != "12000k" {
		t.Errorf("bufsize = %q, want 12000k", v)
	}

	// Keyframe alignment: forced keyframes at segment boundaries, scene-cut off.
	if v, ok := argValue(args, "-force_key_frames"); !ok || v != "expr:gte(t,n_forced*6)" {
		t.Errorf("force_key_frames = %q, want expr:gte(t,n_forced*6)", v)
	}
	if v, ok := argValue(args, "-sc_threshold"); !ok || v != "0" {
		t.Errorf("sc_threshold = %q, want 0", v)
	}
}

func TestBuildArgsHDR(t *testing.T) {
	spec := &models.RenditionSpec{Name: "4k-hdr", Width: 3840, Height: 2160, TargetBitrateKbps: 20000, Codec: "h265", IsHDR: true}
	args := buildArgs(t.TempDir(), spec, 6)

	if v, _ := argValue(args, "-c:v"); v != "libx265" {
		t.Errorf("codec = %q, want libx265", v)
	}
	if v, _ := argValue(args, "-pix_fmt"); v != "yuv420p10le" {
		t.Errorf("pix_fmt = %q, want yuv420p10le (10-bit is required for HDR10)", v)
	}
	if v, _ := argValue(args, "-profile:v"); v != "main10" {
		t.Errorf("profile = %q, want main10", v)
	}

	x265, ok := argValue(args, "-x265-params")
	if !ok {
		t.Fatal("missing -x265-params for HDR rendition")
	}
	for _, want := range []string{"hdr10=1", "transfer=smpte2084", "colorprim=bt2020", "scenecut=0"} {
		if !strings.Contains(x265, want) {
			t.Errorf("x265-params %q missing %q", x265, want)
		}
	}

	if v, ok := argValue(args, "-force_key_frames"); !ok || v != "expr:gte(t,n_forced*6)" {
		t.Errorf("force_key_frames = %q, want expr:gte(t,n_forced*6)", v)
	}
	if slices.Contains(args, "-b:v") {
		t.Error("args must not contain -b:v alongside -crf")
	}
}

func TestBuildArgsHLSOutput(t *testing.T) {
	spec := &models.RenditionSpec{Name: "360p", Width: 640, Height: 360, TargetBitrateKbps: 800, Codec: "h264"}
	args := buildArgs(t.TempDir(), spec, 6)

	if v, _ := argValue(args, "-f"); v != "hls" {
		t.Errorf("format = %q, want hls", v)
	}
	if v, _ := argValue(args, "-hls_segment_type"); v != "fmp4" {
		t.Errorf("segment type = %q, want fmp4", v)
	}
	if v, _ := argValue(args, "-hls_time"); v != "6" {
		t.Errorf("hls_time = %q, want 6", v)
	}
}

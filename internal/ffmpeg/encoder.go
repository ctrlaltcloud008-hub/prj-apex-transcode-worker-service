package ffmpeg

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os/exec"
	"path/filepath"
	"strings"

	"github.com/ctrlaltcloud008-hub/prj-apex-transcode-worker-service/internal/models"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Encode streams the GCS source into FFmpeg and writes HLS fMP4 segments to tmpDir.
// On context cancellation (spot preemption) returns ctx.Err().
// Returns gRPC Unavailable if the ffmpeg binary is missing (transient — pod misconfiguration).
// Returns gRPC InvalidArgument if the source video is permanently unprocessable.
func Encode(
	ctx context.Context,
	ffmpegPath string,
	src io.Reader,
	tmpDir string,
	spec *models.RenditionSpec,
	segmentDuration int,
) error {
	args := buildArgs(tmpDir, spec, segmentDuration)

	cmd := exec.CommandContext(ctx, ffmpegPath, args...)
	cmd.Stdin = src

	var stderrBuf bytes.Buffer
	cmd.Stderr = &stderrBuf

	if err := cmd.Run(); err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}

		if errors.Is(err, exec.ErrNotFound) {
			return status.Errorf(codes.Unavailable, "ffmpeg binary not found: %v", err)
		}

		stderrStr := strings.TrimSpace(stderrBuf.String())
		if isPermanentError(stderrStr) {
			return status.Errorf(codes.InvalidArgument, "ffmpeg permanent failure: %s", stderrStr)
		}

		return fmt.Errorf("ffmpeg exited non-zero: %w: %s", err, stderrStr)
	}

	return nil
}

func buildArgs(tmpDir string, spec *models.RenditionSpec, segmentDuration int) []string {
	manifestPath := filepath.Join(tmpDir, "rendition.m3u8")
	segmentPattern := filepath.Join(tmpDir, "seg_%04d.m4s")

	args := []string{
		"-hide_banner",
		"-loglevel", "warning",
		"-i", "pipe:0",
	}

	// Rate control: capped CRF. CRF sets perceptual quality, maxrate/bufsize
	// cap the output near the ladder's target so manifest BANDWIDTH attributes
	// stay honest. (CRF and -b:v together are contradictory — never combine.)
	maxrate := fmt.Sprintf("%dk", spec.TargetBitrateKbps)
	bufsize := fmt.Sprintf("%dk", 2*spec.TargetBitrateKbps)

	if spec.IsHDR {
		args = append(args,
			"-c:v", "libx265",
			"-preset", "medium",
			"-crf", "22",
			"-maxrate", maxrate,
			"-bufsize", bufsize,
			// Real HDR10 output requires 10-bit main10, not just container color tags.
			"-pix_fmt", "yuv420p10le",
			"-profile:v", "main10",
			// scenecut=0 keeps keyframes only at forced (segment-aligned) points.
			"-x265-params", "hdr10=1:repeat-headers=1:colorprim=bt2020:transfer=smpte2084:colormatrix=bt2020nc:scenecut=0",
			"-colorspace", "bt2020nc",
			"-color_primaries", "bt2020",
			"-color_trc", "smpte2084",
		)
	} else {
		args = append(args,
			"-c:v", "libx264",
			"-preset", "medium",
			"-crf", "22",
			"-maxrate", maxrate,
			"-bufsize", bufsize,
			// Disable scene-cut keyframes so segment boundaries are the only IDRs.
			"-sc_threshold", "0",
		)
	}

	// Force keyframes exactly at segment boundaries. Every rendition uses the
	// same expression, so segments align across the whole ABR ladder — without
	// this, the HLS muxer cuts at drifting keyframes and rendition switching breaks.
	args = append(args,
		"-force_key_frames", fmt.Sprintf("expr:gte(t,n_forced*%d)", segmentDuration),
	)

	// Scale to target resolution, preserving aspect ratio with black bars.
	args = append(args,
		"-vf", fmt.Sprintf(
			"scale=%d:%d:force_original_aspect_ratio=decrease,pad=%d:%d:(ow-iw)/2:(oh-ih)/2",
			spec.Width, spec.Height, spec.Width, spec.Height,
		),
	)

	// Audio: AAC at 128 kbps with loudness normalization to -14 LUFS.
	// Sources without an audio stream are unaffected (the filter applies only
	// to audio streams that exist).
	args = append(args,
		"-c:a", "aac",
		"-b:a", "128k",
		"-af", "loudnorm=I=-14:LRA=7:TP=-2",
	)

	// HLS fMP4 (CMAF) output.
	args = append(args,
		"-f", "hls",
		"-hls_segment_type", "fmp4",
		"-hls_time", fmt.Sprintf("%d", segmentDuration),
		"-hls_flags", "independent_segments",
		"-hls_segment_filename", segmentPattern,
		"-hls_fmp4_init_filename", "init.mp4",
		manifestPath,
	)

	return args
}

func isPermanentError(stderr string) bool {
	permanent := []string{
		"invalid data found when processing input",
		"moov atom not found",
		"no such file or directory",
		"invalid argument",
		"decoder not found",
	}
	lower := strings.ToLower(stderr)
	for _, p := range permanent {
		if strings.Contains(lower, p) {
			return true
		}
	}
	return false
}

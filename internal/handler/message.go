package handler

import (
	"context"
	"encoding/json"
	"log/slog"

	"cloud.google.com/go/pubsub/v2"
	"github.com/ctrlaltcloud008-hub/prj-apex-core-modules/pkg/apperror"
	"github.com/ctrlaltcloud008-hub/prj-apex-core-modules/pkg/logger"
	pbclient "github.com/ctrlaltcloud008-hub/prj-apex-core-modules/pkg/pubsub"
	"github.com/ctrlaltcloud008-hub/prj-apex-transcode-worker-service/internal/models"
	"github.com/ctrlaltcloud008-hub/prj-apex-transcode-worker-service/internal/services"
)

// Handler dispatches transcode job messages. A semaphore (encodeSem) ensures
// only one FFmpeg encode runs at a time per pod, regardless of which subscription
// (priority or standard) delivered the message.
type Handler struct {
	logger    *logger.Logger
	worker    *services.Worker
	encodeSem chan struct{}
}

func NewHandler(log *logger.Logger, worker *services.Worker) *Handler {
	return &Handler{
		logger:    log,
		worker:    worker,
		encodeSem: make(chan struct{}, 1),
	}
}

// HandlePriorityMessage processes messages from the premium priority subscription.
func (h *Handler) HandlePriorityMessage(ctx context.Context, msg *pubsub.Message) {
	h.handleMessage(ctx, msg, "priority")
}

// HandleMessage processes messages from the standard subscription.
func (h *Handler) HandleMessage(ctx context.Context, msg *pubsub.Message) {
	h.handleMessage(ctx, msg, "standard")
}

func (h *Handler) handleMessage(ctx context.Context, msg *pubsub.Message, queue string) {
	ctx, span := pbclient.StartConsumerSpan(ctx, msg, "message.transcode_job.receive")
	defer span.End()

	log := h.logger.WithSpanContext(ctx)
	requestID := msg.ID

	var payload models.TranscodeJobRequestedPayload
	if err := json.Unmarshal(msg.Data, &payload); err != nil {
		// Malformed payloads never succeed on retry — ack and discard.
		log.Error(ctx, "message.parse_error", "failed to parse transcode.job.requested message; discarding",
			slog.String("request_id", requestID),
			slog.String("queue", queue),
			slog.String("error", err.Error()),
			slog.String("outcome", "failure"),
			slog.Bool("audit", true),
		)
		msg.Ack()
		return
	}

	// Acquire the per-pod encode semaphore. Blocks until the current encode
	// (if any) completes. Both the priority and standard handlers compete for
	// the same slot, with priority messages winning when their subscriber is active.
	select {
	case h.encodeSem <- struct{}{}:
	case <-ctx.Done():
		msg.Nack()
		return
	}
	defer func() { <-h.encodeSem }()

	err := h.worker.ProcessJob(ctx, requestID, &payload)
	if err != nil {
		errType := apperror.Classify(err)
		log.Error(ctx, "message.process_error", "failed to process transcode.job.requested",
			slog.String("request_id", requestID),
			slog.String("video_id", payload.VideoID),
			slog.String("rendition_name", payload.RenditionName),
			slog.Int64("attempt", payload.Attempt),
			slog.String("queue", queue),
			slog.String("error", err.Error()),
			slog.String("error_type", string(errType)),
			slog.String("outcome", "failure"),
			slog.Bool("audit", true),
		)
		// Only provably-permanent errors are acked; ambiguous errors retry so a
		// claimed job is never silently stranded in PROCESSING.
		if errType == apperror.Permanent {
			msg.Ack()
			return
		}
		msg.Nack()
		return
	}

	log.Info(ctx, "message.processed", "transcode.job.requested processed",
		slog.String("request_id", requestID),
		slog.String("video_id", payload.VideoID),
		slog.String("rendition_name", payload.RenditionName),
		slog.Int64("attempt", payload.Attempt),
		slog.String("queue", queue),
		slog.String("outcome", "success"),
		slog.Bool("audit", true),
	)
	msg.Ack()
}

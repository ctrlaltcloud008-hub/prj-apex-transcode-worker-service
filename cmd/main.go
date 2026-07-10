package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/ctrlaltcloud008-hub/prj-apex-core-modules/pkg/logger"
	"github.com/ctrlaltcloud008-hub/prj-apex-core-modules/pkg/otel"
	pbclient "github.com/ctrlaltcloud008-hub/prj-apex-core-modules/pkg/pubsub"
	"github.com/ctrlaltcloud008-hub/prj-apex-transcode-worker-service/internal/config"
	"github.com/ctrlaltcloud008-hub/prj-apex-transcode-worker-service/internal/gcs"
	"github.com/ctrlaltcloud008-hub/prj-apex-transcode-worker-service/internal/handler"
	"github.com/ctrlaltcloud008-hub/prj-apex-transcode-worker-service/internal/pubsub"
	"github.com/ctrlaltcloud008-hub/prj-apex-transcode-worker-service/internal/services"
	"github.com/ctrlaltcloud008-hub/prj-apex-transcode-worker-service/internal/spanner"
)

func main() {
	if err := run(); err != nil {
		log.Fatalf("Error: %v", err)
	}
}

func run() error {
	cfg, err := config.LoadWorkerConfig()
	if err != nil {
		return err
	}

	log := logger.New(cfg.Service(), cfg.Region(), cfg.AppEnv())

	log.Info(context.Background(), "service.startup", "transcode worker bootstrap started",
		slog.String("component", "bootstrap"),
		slog.String("http_addr", cfg.Port()),
		slog.String("project_id", cfg.ProjectID()),
		slog.String("spanner_database", cfg.SpannerDatabase()),
		slog.Bool("audit", false),
	)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	shutdown, err := otel.InitTracer(ctx, otel.TracerConfig{
		AppEnv:      cfg.AppEnv(),
		ServiceName: cfg.Service(),
		ProjectID:   cfg.ProjectID(),
		Region:      cfg.Region(),
	})
	if err != nil {
		return err
	}
	defer func() {
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := shutdown(shutdownCtx); err != nil {
			log.Error(context.Background(), "tracer.shutdown_failed", "failed to shutdown tracer",
				slog.String("error", err.Error()),
				slog.Bool("audit", true),
			)
		}
	}()

	pubsubClient, err := pubsub.NewClient(ctx, pubsub.Config{
		ProjectID:      cfg.ProjectID(),
		EnabledTracing: true,
	})
	if err != nil {
		return err
	}
	defer pubsubClient.Close()

	spannerClient, err := spanner.NewClient(ctx, cfg.SpannerDatabase(), spanner.DefaultConfig())
	if err != nil {
		return err
	}
	defer spannerClient.Close()

	gcsClient, err := gcs.NewClient(ctx)
	if err != nil {
		return err
	}
	defer gcsClient.Close()

	workerID, err := os.Hostname()
	if err != nil {
		workerID = "unknown"
	}

	log.Info(ctx, "service.startup_complete", "all dependencies initialized",
		slog.String("component", "bootstrap"),
		slog.String("worker_id", workerID),
		slog.Bool("audit", false),
	)

	worker := services.NewWorker(log, spannerClient, gcsClient, cfg, workerID)
	msgHandler := handler.NewHandler(log, worker)

	// Encodes can run for hours: hold the message lease well past the library's
	// 60-minute default, and extend in large increments to cut RPC churn.
	leaseOpts := []pbclient.SubscriberOption{
		pbclient.WithMaxOutstandingMessages(1),
		pbclient.WithNumGoroutines(1),
		pbclient.WithMaxOutstandingBytes(10 * 1024 * 1024),
		pbclient.WithMaxExtension(4 * time.Hour),
		pbclient.WithMinExtensionPeriod(60 * time.Second),
	}

	if cfg.Subscription() == "" && cfg.PrioritySubscription() == "" {
		return errors.New("at least one of SUBSCRIPTION or PRIORITY_SUBSCRIPTION must be set")
	}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", handler.Healthz)

	server := &http.Server{
		Addr:    cfg.Port(),
		Handler: mux,
	}

	errCh := make(chan error, 3)
	var wg sync.WaitGroup

	wg.Add(1)
	go func() {
		defer wg.Done()
		if err := server.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- fmt.Errorf("http server: %w", err)
		}
	}()

	// Each subscription is optional so dedicated pools can run: a priority-only
	// pool (SUBSCRIPTION unset) drains premium work with strict precedence,
	// while standard pools handle the default queue.
	if cfg.Subscription() != "" {
		standardSub := pbclient.NewSubscriber(pubsubClient, cfg.Subscription(), leaseOpts...)
		wg.Add(1)
		go func() {
			defer wg.Done()
			log.Info(ctx, "subscriber.starting", "starting standard transcode.job.requested subscriber",
				slog.String("subscription", cfg.Subscription()),
				slog.Bool("audit", false),
			)
			if err := standardSub.Receive(ctx, msgHandler.HandleMessage); err != nil {
				errCh <- fmt.Errorf("standard subscriber: %w", err)
			}
		}()
	}

	if cfg.PrioritySubscription() != "" {
		prioritySub := pbclient.NewSubscriber(pubsubClient, cfg.PrioritySubscription(), leaseOpts...)
		wg.Add(1)
		go func() {
			defer wg.Done()
			log.Info(ctx, "subscriber.starting", "starting priority transcode.job.requested subscriber",
				slog.String("subscription", cfg.PrioritySubscription()),
				slog.Bool("audit", false),
			)
			if err := prioritySub.Receive(ctx, msgHandler.HandlePriorityMessage); err != nil {
				errCh <- fmt.Errorf("priority subscriber: %w", err)
			}
		}()
	}

	var runErr error
	select {
	case <-ctx.Done():
		log.Info(ctx, "shutdown.initiated", "shutdown signal received",
			slog.String("reason", "signal"),
			slog.Bool("audit", false),
		)
	case err := <-errCh:
		runErr = err
		log.Error(ctx, "service.fatal", "fatal error, initiating shutdown",
			slog.String("error", err.Error()),
			slog.Bool("audit", true),
		)
	}
	stop()

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := server.Shutdown(shutdownCtx); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Error(context.Background(), "server.shutdown_failed", "HTTP server shutdown failed",
			slog.String("error", err.Error()),
			slog.Bool("audit", true),
		)
		if runErr == nil {
			runErr = fmt.Errorf("http server shutdown: %w", err)
		}
	}

	wg.Wait()
	return runErr
}

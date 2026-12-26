package main

import (
	"context"
	"errors"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/its-bismay/pixelpool/backend/internal/api"
	"github.com/its-bismay/pixelpool/backend/internal/config"
	"github.com/its-bismay/pixelpool/backend/internal/db"
	"github.com/its-bismay/pixelpool/backend/internal/progress"
	"github.com/its-bismay/pixelpool/backend/internal/storage"
	"github.com/its-bismay/pixelpool/backend/internal/worker"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx); err != nil {
		log.Print(err)
		os.Exit(1)
	}
}

func run(ctx context.Context) error {
	cfg, err := config.Load(".env")
	if err != nil {
		return err
	}

	connectCtx, cancelConnect := context.WithTimeout(ctx, 30*time.Second)
	pool, err := db.Open(connectCtx, cfg.DatabaseURL)
	cancelConnect()
	if err != nil {
		return err
	}
	defer pool.Close()

	migrationCtx, cancelMigration := context.WithTimeout(ctx, 60*time.Second)
	err = db.Migrate(migrationCtx, pool)
	cancelMigration()
	if err != nil {
		return err
	}
	log.Print("database migrations verified")

	listener, err := net.Listen("tcp", cfg.ListenAddress())
	if err != nil {
		return errors.New("cannot bind HTTP server; check PORT and any existing server")
	}

	defer listener.Close()

	objectStore := storage.NewR2(cfg.R2AccountID, cfg.R2AccessKeyID, cfg.R2SecretAccessKey, cfg.R2Bucket)
	uploadRepo := db.NewUploadRepository(pool)
	processingRepo := db.NewProcessingRepository(pool)

	recoverCtx, cancelRecovery := context.WithTimeout(ctx, 60*time.Second)
	err = processingRepo.Recover(recoverCtx)
	cancelRecovery()
	if err != nil {
		return err
	}
	// Finish abandoned upload cleanup before accepting new requests. Rows
	// remain recoverable if storage or database cleanup is temporarily down.
	cleanupCtx, cancelCleanup := context.WithTimeout(ctx, 60*time.Second)
	interrupted, err := uploadRepo.InterruptedUploads(cleanupCtx)
	if err != nil {
		log.Print("could not list interrupted uploads; retained for later recovery")
	} else {
		cleaner := api.NewUploadHandler(uploadRepo, objectStore, cfg.Workers, nil)
		for _, id := range interrupted {
			if cleanupCtx.Err() != nil {
				break
			}
			cleaner.CleanupInterrupted(cleanupCtx, id)
		}
	}
	cancelCleanup()

	workers, err := worker.Start(ctx, processingRepo, objectStore, worker.Options{Workers: cfg.Workers})
	if err != nil {
		return err
	}
	defer workers.Stop()
	log.Printf("started %s", workers)
	uploadHandler := api.NewUploadHandler(uploadRepo, objectStore, cfg.Workers, workers.Notify)
	resultsRepo := db.NewResultsRepository(pool)
	progressHub := progress.NewHub(ctx, resultsRepo, time.Second)
	defer progressHub.Stop()

	server := &http.Server{
		Handler: api.NewHandler(cfg.FrontendOrigin, func(ctx context.Context) error {
			return db.Health(ctx, pool)
		}, api.BatchHandlers{
			Upload: uploadHandler, Cancel: api.NewCancelHandler(workers),
			Results: api.NewResultsHandler(resultsRepo, objectStore),
			Events:  api.NewEventsHandler(progressHub, api.SSEOptions{}),
		}),
		BaseContext:       func(net.Listener) context.Context { return ctx },
		ReadHeaderTimeout: 5 * time.Second,
		IdleTimeout:       60 * time.Second,
		MaxHeaderBytes:    1 << 20,
		// Later streaming multipart uploads and SSE require per-request
		// deadlines rather than global read/write timeouts.
	}
	serverErrors := make(chan error, 1)
	go func() { serverErrors <- server.Serve(listener) }()
	log.Printf("PixelPool listening at http://%s", cfg.ListenAddress())

	select {
	case err := <-serverErrors:
		if !errors.Is(err, http.ErrServerClosed) {
			return errors.New("HTTP server stopped unexpectedly")
		}
		return nil
	case <-ctx.Done():
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := server.Shutdown(shutdownCtx); err != nil {
			_ = server.Close()
			return errors.New("HTTP server shutdown timed out")
		}
		<-serverErrors
		log.Print("HTTP server stopped")
		return nil
	}
}

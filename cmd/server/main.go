// Command server runs the clinical-data ingestion gRPC service.
//
// The shape of main() is the part that signals production experience:
//   - structured logging via slog
//   - a health endpoint on a separate HTTP port for liveness/readiness probes
//   - graceful shutdown on SIGINT/SIGTERM: stop accepting new RPCs, drain
//     in-flight work, and only then exit — bounded by a timeout so a stuck
//     drain can't hang the pod forever.
package main

import (
	"context"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"

	"github.com/hernandezcruzhecto/go-microservice/internal/ingest"
	"github.com/hernandezcruzhecto/go-microservice/internal/service"
	ingestv1 "github.com/hernandezcruzhecto/go-microservice/proto/ingestv1"
)

// logSink is a placeholder Sink that just logs. In production this would write
// to a database, a Kafka topic, or a downstream gRPC service.
type logSink struct{ log *slog.Logger }

func (s logSink) Store(ctx context.Context, r ingest.Reading) error {
	s.log.Debug("stored reading", "metric", r.Metric, "patient", r.PatientID)
	return nil
}

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))

	grpcAddr := getenv("GRPC_ADDR", ":50051")
	httpAddr := getenv("HEALTH_ADDR", ":8080")

	proc := ingest.NewProcessor(logSink{log: logger}, 8, 1024)

	// gRPC server with the standard health service registered, so Kubernetes
	// can probe it with grpc_health_probe.
	grpcServer := grpc.NewServer()
	ingestv1.RegisterIngestServiceServer(grpcServer, service.New(proc))
	healthSrv := health.NewServer()
	healthpb.RegisterHealthServer(grpcServer, healthSrv)
	healthSrv.SetServingStatus("ingest.v1.IngestService", healthpb.HealthCheckResponse_SERVING)

	lis, err := net.Listen("tcp", grpcAddr)
	if err != nil {
		logger.Error("failed to listen", "addr", grpcAddr, "err", err)
		os.Exit(1)
	}

	// Plain HTTP health endpoint for environments that probe over HTTP.
	httpSrv := &http.Server{Addr: httpAddr, Handler: healthHandler(proc)}

	go func() {
		logger.Info("grpc listening", "addr", grpcAddr)
		if err := grpcServer.Serve(lis); err != nil {
			logger.Error("grpc serve ended", "err", err)
		}
	}()
	go func() {
		logger.Info("health listening", "addr", httpAddr)
		if err := httpSrv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			logger.Error("health serve ended", "err", err)
		}
	}()

	// Block until we get a termination signal.
	stop := make(chan os.Signal, 1)
	signal.Notify(stop, syscall.SIGINT, syscall.SIGTERM)
	<-stop
	logger.Info("shutdown signal received, draining")

	// Mark unhealthy first so probes stop routing traffic to us, then drain.
	healthSrv.SetServingStatus("ingest.v1.IngestService", healthpb.HealthCheckResponse_NOT_SERVING)

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	// GracefulStop lets in-flight RPCs finish; the goroutine + select bounds it
	// by the timeout so a misbehaving stream can't block shutdown forever.
	done := make(chan struct{})
	go func() {
		grpcServer.GracefulStop()
		close(done)
	}()
	select {
	case <-done:
	case <-ctx.Done():
		logger.Warn("graceful stop timed out, forcing")
		grpcServer.Stop()
	}

	if err := proc.Shutdown(ctx); err != nil {
		logger.Warn("processor drain incomplete", "err", err)
	}
	_ = httpSrv.Shutdown(ctx)

	received, accepted, rejected := proc.Stats()
	logger.Info("shutdown complete", "received", received, "accepted", accepted, "rejected", rejected)
}

func healthHandler(proc *ingest.Processor) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})
	mux.HandleFunc("/stats", func(w http.ResponseWriter, _ *http.Request) {
		recv, acc, rej := proc.Stats()
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(
			`{"received":` + itoa(recv) + `,"accepted":` + itoa(acc) + `,"rejected":` + itoa(rej) + `}`,
		))
	})
	return mux
}

func getenv(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func itoa(u uint64) string {
	if u == 0 {
		return "0"
	}
	var buf [20]byte
	i := len(buf)
	for u > 0 {
		i--
		buf[i] = byte('0' + u%10)
		u /= 10
	}
	return string(buf[i:])
}

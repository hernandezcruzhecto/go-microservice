// Package service adapts the generated gRPC interface to the domain processor.
//
// It is intentionally thin: translate the protobuf message to the domain type,
// delegate, translate the result back. All real logic lives in internal/ingest
// so it stays transport-independent and unit-testable.
package service

import (
	"context"
	"errors"
	"io"

	"github.com/hernandezcruzhecto/go-microservice/internal/ingest"
	ingestv1 "github.com/hernandezcruzhecto/go-microservice/proto/ingestv1"
)

type Server struct {
	ingestv1.UnimplementedIngestServiceServer
	proc *ingest.Processor
}

func New(proc *ingest.Processor) *Server {
	return &Server{proc: proc}
}

func toDomain(r *ingestv1.Reading) ingest.Reading {
	return ingest.Reading{
		ReadingID:      r.GetReadingId(),
		PatientID:      r.GetPatientId(),
		Metric:         r.GetMetric(),
		Value:          r.GetValue(),
		ObservedAtUnix: r.GetObservedAtUnixMs(),
	}
}

func (s *Server) SubmitReading(ctx context.Context, r *ingestv1.Reading) (*ingestv1.SubmitAck, error) {
	err := s.proc.Submit(ctx, toDomain(r))
	if err != nil {
		return &ingestv1.SubmitAck{
			ReadingId: r.GetReadingId(),
			Accepted:  false,
			Reason:    err.Error(),
		}, nil
	}
	return &ingestv1.SubmitAck{ReadingId: r.GetReadingId(), Accepted: true}, nil
}

// SubmitReadingStream consumes the client stream until EOF, submitting each
// reading as it arrives, then returns a summary. Errors on individual readings
// don't tear down the stream — they're counted and reflected in the summary,
// which is the right behaviour for a best-effort ingestion path.
func (s *Server) SubmitReadingStream(stream ingestv1.IngestService_SubmitReadingStreamServer) error {
	ctx := stream.Context()
	var received, accepted, rejected uint64

	for {
		r, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			return stream.SendAndClose(&ingestv1.StreamSummary{
				Received: received,
				Accepted: accepted,
				Rejected: rejected,
			})
		}
		if err != nil {
			return err // transport-level error: abort the stream
		}
		received++
		if err := s.proc.Submit(ctx, toDomain(r)); err != nil {
			rejected++
		} else {
			accepted++
		}
	}
}

# go-microservice

A gRPC microservice for real-time clinical data ingestion, written in Go. It
demonstrates the things that matter in a production concurrent service:
bounded-concurrency processing with backpressure, context propagation and
cancellation, graceful shutdown that drains in-flight work, health checks for
orchestration, and a clean separation between transport and domain logic.

## What it does

Upstream devices and gateways send clinical readings (heart rate, SpO₂,
temperature, …) over gRPC. The service validates each reading, rejects
implausible or malformed data at the edge, and fans accepted readings out to a
pluggable sink across a bounded worker pool.

Three RPCs, chosen to match real ingestion patterns:

| RPC | Kind | Why |
|-----|------|-----|
| `SubmitReading` | unary | low-frequency sources, easy to test |
| `SubmitReadingStream` | client-streaming | hot path — many readings over one connection, low per-message overhead |
| gRPC health service | — | liveness/readiness probes via `grpc_health_probe` |

## Design decisions worth calling out

**Bounded concurrency with backpressure.** The processor runs a fixed pool of
workers reading from a buffered channel. The pool size caps load on the
downstream sink; the buffered channel provides backpressure so that when
workers fall behind, `Submit` blocks rather than letting an unbounded queue
grow until the process runs out of memory. This is the difference between a
service that degrades gracefully under load and one that falls over.

**Context propagation.** `Submit` honours the caller's context — if the client
disconnects or its deadline passes while we're blocked on a full queue, we
abandon the submit instead of hanging. Each sink write gets its own timeout so
one slow downstream call can't pin a worker forever.

**Graceful shutdown.** On SIGINT/SIGTERM the service marks itself NOT_SERVING
(so probes route traffic away), calls `GracefulStop` to let in-flight RPCs
finish, then drains the processor queue — all bounded by a timeout so a stuck
stream can't block the pod indefinitely.

**Transport-independent domain.** Validation and processing live in
`internal/ingest` with no dependency on generated gRPC code, so they're unit
tested without standing up a server, and the clock is injected so time-based
rules are deterministic in tests.

## Layout

```
proto/ingest.proto              service contract (protobuf)
cmd/server/main.go              entrypoint: wiring, health, graceful shutdown
internal/
  ingest/
    validate.go                 domain validation rules (pure)
    processor.go                worker pool, backpressure, drain-on-shutdown
    validate_test.go            validation unit tests
    processor_test.go           concurrency: drain, rejection, cancellation
  service/
    server.go                   gRPC handlers -> domain (thin adapter)
```

## Build and run

This service uses gRPC, so the Go code is generated from `proto/ingest.proto`.
One-time plugin install:

```bash
go install google.golang.org/protobuf/cmd/protoc-gen-go@latest
go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@latest
# ensure $(go env GOPATH)/bin is on your PATH
```

Then:

```bash
make proto      # generates proto/ingestv1/*.pb.go
make tidy       # resolves module dependencies
make test       # runs all tests with the race detector
make run        # starts the service (gRPC :50051, health :8080)
```

`make test` runs with `-race`, so the concurrency in the processor is checked
by the Go race detector, not just assumed correct.

Check health and stats while it's running:

```bash
curl localhost:8080/healthz
curl localhost:8080/stats
```

## Tests

The domain logic is covered without any external dependencies:

- `validate_test.go` — accepts good readings; rejects missing ids, unknown
  metrics, out-of-range values, and future timestamps; allows small clock skew.
- `processor_test.go` — proves the queue fully drains on shutdown, invalid
  readings are rejected without enqueueing, and a cancelled context unblocks a
  `Submit` that's waiting on a full queue.

Note on PHI: `patient_id` is treated as an opaque, de-identified token
throughout. A real HIPAA deployment would never put raw patient identifiers on
the wire — this mirrors that discipline without claiming to be a compliance
implementation.

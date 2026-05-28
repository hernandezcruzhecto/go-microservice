// Package ingest holds the domain logic for accepting clinical readings.
//
// Validation is deliberately separated from transport (gRPC) so it can be unit
// tested without standing up a server, and reused if another transport is ever
// added. Keeping this pure — no I/O, no globals — is what makes it trivially
// testable and safe to call from many goroutines at once.
package ingest

import (
	"errors"
	"time"
)

// Reading is the transport-agnostic form of an incoming measurement. The gRPC
// layer maps the protobuf message onto this so the domain never imports
// generated code.
type Reading struct {
	ReadingID      string
	PatientID      string
	Metric         string
	Value          float64
	ObservedAtUnix int64
}

var (
	ErrMissingReadingID = errors.New("reading_id is required")
	ErrMissingPatientID = errors.New("patient_id is required")
	ErrUnknownMetric    = errors.New("unknown metric")
	ErrValueOutOfRange  = errors.New("value out of physiological range")
	ErrTimestampFuture  = errors.New("observed_at is in the future")
)

// plausibleRange encodes the accepted bounds per metric. Rejecting physically
// impossible values at the edge keeps obviously-corrupt data out of the system
// before it ever reaches storage or alerting.
var plausibleRange = map[string][2]float64{
	"heart_rate":   {20, 300},   // bpm
	"spo2":         {50, 100},   // %
	"temperature":  {30, 45},    // °C
	"resp_rate":    {3, 80},     // breaths/min
	"systolic_bp":  {40, 300},   // mmHg
	"diastolic_bp": {20, 200},   // mmHg
}

// Validate checks a reading against domain rules. now is injected rather than
// read from the clock inside the function, so tests are deterministic and don't
// depend on wall-clock time.
func Validate(r Reading, now time.Time) error {
	if r.ReadingID == "" {
		return ErrMissingReadingID
	}
	if r.PatientID == "" {
		return ErrMissingPatientID
	}
	bounds, ok := plausibleRange[r.Metric]
	if !ok {
		return ErrUnknownMetric
	}
	if r.Value < bounds[0] || r.Value > bounds[1] {
		return ErrValueOutOfRange
	}
	// Allow a small clock-skew grace window; readings far in the future are
	// almost always a misconfigured device clock.
	if r.ObservedAtUnix > now.Add(5*time.Minute).UnixMilli() {
		return ErrTimestampFuture
	}
	return nil
}

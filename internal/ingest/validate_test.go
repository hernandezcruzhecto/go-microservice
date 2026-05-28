package ingest

import (
	"errors"
	"testing"
	"time"
)

func validReading() Reading {
	return Reading{
		ReadingID:      "r-1",
		PatientID:      "p-1",
		Metric:         "heart_rate",
		Value:          72,
		ObservedAtUnix: time.Now().UnixMilli(),
	}
}

func TestValidate_AcceptsGoodReading(t *testing.T) {
	if err := Validate(validReading(), time.Now()); err != nil {
		t.Fatalf("expected valid reading to pass, got %v", err)
	}
}

func TestValidate_RejectsMissingFields(t *testing.T) {
	cases := map[string]func(*Reading){
		"no reading id": func(r *Reading) { r.ReadingID = "" },
		"no patient id": func(r *Reading) { r.PatientID = "" },
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			r := validReading()
			mutate(&r)
			if err := Validate(r, time.Now()); err == nil {
				t.Fatal("expected validation error, got nil")
			}
		})
	}
}

func TestValidate_RejectsUnknownMetric(t *testing.T) {
	r := validReading()
	r.Metric = "mood"
	if err := Validate(r, time.Now()); !errors.Is(err, ErrUnknownMetric) {
		t.Fatalf("expected ErrUnknownMetric, got %v", err)
	}
}

func TestValidate_RejectsOutOfRange(t *testing.T) {
	r := validReading()
	r.Value = 5000 // impossible heart rate
	if err := Validate(r, time.Now()); !errors.Is(err, ErrValueOutOfRange) {
		t.Fatalf("expected ErrValueOutOfRange, got %v", err)
	}
}

func TestValidate_RejectsFutureTimestamp(t *testing.T) {
	r := validReading()
	now := time.Now()
	r.ObservedAtUnix = now.Add(time.Hour).UnixMilli()
	if err := Validate(r, now); !errors.Is(err, ErrTimestampFuture) {
		t.Fatalf("expected ErrTimestampFuture, got %v", err)
	}
}

func TestValidate_AllowsSmallClockSkew(t *testing.T) {
	r := validReading()
	now := time.Now()
	// 1 minute ahead is within the grace window and should pass.
	r.ObservedAtUnix = now.Add(time.Minute).UnixMilli()
	if err := Validate(r, now); err != nil {
		t.Fatalf("expected small skew to be allowed, got %v", err)
	}
}

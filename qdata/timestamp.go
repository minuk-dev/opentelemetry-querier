package qdata

import (
	"math"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"
)

// EpochSeconds returns fractional seconds without converting the whole instant to int64 nanoseconds.
func EpochSeconds(instant time.Time) float64 {
	return float64(instant.Unix()) + float64(instant.Nanosecond())/float64(time.Second)
}

// TimestampFromSeconds converts Unix seconds, returning nil outside the protobuf timestamp range.
func TimestampFromSeconds(seconds float64) *timestamppb.Timestamp {
	const (
		minSeconds = -62135596800
		endSeconds = 253402300800
	)

	if math.IsNaN(seconds) || seconds < minSeconds || seconds >= endSeconds {
		return nil
	}

	whole, fraction := math.Modf(seconds)

	stamp := timestamppb.New(time.Unix(int64(whole), int64(math.Round(fraction*float64(time.Second)))))
	if !stamp.IsValid() {
		return nil
	}

	return stamp
}

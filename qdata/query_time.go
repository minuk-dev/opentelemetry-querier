package qdata

import (
	"errors"
	"fmt"
	"slices"

	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

var errInvalidQueryTime = errors.New("invalid query time context")

// TimeCapabilities specifies the adjustments that a backend implements.
// The zero value rejects all nonzero adjustments.
type TimeCapabilities struct {
	Offset   bool
	Lookback bool
}

// ValidateQueryTime uses the portable subset supported by every backend.
func ValidateQueryTime(query *Query) error {
	var caps TimeCapabilities

	return caps.Validate(query)
}

// Validate always applies wire checks, including for opt-in dispatchers.
func (caps TimeCapabilities) Validate(query *Query) error {
	switch query.GetContext() {
	case ContextInstant, ContextRange, ContextStreaming:
	default:
		return fmt.Errorf("%w: unknown context", errInvalidQueryTime)
	}

	window := query.GetRange()

	if query.GetContext() == ContextRange {
		if window.GetStart() == nil || window.GetEnd() == nil {
			return fmt.Errorf("%w: range requires start and end", errInvalidQueryTime)
		}

		metrics := query.GetSignal() == SignalMetrics || slices.Contains(PlanSignals(query.GetPlan()), SignalMetrics)
		if metrics && query.GetStep() == nil {
			return fmt.Errorf("%w: metrics range requires step", errInvalidQueryTime)
		}
	}

	err := validateTimeBounds(window)
	if err != nil {
		return err
	}

	return errors.Join(validateQueryStep(query.GetStep()), caps.ValidateModifiers(query.GetModifier()))
}

// ValidateQueryModifiers checks adjustments before admission and after a
// processor may have changed a query on its way to a backend.
func ValidateQueryModifiers(modifier *Modifier) error {
	var caps TimeCapabilities

	return caps.ValidateModifiers(modifier)
}

// ValidateModifiers checks wire validity independently of support for each operation.
func (caps TimeCapabilities) ValidateModifiers(modifier *Modifier) error {
	return errors.Join(validateAdjustment("offset", modifier.GetOffset(), caps.Offset),
		validateAdjustment("lookback", modifier.GetLookback(), caps.Lookback))
}

func validateAdjustment(name string, adjustment *durationpb.Duration, supported bool) error {
	if adjustment == nil {
		return nil
	}

	err := adjustment.CheckValid()
	if err != nil {
		return fmt.Errorf("%w: %s: %w", errInvalidQueryTime, name, err)
	}

	duration := adjustment.AsDuration()

	encoded := durationpb.New(duration)
	if encoded.GetSeconds() != adjustment.GetSeconds() || encoded.GetNanos() != adjustment.GetNanos() {
		return fmt.Errorf("%w: %s exceeds duration range", errInvalidQueryTime, name)
	}

	if duration != 0 && !supported {
		return fmt.Errorf("%w: unsupported %s", errInvalidQueryTime, name)
	}

	return nil
}

func validateTimeBounds(window *TimeRange) error {
	for _, stamp := range []*timestamppb.Timestamp{window.GetStart(), window.GetEnd()} {
		if stamp != nil {
			err := stamp.CheckValid()
			if err != nil {
				return fmt.Errorf("%w: timestamp: %w", errInvalidQueryTime, err)
			}
		}
	}

	if window.GetStart() != nil && window.GetEnd() != nil && window.GetStart().AsTime().After(window.GetEnd().AsTime()) {
		return fmt.Errorf("%w: start exceeds end", errInvalidQueryTime)
	}

	return nil
}

func validateQueryStep(step *durationpb.Duration) error {
	if step != nil {
		err := step.CheckValid()
		if err != nil {
			return fmt.Errorf("%w: step: %w", errInvalidQueryTime, err)
		}

		duration := step.AsDuration()

		encoded := durationpb.New(duration)
		if duration <= 0 || encoded.GetSeconds() != step.GetSeconds() || encoded.GetNanos() != step.GetNanos() {
			return fmt.Errorf("%w: step must be positive and fit a Go duration", errInvalidQueryTime)
		}
	}

	return nil
}

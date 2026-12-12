package qdata

import (
	"errors"
	"fmt"
	"slices"

	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

var errInvalidQueryTime = errors.New("invalid query time context")

// ValidateQueryTime checks transport-independent context, bounds, and step values.
func ValidateQueryTime(query *Query) error {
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

	return errors.Join(validateQueryStep(query.GetStep()), ValidateQueryModifiers(query.GetModifier()))
}

// ValidateQueryModifiers checks adjustments before admission and after a
// processor may have changed a query on its way to a backend.
func ValidateQueryModifiers(modifier *Modifier) error {
	// No built-in backend translates out-of-range modifiers yet. Reject
	// them before admission rather than executing an unshifted window.
	for _, adjustment := range []*durationpb.Duration{modifier.GetOffset(), modifier.GetLookback()} {
		if adjustment == nil {
			continue
		}

		err := adjustment.CheckValid()
		if err != nil {
			return fmt.Errorf("%w: modifier: %w", errInvalidQueryTime, err)
		}

		if adjustment.AsDuration() != 0 {
			return fmt.Errorf("%w: nonzero offset and lookback are unsupported", errInvalidQueryTime)
		}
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

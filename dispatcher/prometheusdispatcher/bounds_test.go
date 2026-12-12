package prometheusdispatcher_test

import (
	"testing"

	"github.com/minuk-dev/opentelemetry-querier/qdata"
	"github.com/minuk-dev/opentelemetry-querier/qerror"
	"github.com/stretchr/testify/require"
)

func TestRejectExclusiveBounds(t *testing.T) {
	t.Parallel()

	for _, window := range []*qdata.TimeRange{
		{StartExclusive: true}, {EndExclusive: true}, {StartExclusive: true, EndExclusive: true},
	} {
		query := metricQuery("up")
		query.Range = window
		_, err := newDispatcher("http://invalid.invalid").Dispatch(t.Context(), query)
		require.Error(t, err)
		require.Equal(t, qerror.CodeInvalidArgument, qerror.CodeOf(err))
	}
}

package qdata_test

import (
	"testing"
	"time"

	"github.com/minuk-dev/opentelemetry-querier/qdata"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/durationpb"
)

func TestQueryModifiers(t *testing.T) {
	t.Parallel()

	minute := durationpb.New(time.Minute)
	for name, modifier := range map[string]*qdata.Modifier{
		"offset": {Offset: minute}, "lookback": {Lookback: minute}, "both": {Offset: minute, Lookback: minute},
		"invalid":  {Offset: &durationpb.Duration{Seconds: 1, Nanos: -1}},
		"overflow": {Lookback: &durationpb.Duration{Seconds: 1 << 62, Nanos: 0}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			query := &qdata.Query{Modifier: modifier}
			require.Error(t, qdata.ValidateQueryTime(query))
			query.Plan = qdata.Plan(qdata.BinaryNode(qdata.BinAnd, qdata.SelectNode(qdata.SignalLogs, nil),
				qdata.SelectNode(qdata.SignalMetrics, nil), nil))
			require.Error(t, qdata.ValidateQueryTime(query))
		})
	}

	require.NoError(t, qdata.ValidateQueryTime(&qdata.Query{}))
	require.NoError(t, qdata.ValidateQueryTime(&qdata.Query{Modifier: &qdata.Modifier{Offset: durationpb.New(0)}}))
}

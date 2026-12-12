package elasticsearchdispatcher_test

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/minuk-dev/opentelemetry-querier/qdata"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func TestTimeBounds(t *testing.T) {
	t.Parallel()

	for _, start := range []string{"gt", "gte"} {
		for _, end := range []string{"lt", "lte"} {
			t.Run(start+"-"+end, func(t *testing.T) {
				t.Parallel()

				query := luceneQuery()
				query.Range = &qdata.TimeRange{Start: timestamppb.New(time.Time{}), End: timestamppb.New(time.Unix(1, 0)),
					StartExclusive: start == "gt", EndExclusive: end == "lt"}
				body, err := json.Marshal(captureBody(t, query))
				require.NoError(t, err)
				require.Contains(t, string(body), `"`+start+`":"0001-01-01T00:00:00Z"`)
				require.Contains(t, string(body), `"`+end+`":"1970-01-01T00:00:01Z"`)
			})
		}
	}
}

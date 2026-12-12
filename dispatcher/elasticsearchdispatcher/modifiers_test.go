package elasticsearchdispatcher_test

import (
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/minuk-dev/opentelemetry-querier/qdata"
	"github.com/minuk-dev/opentelemetry-querier/qerror"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/durationpb"
)

func TestRejectModifiersAtDispatch(t *testing.T) {
	t.Parallel()

	var calls atomic.Int32

	backend := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		writer.WriteHeader(http.StatusInternalServerError)
	}))
	defer backend.Close()

	request := luceneQuery()
	request.Modifier = &qdata.Modifier{Offset: durationpb.New(time.Minute)}
	_, err := newDispatcher(backend.URL).Dispatch(t.Context(), request)
	require.Error(t, err)
	require.Equal(t, qerror.CodeInvalidArgument, qerror.CodeOf(err))
	require.Zero(t, calls.Load())
}

// Package elasticsearchacceptor implements an acceptor that speaks the
// Elasticsearch _search API. It is the ingress counterpart of the
// elasticsearchdispatcher: clients that already speak Elasticsearch can query
// through the proxy. Requests are parsed into a qdata Query (Lucene dialect),
// run through the pipeline, and the qdata Result is serialized back into the
// Elasticsearch _search response envelope.
package elasticsearchacceptor

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"time"

	"github.com/minuk-dev/opentelemetry-querier/acceptor"
	"github.com/minuk-dev/opentelemetry-querier/component"
	"github.com/minuk-dev/opentelemetry-querier/pipeline"
	"github.com/minuk-dev/opentelemetry-querier/qdata"
	"github.com/minuk-dev/opentelemetry-querier/qerror"
)

// DefaultEndpoint is the default HTTP listen address (the canonical
// Elasticsearch port).
const DefaultEndpoint = "0.0.0.0:9200"

// matchAll is the Lucene query that selects every document, used when the
// request carries no query text.
const matchAll = "*"

const (
	readHeaderTimeout = 10 * time.Second
	// maxRequestBytes bounds the _search request body so a huge POST cannot
	// exhaust memory. A query DSL body is small; 1 MiB is generous.
	maxRequestBytes = 1 << 20
)

var (
	errBadBody = errors.New("elasticsearchacceptor: invalid request body")
	// errUnsupportedQuery is returned for a query DSL this proxy cannot translate
	// to the Lucene dialect; failing is safer than silently returning everything.
	errUnsupportedQuery = errors.New(
		"elasticsearchacceptor: unsupported query; only query_string and match_all are supported")
)

// Config configures the Elasticsearch acceptor.
type Config struct {
	// Endpoint is the HTTP listen address.
	Endpoint string `mapstructure:"endpoint"`
}

// Acceptor serves the Elasticsearch _search API.
type Acceptor struct {
	cfg     Config
	handler pipeline.Handler
	server  *http.Server
}

// New builds an Elasticsearch acceptor bound to the given pipeline Handler.
func New(cfg Config, handler pipeline.Handler) *Acceptor {
	if cfg.Endpoint == "" {
		cfg.Endpoint = DefaultEndpoint
	}

	return &Acceptor{cfg: cfg, handler: handler, server: nil}
}

// Handler returns the HTTP handler serving the query API. It is exposed so the
// acceptor can be embedded or tested with httptest.
func (a *Acceptor) Handler() http.Handler {
	mux := http.NewServeMux()
	// Only the fixed-backend /_search API accepts searches.
	mux.HandleFunc("/_search", a.handleSearch)
	mux.HandleFunc("/", a.route)

	return mux
}

// Start binds the listener and serves in the background.
func (a *Acceptor) Start(ctx context.Context, _ component.Host) error {
	var listenConfig net.ListenConfig

	listener, err := listenConfig.Listen(ctx, "tcp", a.cfg.Endpoint)
	if err != nil {
		return fmt.Errorf("elasticsearchacceptor: listen %s: %w", a.cfg.Endpoint, err)
	}

	a.server = &http.Server{
		Addr:              a.cfg.Endpoint,
		Handler:           a.Handler(),
		ReadHeaderTimeout: readHeaderTimeout,
	}

	go func() { _ = a.server.Serve(listener) }()

	return nil
}

// Shutdown gracefully stops the server.
func (a *Acceptor) Shutdown(ctx context.Context) error {
	if a.server == nil {
		return nil
	}

	err := a.server.Shutdown(ctx)
	if err != nil {
		return fmt.Errorf("elasticsearchacceptor: shutdown: %w", err)
	}

	return nil
}

// route rejects index-specific searches and serves the ping endpoint.
func (a *Acceptor) route(writer http.ResponseWriter, request *http.Request) {
	if strings.HasSuffix(request.URL.Path, "/_search") {
		writeError(writer, http.StatusBadRequest,
			qerror.New(qerror.CodeInvalidArgument, "index selection is unsupported; use /_search with the configured backend"))

		return
	}

	if request.URL.Path == "/" {
		writeJSON(writer, http.StatusOK, map[string]any{"tagline": "You Know, for Search"})

		return
	}

	http.NotFound(writer, request)
}

func (a *Acceptor) handleSearch(writer http.ResponseWriter, request *http.Request) {
	// Bound the body before anything reads it, so an oversized POST is rejected
	// rather than buffered into memory.
	request.Body = http.MaxBytesReader(writer, request.Body, maxRequestBytes)

	query, err := parseSearch(request)
	if err != nil {
		writeError(writer, http.StatusBadRequest, err)

		return
	}

	result, err := a.handler.Handle(request.Context(), query)
	if err != nil {
		writeHandlerError(writer, err)

		return
	}

	writeJSON(writer, http.StatusOK, resultToResponse(result))
}

// ---- request parsing ----

// parseSearch builds a Lucene qdata Query from the _search request. The query
// text comes from the `q` URL parameter or, for a POST, the JSON body's
// query_string; absent either, it defaults to match-all.
func parseSearch(request *http.Request) (*qdata.Query, error) {
	err := request.ParseForm()
	if err != nil {
		return nil, fmt.Errorf("elasticsearchacceptor: parse form: %w", err)
	}

	for key, values := range request.Form {
		if key != "q" || len(values) != 1 {
			return nil, qerror.New(qerror.CodeInvalidArgument, "unsupported or repeated search parameter %q", key)
		}
	}

	expr := request.Form.Get("q")

	if request.Body != nil {
		bodyExpr, bodyErr := queryStringFromBody(request.Body)
		if bodyErr != nil {
			return nil, bodyErr
		}

		if expr == "" {
			expr = bodyExpr
		}
	}

	if expr == "" {
		expr = matchAll
	}

	plan, err := parseLucene(expr)
	if err != nil {
		return nil, err
	}

	query := &qdata.Query{
		Signal:  qdata.SignalLogs,
		Context: qdata.ContextInstant,
		Plan:    plan,
	}
	acceptor.PrepareIngress(query, request.Header)

	return query, nil
}

// queryStringFromBody accepts only an empty request, match_all or one
// query_string clause. Read tokens so repeated object keys cannot overwrite
// a previously supplied filter.
func queryStringFromBody(reader io.Reader) (string, error) {
	decoder := json.NewDecoder(reader)

	opening, err := decoder.Token()
	if errors.Is(err, io.EOF) {
		return "", nil
	}

	if err != nil || opening != json.Delim('{') {
		return "", errBadBody
	}

	var expression string
	if decoder.More() {
		expression, err = readClause(decoder)
		if err != nil {
			return "", err
		}
	}

	if !consume(decoder, json.Delim('}')) {
		return "", errBadBody
	}

	_, err = decoder.Token()
	if !errors.Is(err, io.EOF) {
		return "", errBadBody
	}

	return expression, nil
}

func readClause(decoder *json.Decoder) (string, error) {
	if !consume(decoder, "query", json.Delim('{')) {
		return "", errBadBody
	}

	kind, err := decoder.Token()
	if err != nil || !consume(decoder, json.Delim('{')) {
		return "", errBadBody
	}

	var expression string

	switch kind {
	case "match_all":
	case "query_string":
		if !consume(decoder, "query") {
			return "", errUnsupportedQuery
		}

		expression, err = readExpression(decoder)
		if err != nil {
			return "", err
		}
	default:
		return "", errUnsupportedQuery
	}

	if !consume(decoder, json.Delim('}'), json.Delim('}')) {
		return "", errUnsupportedQuery
	}

	return expression, nil
}

func readExpression(decoder *json.Decoder) (string, error) {
	value, err := decoder.Token()

	text, ok := value.(string)
	if err != nil || !ok || strings.TrimSpace(text) == "" {
		return "", errBadBody
	}

	return text, nil
}

func consume(decoder *json.Decoder, expected ...json.Token) bool {
	for _, token := range expected {
		actual, err := decoder.Token()
		if err != nil || actual != token {
			return false
		}
	}

	return true
}

// ---- response serialization ----

// resultToResponse renders a qdata Result as an Elasticsearch response. A logs
// Result becomes a _search hits envelope: each record is a hit whose _source
// carries the timestamp, message and attributes. A cross-signal join yields a
// Table, which has no native _search shape, so it is rendered as a generic
// columns/rows table instead of being dropped (issue #51). The envelope is built
// as a generic map because Elasticsearch's field names (timed_out, _index,
// _source, ...) are snake_case or underscore-prefixed and cannot be expressed as
// camelCase struct tags.
func resultToResponse(result *qdata.Result) any {
	if table := result.GetTable(); table != nil {
		wire := qdata.RenderTable(table)

		return map[string]any{"columns": wire.Columns, "rows": wire.Rows}
	}

	records := result.GetLogs().GetRecords()
	hits := make([]map[string]any, 0, len(records))

	for _, record := range records {
		hits = append(hits, recordToHit(record))
	}

	hitsBlock := map[string]any{"hits": hits}
	response := map[string]any{"hits": hitsBlock}

	metadata := result.GetLogs().GetSearchMetadata()
	if total := metadata.GetTotal(); total != nil {
		hitsBlock["total"] = map[string]any{"value": total.GetValue(), "relation": total.GetRelation()}
	}

	if metadata != nil && metadata.TimedOut != nil {
		response["timed_out"] = metadata.GetTimedOut()
	}

	if shards := metadata.GetShards(); shards != nil {
		response["_shards"] = map[string]any{
			"total": shards.GetTotal(), "successful": shards.GetSuccessful(),
			"failed": shards.GetFailed(), "skipped": shards.GetSkipped(),
		}
	}

	if notes := result.GetFeedback().GetNotifications(); len(notes) > 0 {
		warnings := make([]string, 0, len(notes))
		for _, note := range notes {
			warnings = append(warnings, note.GetMessage())
		}

		response["warnings"] = warnings
	}

	return response
}

// recordToHit renders one log record as an Elasticsearch hit.
//
// Fidelity limitation: qdata attributes are string-typed, so every _source field
// is emitted as a string here (a numeric field like {"code":500} round-trips as
// {"code":"500"}). Faithful numeric/boolean types would require typed attributes
// in qdata; until then this is a known lossy edge of the proxy.
func recordToHit(record *qdata.LogRecord) map[string]any {
	source := map[string]any{}

	for _, attr := range record.GetAttributes().GetValues() {
		source[attr.GetKey()] = qdata.ValueString(attr.GetValue())
	}

	source["@timestamp"] = record.GetEnd().AsTime().UTC().Format(time.RFC3339Nano)
	source["message"] = qdata.ValueString(record.GetBody())

	index := stringOr(source["_index"], "querier")
	id := stringOr(source["_id"], "")
	delete(source, "_index")
	delete(source, "_id")

	return map[string]any{"_index": index, "_id": id, "_source": source}
}

// stringOr returns value as a string, or fallback when it is absent or empty.
func stringOr(value any, fallback string) string {
	text, ok := value.(string)
	if !ok || text == "" {
		return fallback
	}

	return text
}

func writeJSON(writer http.ResponseWriter, status int, payload any) {
	writer.Header().Set("Content-Type", "application/json")
	writer.WriteHeader(status)

	// Headers are already sent, so an encode error can only be logged/dropped.
	err := json.NewEncoder(writer).Encode(payload)
	if err != nil {
		return
	}
}

// writeError renders an Elasticsearch-style error envelope.
func writeError(writer http.ResponseWriter, status int, err error) {
	writeJSON(writer, status, map[string]any{
		"error":  map[string]any{"type": "query_error", "reason": err.Error()},
		"status": status,
	})
}

func writeHandlerError(writer http.ResponseWriter, err error) {
	qerror.SetAuthenticationChallenge(writer.Header(), err)

	status := http.StatusInternalServerError

	var coded *qerror.Error
	if errors.As(err, &coded) {
		status = coded.HTTPStatus()
	}

	writeError(writer, status, err)
}

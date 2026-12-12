// Package elasticsearchdispatcher renders a qdata Query to the Elasticsearch
// _search API, executes it against an upstream, and parses the JSON response
// back into a qdata Result. It is the storage-facing stage of the pipeline for
// logs stored in Elasticsearch, alongside the lokidispatcher (Loki) and the
// prometheusdispatcher (metrics).
package elasticsearchdispatcher

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/minuk-dev/opentelemetry-querier/dispatcher"
	qdatav1 "github.com/minuk-dev/opentelemetry-querier/gen/qdata/v1"
	"github.com/minuk-dev/opentelemetry-querier/qdata"
	"github.com/minuk-dev/opentelemetry-querier/qerror"
)

// DefaultEndpoint is the upstream base URL when the config leaves it unset.
const DefaultEndpoint = "http://localhost:9200"

// DefaultIndex is the index (or index pattern) searched when unset.
const DefaultIndex = "_all"

// DefaultTimeField is the document field carrying the record timestamp when the
// config leaves it unset; "@timestamp" is the Elastic Common Schema default.
const DefaultTimeField = "@timestamp"

// DefaultSize bounds the number of hits requested when unset.
const DefaultSize = 100

// defaultTimeout bounds each upstream request when the config leaves it unset.
const defaultTimeout = 30 * time.Second

// maxResponseBytes bounds the decoded body before JSON parsing.
const maxResponseBytes = 16 << 20

// Config configures the upstream Elasticsearch.
type Config struct {
	MaxResponseBytes int64 `mapstructure:"max_response_bytes"`
	MaxRecords       int   `mapstructure:"max_records"`
	// Endpoint is the upstream base URL, e.g. http://localhost:9200.
	Endpoint string `mapstructure:"endpoint"`
	// Index is the index or index pattern to search; defaults to _all.
	Index string `mapstructure:"index"`
	// TimeField is the document field carrying the record timestamp.
	TimeField string `mapstructure:"time_field"`
	// Size caps the number of hits returned; defaults to 100.
	Size int `mapstructure:"size"`
	// Timeout bounds each upstream request; defaults to 30s.
	Timeout time.Duration `mapstructure:"timeout"`
	// Username and Password enable HTTP basic auth when set.
	Username string `mapstructure:"username"`
	Password string `mapstructure:"password"`
}

// Dispatcher talks to an upstream Elasticsearch.
type Dispatcher struct {
	dispatcher.Base

	cfg    Config
	client *http.Client
}

// New builds the dispatcher, applying defaults.
func New(cfg Config) *Dispatcher {
	if cfg.MaxResponseBytes < 0 || cfg.MaxResponseBytes > maxResponseBytes {
		cfg.MaxResponseBytes = 0
	}

	if cfg.Endpoint == "" {
		cfg.Endpoint = DefaultEndpoint
	}

	if cfg.Index == "" {
		cfg.Index = DefaultIndex
	}

	if cfg.TimeField == "" {
		cfg.TimeField = DefaultTimeField
	}

	if cfg.Size == 0 {
		cfg.Size = DefaultSize
	}

	if cfg.Timeout == 0 {
		cfg.Timeout = defaultTimeout
	}

	return &Dispatcher{
		Base:   dispatcher.Base{},
		cfg:    cfg,
		client: &http.Client{Timeout: cfg.Timeout},
	}
}

// ValidateLogOptions checks whether a shard can return enough ordered candidates.
func (d *Dispatcher) ValidateLogOptions(options *qdata.LogOptions) error {
	limit := options.GetLimit()
	if limit < 0 || limit > int64(d.cfg.Size) || d.cfg.MaxRecords > 0 && limit > int64(d.cfg.MaxRecords) {
		return qerror.New(qerror.CodeInvalidArgument, "elasticsearchdispatcher: log limit exceeds backend bounds")
	}

	switch options.GetDirection() {
	case "", "backward", "forward":
		return nil
	default:
		return qerror.New(qerror.CodeInvalidArgument, "elasticsearchdispatcher: invalid log direction")
	}
}

// Dispatch executes the query and returns a logs result.
func (d *Dispatcher) Dispatch(ctx context.Context, query *qdata.Query) (*qdata.Result, error) {
	body, err := d.buildBody(query)
	if err != nil {
		return nil, err
	}

	endpoint := strings.TrimRight(d.cfg.Endpoint, "/") + "/" + d.cfg.Index + "/_search"

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(body))
	if err != nil {
		return nil, qerror.New(qerror.CodeInternal, "elasticsearchdispatcher: build request: %v", err)
	}

	req.Header.Set("Content-Type", "application/json")

	if d.cfg.Username != "" {
		req.SetBasicAuth(d.cfg.Username, d.cfg.Password)
	}

	resp, err := d.client.Do(req)
	if err != nil {
		return nil, qerror.UpstreamTransportError(err)
	}

	defer func() { _ = resp.Body.Close() }()

	payload, err := d.readResponseBody(resp.Body)
	if err != nil {
		return nil, err
	}

	if resp.StatusCode != http.StatusOK {
		return nil, qerror.UpstreamHTTPError(resp.StatusCode, payload)
	}

	return d.parseResponse(payload)
}

func (d *Dispatcher) readResponseBody(reader io.Reader) ([]byte, error) {
	limit := d.cfg.MaxResponseBytes
	if limit == 0 {
		limit = maxResponseBytes
	}

	payload, err := io.ReadAll(io.LimitReader(reader, limit+1))
	if err != nil {
		return nil, qerror.UpstreamTransportError(err)
	}

	if int64(len(payload)) > limit {
		if d.cfg.MaxResponseBytes > 0 {
			return nil, qerror.New(qerror.CodeResourceExhausted, "result exceeds max_response_bytes (%d)", limit)
		}

		return nil, qerror.New(qerror.CodeUnavailable, "upstream response exceeds %d bytes", maxResponseBytes)
	}

	return payload, nil
}

// queryClause renders the query's structured plan to an Elasticsearch query
// object. The plan is the query (design note #10, Phase 3); a query without one
// is rejected.
func queryClause(query *qdata.Query) (map[string]any, error) {
	plan := query.GetPlan()
	if plan == nil {
		return nil, qerror.New(qerror.CodeInvalidArgument, "elasticsearchdispatcher: query has no plan")
	}

	return planToESQuery(plan)
}

// buildBody encodes the _search request body: the plan-derived query, bounded by
// the query's time range on the configured time field, sorted in the requested direction and
// capped at the configured size.
func (d *Dispatcher) buildBody(query *qdata.Query) ([]byte, error) {
	err := qdata.ValidateQueryModifiers(query.GetModifier())
	if err != nil {
		return nil, qerror.New(qerror.CodeInvalidArgument, "elasticsearchdispatcher: %v", err)
	}

	filter, err := queryClause(query)
	if err != nil {
		return nil, err
	}

	must := []any{filter}

	if rng := timeRange(query, d.cfg.TimeField); rng != nil {
		must = append(must, rng)
	}

	// unmapped_type keeps the sort from erroring when the time field is missing
	// from an index in the pattern (ES treats an unmapped field as empty instead
	// of failing the whole search).
	options := query.GetLogOptions()

	err = d.ValidateLogOptions(options)
	if err != nil {
		return nil, err
	}

	order := "desc"
	if options.GetDirection() == "forward" {
		order = "asc"
	}

	size := int64(d.cfg.Size)
	if options.GetLimit() > 0 {
		size = options.GetLimit()
	}

	sortField := map[string]any{"order": order, "unmapped_type": "date"}

	body := map[string]any{
		"size":  size,
		"query": map[string]any{"bool": map[string]any{"must": must}},
		"sort":  []any{map[string]any{d.cfg.TimeField: sortField}},
	}

	encoded, err := json.Marshal(body)
	if err != nil {
		return nil, qerror.New(qerror.CodeInternal, "elasticsearchdispatcher: encode request: %v", err)
	}

	return encoded, nil
}

// timeRange builds a range filter on timeField from the query's bounds, or nil
// when no bound is set.
func timeRange(query *qdata.Query, timeField string) map[string]any {
	bounds := map[string]any{}

	window := query.GetRange()
	if start := window.GetStart(); start != nil {
		key := "gte"
		if window.GetStartExclusive() {
			key = "gt"
		}

		bounds[key] = start.AsTime().UTC().Format(time.RFC3339Nano)
	}

	if end := window.GetEnd(); end != nil {
		key := "lte"
		if window.GetEndExclusive() {
			key = "lt"
		}

		bounds[key] = end.AsTime().UTC().Format(time.RFC3339Nano)
	}

	if len(bounds) == 0 {
		return nil
	}

	return map[string]any{"range": map[string]any{timeField: bounds}}
}

// ---- Elasticsearch JSON response model ----
//
// Elasticsearch hit metadata uses leading-underscore field names (_index, _id,
// _source) that no struct tag can express in camelCase, so each hit is decoded
// as a raw map and its fields pulled out by key.

// esHits mirrors the "hits" object of an _search response.
type esHits struct {
	Total json.RawMessage              `json:"total"`
	Hits  []map[string]json.RawMessage `json:"hits"`
}

// parseResponse converts an Elasticsearch _search body into a qdata logs Result.
// A 200 response can still be partial (some shards failed, or the search timed
// out); those are surfaced as feedback warnings so the truncated result is not
// mistaken for a complete one.
//
// The response is decoded via a generic envelope rather than a tagged struct
// because the partial-result fields use snake_case / underscore names that no
// camelCase struct tag can express. For reference, the relevant _search shape is:
//
//	{
//	  "timed_out": false,
//	  "_shards": { "total": 5, "successful": 5, "failed": 0 },
//	  "hits": { "hits": [ { "_index": ..., "_id": ..., "_source": {...} } ] }
//	}
func (d *Dispatcher) parseResponse(body []byte) (*qdata.Result, error) {
	var envelope map[string]json.RawMessage

	err := json.Unmarshal(body, &envelope)
	if err != nil {
		return nil, qerror.New(qerror.CodeUnavailable, "elasticsearchdispatcher: decode response: %v", err)
	}

	var hits esHits

	err = json.Unmarshal(envelope["hits"], &hits)
	if err != nil {
		return nil, qerror.New(qerror.CodeUnavailable, "elasticsearchdispatcher: decode hits: %v", err)
	}

	if d.cfg.MaxRecords > 0 && len(hits.Hits) > d.cfg.MaxRecords {
		return nil, qerror.New(qerror.CodeResourceExhausted, "result exceeds max_records (%d)", d.cfg.MaxRecords)
	}

	metadata, err := parseSearchMetadata(envelope, hits.Total)
	if err != nil {
		return nil, err
	}

	logs := &qdata.Logs{SearchMetadata: metadata}
	for _, hit := range hits.Hits {
		logs.Records = append(logs.Records, d.hitToRecord(hit))
	}

	result := &qdata.Result{Signal: qdata.SignalLogs, Data: &qdatav1.Result_Logs{Logs: logs}}
	surfacePartialResults(result, metadata)

	return result, nil
}

// surfacePartialResults emits feedback warnings for the _search partial-result
// signals (timed_out, _shards.failed), which a 200 response can still carry.
func surfacePartialResults(result *qdata.Result, metadata *qdata.SearchMetadata) {
	if metadata.GetTimedOut() {
		qdata.Warn(result, "upstream_timeout",
			"elasticsearch reported the search timed out; results may be partial", "elasticsearch")
	}

	shards := metadata.GetShards()
	if shards.GetFailed() > 0 {
		qdata.Warn(result, "shard_failure",
			fmt.Sprintf("elasticsearch reported %d of %d shards failed; results may be partial",
				shards.GetFailed(), shards.GetTotal()), "elasticsearch")
	}
}

func parseSearchMetadata(envelope map[string]json.RawMessage, total json.RawMessage) (*qdata.SearchMetadata, error) {
	metadata := &qdata.SearchMetadata{}
	for key, target := range map[string]any{"timed_out": &metadata.TimedOut, "_shards": &metadata.Shards} {
		if raw := envelope[key]; len(raw) > 0 {
			err := json.Unmarshal(raw, target)
			if err != nil {
				return nil, qerror.New(qerror.CodeUnavailable, "elasticsearchdispatcher: decode %s: %v", key, err)
			}
		}
	}

	total = bytes.TrimSpace(total)
	if len(total) == 0 || bytes.Equal(total, []byte("null")) {
		return metadata, nil
	}

	decoded, err := parseSearchTotal(total)
	if err != nil {
		return nil, err
	}

	metadata.Total = decoded

	return metadata, nil
}

func parseSearchTotal(total json.RawMessage) (*qdata.SearchTotal, error) {
	decoded := &qdata.SearchTotal{}

	var err error
	if total[0] == '{' {
		err = json.Unmarshal(total, decoded)
	} else {
		decoded.Relation = "eq"
		err = json.Unmarshal(total, &decoded.Value)
	}

	if err != nil || decoded.Value == nil || decoded.GetValue() < 0 {
		return nil, qerror.New(qerror.CodeUnavailable, "elasticsearchdispatcher: invalid hit total")
	}

	switch decoded.GetRelation() {
	case "eq", "gte":
	default:
		return nil, qerror.New(qerror.CodeUnavailable, "elasticsearchdispatcher: invalid total relation")
	}

	return decoded, nil
}

// hitToRecord maps one search hit to a LogRecord: the timestamp comes from the
// configured time field, the body from a "message" field when present (else the
// raw source), and every source field becomes an attribute.
func (d *Dispatcher) hitToRecord(hit map[string]json.RawMessage) *qdata.LogRecord {
	source := decodeSource(hit["_source"])
	message, _ := source["message"].(string)

	attrs := &qdata.KeyValueList{}
	for key, value := range source {
		qdata.AttrPutString(attrs, key, stringify(value))
	}

	qdata.AttrPutString(attrs, "_index", rawString(hit["_index"]))
	qdata.AttrPutString(attrs, "_id", rawString(hit["_id"]))

	stamp := recordTime(source, d.cfg.TimeField)

	return &qdata.LogRecord{
		Start:       stamp,
		End:         stamp,
		Severity:    qdatav1.Severity_SEVERITY_UNSPECIFIED,
		Body:        qdata.Str(message),
		TraceId:     nestedString(source, "trace", "id"),
		SpanId:      nestedString(source, "span", "id"),
		Fingerprint: "",
		Sampling:    0,
		Attributes:  attrs,
	}
}

// decodeSource unmarshals a hit's _source, preserving numeric precision:
// UseNumber keeps JSON numbers as json.Number rather than float64, so a large
// `long` field is not silently rounded through a float.
func decodeSource(raw json.RawMessage) map[string]any {
	if len(raw) == 0 {
		return nil
	}

	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()

	var source map[string]any

	err := decoder.Decode(&source)
	if err != nil {
		return nil
	}

	return source
}

// nestedString resolves parent.child from the source, accepting both the ECS
// nested-object form ({"trace":{"id":...}}) and a flat dotted key
// ("trace.id"), returning "" when neither is present.
func nestedString(source map[string]any, parent, child string) string {
	if nested, ok := source[parent].(map[string]any); ok {
		return stringify(nested[child])
	}

	return stringify(source[parent+"."+child])
}

// rawString decodes a raw JSON string field, returning "" when absent or not a
// string.
func rawString(raw json.RawMessage) string {
	var out string

	_ = json.Unmarshal(raw, &out)

	return out
}

// recordTime reads the configured time field, falling back to the current time
// when absent or unparseable.
func recordTime(source map[string]any, timeField string) *timestamppb.Timestamp {
	parsed, ok := parseTimeValue(source[timeField])
	if !ok {
		return timestamppb.New(time.Now())
	}

	return timestamppb.New(parsed)
}

// parseTimeValue reads a time field as either an RFC3339(Nano) string or a
// numeric epoch value. A bare number is interpreted as epoch milliseconds, which
// is Elasticsearch's default numeric date format (epoch_millis).
func parseTimeValue(value any) (time.Time, bool) {
	switch typed := value.(type) {
	case string:
		parsed, err := time.Parse(time.RFC3339Nano, typed)
		if err != nil {
			return time.Time{}, false
		}

		return parsed, true
	case json.Number:
		millis, err := typed.Float64()
		if err != nil {
			return time.Time{}, false
		}

		return time.UnixMilli(int64(millis)), true
	default:
		return time.Time{}, false
	}
}

// stringify renders a JSON-decoded value as a string for use as an attribute or
// body. Strings pass through; other scalars are formatted; composites are
// re-encoded as JSON.
func stringify(value any) string {
	switch typed := value.(type) {
	case nil:
		return ""
	case string:
		return typed
	case bool:
		return strconv.FormatBool(typed)
	case json.Number:
		return typed.String()
	case float64:
		return strconv.FormatFloat(typed, 'f', -1, 64)
	default:
		encoded, err := json.Marshal(typed)
		if err != nil {
			return ""
		}

		return string(encoded)
	}
}

// Package lokidispatcher renders a qdata Query to the Grafana Loki HTTP query
// API, executes it against an upstream, and parses the JSON response back into a
// qdata Result. It is the storage-facing stage of the pipeline for logs, the
// counterpart of the prometheusdispatcher for metrics.
package lokidispatcher

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/url"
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
const DefaultEndpoint = "http://localhost:3100"

// DefaultTenantHeader is forwarded to the upstream to scope multi-tenant reads;
// Loki reads the tenant id from this header.
const DefaultTenantHeader = "X-Scope-OrgID"

// DefaultLimit bounds the number of log entries requested when unset.
const DefaultLimit = 100

// DefaultDirection is the scan direction Loki uses when unset; "backward"
// returns the most recent lines first, matching Loki's own default.
const DefaultDirection = directionBackward

// defaultTimeout bounds each upstream request when the config leaves it unset.
const defaultTimeout = 30 * time.Second

// maxResponseBytes bounds the decoded body before JSON parsing.
const maxResponseBytes = 16 << 20

// defaultRangeLookback is the start-to-end window used when a range query
// arrives with no start bound set.
const defaultRangeLookback = time.Hour

const (
	// floatBitSize is the bit size used for float parsing/formatting.
	floatBitSize = 64
	// fullPrecision asks strconv to use the minimal digits round-tripping the value.
	fullPrecision = -1
	// entryFields is the length of a Loki stream [unixNano, line] entry pair.
	entryFields = 2
)

// Config configures the upstream Loki.
type Config struct {
	MaxResponseBytes int64 `mapstructure:"max_response_bytes"`
	MaxSeries        int   `mapstructure:"max_series"`
	MaxSamples       int   `mapstructure:"max_samples"`
	MaxRecords       int   `mapstructure:"max_records"`
	// Endpoint is the upstream base URL, e.g. http://localhost:3100.
	Endpoint string `mapstructure:"endpoint"`
	// TenantHeader is the header used to forward the resolved tenant id.
	TenantHeader string `mapstructure:"tenant_header"`
	// Timeout bounds each upstream request; defaults to 30s.
	Timeout time.Duration `mapstructure:"timeout"`
	// Limit caps the number of log entries returned; defaults to 100.
	Limit int `mapstructure:"limit"`
	// Direction is the scan direction, "forward" or "backward"; defaults to
	// "backward".
	Direction string `mapstructure:"direction"`
}

// Dispatcher talks to an upstream Loki.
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

	if cfg.TenantHeader == "" {
		cfg.TenantHeader = DefaultTenantHeader
	}

	if cfg.Timeout == 0 {
		cfg.Timeout = defaultTimeout
	}

	if cfg.Limit == 0 {
		cfg.Limit = DefaultLimit
	}

	if cfg.Direction == "" {
		cfg.Direction = DefaultDirection
	}

	return &Dispatcher{
		Base:   dispatcher.Base{},
		cfg:    cfg,
		client: &http.Client{Timeout: cfg.Timeout},
	}
}

// ValidateLogOptions checks the request against the same bounds used for dispatch.
func (d *Dispatcher) ValidateLogOptions(options *qdata.LogOptions) error {
	return d.applyLogOptions(options, make(url.Values))
}

// Dispatch executes the query and returns a logs (or metrics) result.
func (d *Dispatcher) Dispatch(ctx context.Context, query *qdata.Query) (*qdata.Result, error) {
	logQL, err := queryText(query)
	if err != nil {
		return nil, err
	}

	endpoint, form, err := d.buildRequest(query, logQL)
	if err != nil {
		return nil, err
	}

	err = d.applyLogOptions(query.GetLogOptions(), form)
	if err != nil {
		return nil, err
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, strings.NewReader(form.Encode()))
	if err != nil {
		return nil, qerror.New(qerror.CodeInternal, "lokidispatcher: build request: %v", err)
	}

	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")

	if tenantID := qdata.TenantID(query); tenantID != "" {
		req.Header.Set(d.cfg.TenantHeader, tenantID)
	}

	resp, err := d.client.Do(req)
	if err != nil {
		return nil, qerror.UpstreamTransportError(err)
	}

	defer func() { _ = resp.Body.Close() }()

	body, err := d.readResponseBody(resp.Body)
	if err != nil {
		return nil, err
	}

	if resp.StatusCode != http.StatusOK {
		return nil, qerror.UpstreamHTTPError(resp.StatusCode, body)
	}

	return d.parseResponse(body)
}

func (d *Dispatcher) readResponseBody(reader io.Reader) ([]byte, error) {
	limit := d.cfg.MaxResponseBytes
	if limit == 0 {
		limit = maxResponseBytes
	}

	body, err := io.ReadAll(io.LimitReader(reader, limit+1))
	if err != nil {
		return nil, qerror.UpstreamTransportError(err)
	}

	if int64(len(body)) > limit {
		if d.cfg.MaxResponseBytes > 0 {
			return nil, qerror.New(qerror.CodeResourceExhausted, "result exceeds max_response_bytes (%d)", limit)
		}

		return nil, qerror.New(qerror.CodeUnavailable, "upstream response exceeds %d bytes", maxResponseBytes)
	}

	return body, nil
}

// queryText renders the query's structured plan to LogQL. The plan is the query
// (design note #10, Phase 3); a query without one is rejected.
func queryText(query *qdata.Query) (string, error) {
	err := qdata.ValidateQueryModifiers(query.GetModifier())
	if err != nil {
		return "", qerror.New(qerror.CodeInvalidArgument, "lokidispatcher: %v", err)
	}

	plan := query.GetPlan()
	if plan == nil {
		return "", qerror.New(qerror.CodeInvalidArgument, "lokidispatcher: query has no plan")
	}

	return planToLogQL(plan)
}

func exclusiveBounds(window *qdata.TimeRange) bool {
	return window.GetStartExclusive() || window.GetEndExclusive()
}

// buildRequest picks the instant vs range endpoint and encodes the form.
func (d *Dispatcher) buildRequest(query *qdata.Query, logQL string) (string, url.Values, error) {
	if exclusiveBounds(query.GetRange()) {
		return "", nil, qerror.New(qerror.CodeInvalidArgument, "lokidispatcher: exclusive bounds are unsupported")
	}

	base := strings.TrimRight(d.cfg.Endpoint, "/")
	form := url.Values{}
	form.Set("query", logQL)
	form.Set("limit", strconv.Itoa(d.cfg.Limit))
	form.Set("direction", d.cfg.Direction)

	window := query.GetRange()
	for _, bound := range []*timestamppb.Timestamp{window.GetStart(), window.GetEnd()} {
		if bound != nil {
			err := bound.CheckValid()
			if err != nil {
				return "", nil, qerror.New(qerror.CodeInvalidArgument, "lokidispatcher: invalid timestamp: %v", err)
			}
		}
	}

	end := time.Now()
	if stamp := window.GetEnd(); stamp != nil {
		end = stamp.AsTime()
	}

	if query.GetContext() == qdata.ContextRange {
		start := end.Add(-defaultRangeLookback)
		if stamp := window.GetStart(); stamp != nil {
			start = stamp.AsTime()
		}

		err := setTimestamp(form, "start", start)
		if err != nil {
			return "", nil, err
		}

		if step := query.GetStep().AsDuration(); step > 0 {
			form.Set("step", formatStep(step))
		}

		return base + "/loki/api/v1/query_range", form, setTimestamp(form, "end", end)
	}

	return base + "/loki/api/v1/query", form, setTimestamp(form, "time", end)
}

func setTimestamp(form url.Values, field string, instant time.Time) error {
	const secondsDigits = 10

	nanos := instant.UnixNano()
	if !time.Unix(0, nanos).Equal(instant) {
		return qerror.New(qerror.CodeInvalidArgument, "lokidispatcher: %s timestamp does not fit Unix nanoseconds", field)
	}

	value := strconv.FormatInt(nanos, 10)
	if nanos != 0 && len(value) <= secondsDigits {
		// Loki interprets short integers as Unix seconds.
		value = instant.UTC().Format(time.RFC3339Nano)
	}

	form.Set(field, value)

	return nil
}

func formatStep(step time.Duration) string {
	return strconv.FormatFloat(step.Seconds(), 'f', fullPrecision, floatBitSize)
}

// ---- Loki JSON response model ----

type lokiResponse struct {
	Status string   `json:"status"`
	Data   lokiData `json:"data"`
}

type lokiData struct {
	ResultType string          `json:"resultType"`
	Result     json.RawMessage `json:"result"`
}

type lokiStream struct {
	Stream json.RawMessage `json:"stream"`
	// Values entries are [unixNano, line] and, on Loki 3.x, may carry a third
	// element: an object of structured metadata. Decoding each element as a raw
	// message tolerates that extra element instead of failing the whole response.
	Values [][]json.RawMessage `json:"values"`
}

type lokiMetric struct {
	Metric map[string]string `json:"metric"`
	Value  []any             `json:"value"`
	Values [][]any           `json:"values"`
}

// parseResponse converts a Loki JSON body into a qdata Result: streams become a
// logs payload; matrix/vector (from LogQL metric queries) become metrics.
func (d *Dispatcher) parseResponse(body []byte) (*qdata.Result, error) {
	var resp lokiResponse

	err := json.Unmarshal(body, &resp)
	if err != nil {
		return nil, qerror.New(qerror.CodeUnavailable, "lokidispatcher: decode response: %v", err)
	}

	if resp.Status != "success" {
		return nil, qerror.UpstreamHTTPError(http.StatusOK, body)
	}

	switch resp.Data.ResultType {
	case "streams":
		return d.streamsResult(resp.Data.Result)
	case "matrix", "vector":
		return d.metricsResult(resp.Data.Result, resp.Data.ResultType)
	default:
		return nil, qerror.New(qerror.CodeUnavailable, "lokidispatcher: unsupported result type %q", resp.Data.ResultType)
	}
}

func (d *Dispatcher) streamsResult(raw json.RawMessage) (*qdata.Result, error) {
	var streams []lokiStream

	err := json.Unmarshal(raw, &streams)
	if err != nil {
		return nil, qerror.New(qerror.CodeUnavailable, "lokidispatcher: decode streams: %v", err)
	}

	err = d.validateStreams(streams)
	if err != nil {
		return nil, err
	}

	logs := &qdata.Logs{}

	for _, stream := range streams {
		labels := &qdata.KeyValueList{}
		if stream.Stream != nil && !mergeMetadata(stream.Stream, labels) {
			return nil, qerror.New(qerror.CodeUnavailable, "lokidispatcher: malformed stream labels")
		}

		for _, entry := range stream.Values {
			record := entryToRecord(entry, labels)
			if record == nil {
				return nil, qerror.New(qerror.CodeUnavailable, "lokidispatcher: malformed stream entry")
			}

			logs.Records = append(logs.Records, record)
		}
	}

	return &qdata.Result{Signal: qdata.SignalLogs, Data: &qdatav1.Result_Logs{Logs: logs}}, nil
}

func (d *Dispatcher) validateStreams(streams []lokiStream) error {
	if streams == nil {
		return qerror.New(qerror.CodeUnavailable, "lokidispatcher: expected a stream result array")
	}

	records := 0

	for _, stream := range streams {
		if stream.Values == nil {
			return qerror.New(qerror.CodeUnavailable, "lokidispatcher: expected a stream values array")
		}

		records += len(stream.Values)
		if d.cfg.MaxRecords > 0 && records > d.cfg.MaxRecords {
			return qerror.New(qerror.CodeResourceExhausted, "result exceeds max_records (%d)", d.cfg.MaxRecords)
		}
	}

	return nil
}

// entryToRecord converts a Loki [unixNano, line, {structured_metadata}?] entry
// into a LogRecord. Each record gets its own attribute list (a clone of the
// stream labels plus any per-entry structured metadata) so downstream mutation
// of one record never aliases the others in the stream.
func entryToRecord(entry []json.RawMessage, labels *qdata.KeyValueList) *qdata.LogRecord {
	if len(entry) < entryFields || len(entry) > entryFields+1 {
		return nil
	}

	var nanoStr string

	err := json.Unmarshal(entry[0], &nanoStr)
	if err != nil {
		return nil
	}

	nanos, err := strconv.ParseInt(nanoStr, 10, 64)
	if err != nil {
		return nil
	}

	var line *string

	err = json.Unmarshal(entry[1], &line)
	if err != nil || line == nil {
		return nil
	}

	attrs := cloneAttrs(labels)
	if len(entry) > entryFields && !mergeMetadata(entry[entryFields], attrs) {
		return nil
	}

	stamp := timestamppb.New(time.Unix(0, nanos))

	return &qdata.LogRecord{
		Start:       stamp,
		End:         stamp,
		Severity:    qdatav1.Severity_SEVERITY_UNSPECIFIED,
		Body:        qdata.Str(*line),
		TraceId:     "",
		SpanId:      "",
		Fingerprint: "",
		Sampling:    0,
		Attributes:  attrs,
	}
}

// cloneAttrs copies a KeyValueList into a fresh list with its own KeyValue
// entries, so appending/replacing/deleting on the copy never mutates the
// original (or any sibling clone). Value pointers are shared because qdata
// treats a Value as immutable — mutation replaces the pointer, never its fields.
func cloneAttrs(base *qdata.KeyValueList) *qdata.KeyValueList {
	out := &qdata.KeyValueList{}
	for _, kv := range base.GetValues() {
		qdata.AttrPut(out, kv.GetKey(), kv.GetValue())
	}

	return out
}

func (d *Dispatcher) metricsResult(raw json.RawMessage, resultType string) (*qdata.Result, error) {
	var samples []lokiMetric

	err := json.Unmarshal(raw, &samples)
	if err != nil {
		return nil, qerror.New(qerror.CodeUnavailable, "lokidispatcher: decode %s: %v", resultType, err)
	}

	if samples == nil {
		return nil, qerror.New(qerror.CodeUnavailable, "lokidispatcher: expected a metric result array")
	}

	err = d.checkSamples(samples)
	if err != nil {
		return nil, err
	}

	metrics := &qdata.Metrics{}

	for _, sample := range samples {
		series := &qdata.MetricSeries{
			Name:                "",
			Type:                qdata.MetricUnknown,
			Attributes:          &qdata.KeyValueList{},
			TemporalAggregation: "",
			GroupAggregation:    "",
			Step:                nil,
			TemporalBoundaries:  nil,
			Points:              nil,
		}

		for key, value := range sample.Metric {
			qdata.AttrPutString(series.Attributes, key, value)
		}

		points, decodeErr := dispatcher.DecodeMetricPoints(resultType, sample.Value, sample.Values)
		if decodeErr != nil {
			return nil, qerror.New(qerror.CodeUnavailable, "lokidispatcher: %v", decodeErr)
		}

		series.Points = points
		metrics.Series = append(metrics.Series, series)
	}

	return &qdata.Result{Signal: qdata.SignalMetrics, Data: &qdatav1.Result_Metrics{Metrics: metrics}}, nil
}

func (d *Dispatcher) checkSamples(samples []lokiMetric) error {
	if d.cfg.MaxSeries > 0 && len(samples) > d.cfg.MaxSeries {
		return qerror.New(qerror.CodeResourceExhausted, "result exceeds max_series (%d)", d.cfg.MaxSeries)
	}

	points := 0
	for _, sample := range samples {
		points += len(sample.Values)
		if len(sample.Value) > 0 {
			points++
		}

		if d.cfg.MaxSamples > 0 && points > d.cfg.MaxSamples {
			return qerror.New(qerror.CodeResourceExhausted, "result exceeds max_samples (%d)", d.cfg.MaxSamples)
		}
	}

	return nil
}

func (d *Dispatcher) applyLogOptions(options *qdata.LogOptions, form url.Values) error {
	limit := options.GetLimit()
	if limit < 0 || limit > int64(d.cfg.Limit) {
		return qerror.New(qerror.CodeInvalidArgument, "lokidispatcher: limit must be between 1 and %d", d.cfg.Limit)
	}

	if limit > 0 {
		form.Set("limit", strconv.FormatInt(limit, 10))
	}

	switch direction := options.GetDirection(); direction {
	case "":
	case directionForward, directionBackward:
		form.Set("direction", direction)
	default:
		return qerror.New(qerror.CodeInvalidArgument, "lokidispatcher: invalid direction %q", direction)
	}

	return nil
}

func mergeMetadata(raw json.RawMessage, attrs *qdata.KeyValueList) bool {
	var metadata map[string]*string

	err := json.Unmarshal(raw, &metadata)
	if err != nil || metadata == nil {
		return false
	}

	for key, value := range metadata {
		if value == nil {
			return false
		}

		qdata.AttrPutString(attrs, key, *value)
	}

	return true
}

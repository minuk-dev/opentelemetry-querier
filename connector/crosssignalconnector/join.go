package crosssignalconnector

import (
	"context"
	"errors"
	"slices"
	"strconv"
	"strings"

	qdatav1 "github.com/minuk-dev/opentelemetry-querier/gen/qdata/v1"
	"github.com/minuk-dev/opentelemetry-querier/qdata"
	"github.com/minuk-dev/opentelemetry-querier/qerror"
)

// Synthetic column names added when normalizing a single-signal Result to a
// relational Table.
const (
	metricNameColumn  = "__name__"
	metricValueColumn = "value"
	logBodyColumn     = "body"
	floatFmt          = -1
	floatBit          = 64
	decimalBase       = 10
	maxJoinRows       = 10_000
)

// resultToTable normalizes a single-signal backend Result into a relational
// Table so results of different signals can be joined uniformly. Metrics become
// one row per series (labels + latest value), logs one row per record (attributes
// + body); a Table result passes through (with its schema completed). Other
// payloads fail closed. A range metrics series is reduced to its latest point; a
// side-channel warning records the truncation so it is not silent.
func resultToTable(signal qdata.Signal, result *qdata.Result) (*qdata.Table, error) {
	switch data := result.GetData().(type) {
	case *qdatav1.Result_Metrics:
		warnIfTruncated(result, data.Metrics)

		return rowsToTable(metricRows(data.Metrics)), nil
	case *qdatav1.Result_Logs:
		return rowsToTable(logRows(data.Logs)), nil
	case *qdatav1.Result_Table:
		return completeSchema(data.Table), nil
	default:
		return nil, qerror.New(qerror.CodeInvalidArgument,
			"crosssignalconnector: cannot join signal %s result (unsupported payload)", signal)
	}
}

// warnIfTruncated records a side-channel notification when a series carries more
// than one point, since only the latest is kept in the relational form.
func warnIfTruncated(result *qdata.Result, metrics *qdata.Metrics) {
	for _, series := range metrics.GetSeries() {
		if len(series.GetPoints()) > 1 {
			qdata.Warn(result, "series_truncated",
				"cross-signal join keeps only each series' latest point", "crosssignalconnector")

			return
		}
	}
}

func metricRows(metrics *qdata.Metrics) []*qdata.Row {
	rows := make([]*qdata.Row, 0, len(metrics.GetSeries()))
	columns := map[string]struct{}{}

	for _, series := range metrics.GetSeries() {
		for _, attr := range series.GetAttributes().GetValues() {
			columns[attr.GetKey()] = struct{}{}
		}
	}

	valueLabel := allocateAlias(columns, metricValueColumn, qdata.ShadowedLabelPrefix)

	for _, series := range metrics.GetSeries() {
		kvl := cloneAttrs(series.GetAttributes())

		// A series that already carries a __name__ label keeps it; otherwise the
		// series name fills the synthetic column (never clobbering a real label).
		if name := series.GetName(); name != "" {
			if _, exists := qdata.AttrGet(kvl, metricNameColumn); !exists {
				qdata.AttrPut(kvl, metricNameColumn, qdata.Str(name))
			}
		}

		putSample(kvl, latestValue(series), valueLabel)
		rows = append(rows, &qdata.Row{Values: kvl})
	}

	return rows
}

// putSample stores the metric sample under the reserved value column. A series
// label literally named "value" would otherwise be clobbered, so it is moved to
// a prefixed column first — both survive and the value column keeps a
// stable name for downstream readers.
func putSample(kvl *qdata.KeyValueList, sample *qdata.Value, valueLabel string) {
	if label, ok := qdata.AttrGet(kvl, metricValueColumn); ok {
		qdata.AttrDelete(kvl, metricValueColumn)
		qdata.AttrPut(kvl, valueLabel, label)
	}

	qdata.AttrPut(kvl, metricValueColumn, sample)
}

func logRows(logs *qdata.Logs) []*qdata.Row {
	rows := make([]*qdata.Row, 0, len(logs.GetRecords()))

	columns := map[string]struct{}{}

	for _, record := range logs.GetRecords() {
		for _, attr := range record.GetAttributes().GetValues() {
			columns[attr.GetKey()] = struct{}{}
		}
	}

	bodyLabel := allocateAlias(columns, logBodyColumn, qdata.ShadowedLabelPrefix)

	for _, record := range logs.GetRecords() {
		kvl := cloneAttrs(record.GetAttributes())
		if label, ok := qdata.AttrGet(kvl, logBodyColumn); ok {
			qdata.AttrDelete(kvl, logBodyColumn)
			qdata.AttrPut(kvl, bodyLabel, label)
		}

		qdata.AttrPut(kvl, logBodyColumn, record.GetBody())
		rows = append(rows, &qdata.Row{Values: kvl})
	}

	return rows
}

// latestValue returns the last point's value of a series, or an unset Value when
// the series has no points. The relational join is instant-oriented: a range
// series is intentionally reduced to its latest point (warnIfTruncated flags it).
// A per-step representation is out of scope (issue #52).
func latestValue(series *qdata.MetricSeries) *qdata.Value {
	points := series.GetPoints()
	if len(points) == 0 {
		return &qdata.Value{}
	}

	return points[len(points)-1].GetValue()
}

func cloneAttrs(attrs *qdata.KeyValueList) *qdata.KeyValueList {
	out := &qdata.KeyValueList{}
	for _, kv := range attrs.GetValues() {
		qdata.AttrPut(out, kv.GetKey(), kv.GetValue())
	}

	return out
}

// rowsToTable derives the column schema as the union of the rows' keys, in first-
// seen order, so the Table is self-describing.
func rowsToTable(rows []*qdata.Row) *qdata.Table {
	return &qdata.Table{Columns: unionColumns(nil, rows), Rows: rows}
}

// completeSchema keeps a passthrough Table's declared columns but appends any row
// key missing from them, so the clash-detection invariant (schema ⊇ row keys)
// that mergeRow/mergedColumns rely on holds even for upstream-built tables.
func completeSchema(table *qdata.Table) *qdata.Table {
	return &qdata.Table{Columns: unionColumns(table.GetColumns(), table.GetRows()), Rows: table.GetRows()}
}

// unionColumns returns declared columns (in order) plus any row key not already
// present, in first-seen order.
func unionColumns(declared []string, rows []*qdata.Row) []string {
	columns := slices.Clone(declared)
	seen := toSet(declared)

	for _, row := range rows {
		for _, kv := range row.GetValues().GetValues() {
			if _, ok := seen[kv.GetKey()]; !ok {
				seen[kv.GetKey()] = struct{}{}
				columns = append(columns, kv.GetKey())
			}
		}
	}

	return columns
}

// joinMode is how a BinaryOp combines the two sides relationally.
type joinMode int

const (
	joinInner joinMode = iota // AND: rows present on both sides, columns merged.
	joinAnti                  // UNLESS: left rows with no matching right row.
)

// joinModeFor maps a cross-signal BinaryOp operator to a relational join mode.
// Only the set operators AND/UNLESS have a well-defined relational meaning here;
// arithmetic, comparison and OR (union of heterogeneous schemas) fail closed
// rather than silently degrading to an inner join.
func joinModeFor(operator qdatav1.BinOp) (joinMode, error) {
	mode, ok := map[qdatav1.BinOp]joinMode{
		qdatav1.BinOp_BIN_OP_AND:    joinInner,
		qdatav1.BinOp_BIN_OP_UNLESS: joinAnti,
	}[operator]
	if !ok {
		return joinInner, qerror.New(qerror.CodeInvalidArgument,
			"crosssignalconnector: cross-signal operator %s is not a supported join (use AND or UNLESS)", operator)
	}

	return mode, nil
}

// joinTables joins two normalized tables per the BinaryOp's matching and mode.
func joinTables(
	ctx context.Context, left, right *qdata.Table, matching *qdatav1.VectorMatch, mode joinMode, limit int,
) (*qdata.Table, error) {
	keys, err := resolveKeys(left, right, matching)
	if err != nil {
		return nil, err
	}

	index, err := indexRows(ctx, right.GetRows(), keys)
	if err != nil {
		return nil, err
	}

	if mode == joinAnti {
		return antiJoin(ctx, left, keys, index, limit)
	}

	return innerJoin(ctx, left, right, keys, index, limit)
}

// resolveKeys picks the equijoin columns: the explicit `on` list; else the shared
// columns minus any `ignoring` labels; failing closed when nothing usable remains
// (a cross product of metrics × logs is meaningless).
func resolveKeys(left, right *qdata.Table, matching *qdatav1.VectorMatch) ([]string, error) {
	if on := matching.GetOn(); len(on) > 0 {
		return on, nil
	}

	keys := sharedColumns(left, right)
	if ignoring := matching.GetIgnoring(); len(ignoring) > 0 {
		keys = removeAll(keys, ignoring)
	}

	if len(keys) == 0 {
		return nil, qerror.New(qerror.CodeInvalidArgument,
			"crosssignalconnector: no join key (sides share no columns after `ignoring`, and no `on` was given)")
	}

	return keys, nil
}

func innerJoin(
	ctx context.Context, left, right *qdata.Table, keys []string, index map[string][]*qdata.Row, limit int,
) (*qdata.Table, error) {
	columns, rightNames := joinedColumns(left.GetColumns(), right.GetColumns(), keys)
	joined := &qdata.Table{Columns: columns}

	for _, lrow := range left.GetRows() {
		err := joinContextError(ctx)
		if err != nil {
			return nil, err
		}

		tuple, ok := keyTuple(rowMap(lrow), keys)
		if !ok {
			continue
		}

		matches := index[tuple]
		if len(matches) > limit-len(joined.Rows) {
			return nil, joinLimitError(limit)
		}

		for _, rrow := range matches {
			err := joinContextError(ctx)
			if err != nil {
				return nil, err
			}

			joined.Rows = append(joined.Rows, mergeRow(lrow, rrow, rightNames))
		}
	}

	return joined, joinContextError(ctx)
}

// antiJoin keeps left rows with no matching right row (UNLESS). A left row that
// lacks a join key can never match, so it is kept.
func antiJoin(
	ctx context.Context, left *qdata.Table, keys []string, index map[string][]*qdata.Row, limit int,
) (*qdata.Table, error) {
	out := &qdata.Table{Columns: slices.Clone(left.GetColumns())}

	for _, lrow := range left.GetRows() {
		err := joinContextError(ctx)
		if err != nil {
			return nil, err
		}

		if tuple, ok := keyTuple(rowMap(lrow), keys); ok {
			if _, matched := index[tuple]; matched {
				continue
			}
		}

		if len(out.Rows) == limit {
			return nil, joinLimitError(limit)
		}

		out.Rows = append(out.Rows, &qdata.Row{Values: cloneAttrs(lrow.GetValues())})
	}

	return out, joinContextError(ctx)
}

func joinContextError(ctx context.Context) error {
	err := ctx.Err()
	if err == nil {
		return nil
	}

	code := qerror.CodeCanceled
	if errors.Is(err, context.DeadlineExceeded) {
		code = qerror.CodeDeadlineExceeded
	}

	return qerror.New(code, "crosssignalconnector: join interrupted: %v", err)
}

func joinLimitError(limit int) *qerror.Error {
	return qerror.New(qerror.CodeResourceExhausted, "crosssignalconnector: join exceeds %d output rows", limit)
}

// removeAll returns values with every element of drop removed.
func removeAll(values, drop []string) []string {
	dropSet := toSet(drop)
	out := make([]string, 0, len(values))

	for _, value := range values {
		if _, ok := dropSet[value]; !ok {
			out = append(out, value)
		}
	}

	return out
}

func indexRows(ctx context.Context, rows []*qdata.Row, keys []string) (map[string][]*qdata.Row, error) {
	index := map[string][]*qdata.Row{}

	for _, row := range rows {
		err := joinContextError(ctx)
		if err != nil {
			return nil, err
		}

		tuple, ok := keyTuple(rowMap(row), keys)
		if !ok {
			continue
		}

		index[tuple] = append(index[tuple], row)
	}

	return index, joinContextError(ctx)
}

func mergeRow(left, right *qdata.Row, rightNames map[string]string) *qdata.Row {
	out := cloneAttrs(left.GetValues())

	for _, entry := range right.GetValues().GetValues() {
		if name, keep := rightNames[entry.GetKey()]; keep {
			qdata.AttrPut(out, name, entry.GetValue())
		}
	}

	return &qdata.Row{Values: out}
}

// joinedColumns assigns each non-key right column a unique output name.
// Reserve the original names first so generated aliases cannot displace them.
func joinedColumns(left, right, keys []string) ([]string, map[string]string) {
	leftSet := toSet(left)
	keySet := toSet(keys)

	taken := toSet(left)
	for _, column := range right {
		taken[column] = struct{}{}
	}

	out := slices.Clone(left)

	rightNames := make(map[string]string, len(right))
	for _, column := range right {
		if _, isKey := keySet[column]; isKey {
			continue
		}

		name := column
		if _, clash := leftSet[column]; clash {
			name = allocateAlias(taken, column, qdata.RightColumnPrefix)
		}

		rightNames[column] = name
		out = append(out, name)
	}

	return out, rightNames
}

func allocateAlias(taken map[string]struct{}, name, prefix string) string {
	for {
		name = prefix + name
		if _, used := taken[name]; !used {
			taken[name] = struct{}{}

			return name
		}
	}
}

// sharedColumns is the sorted intersection of two tables' columns.
func sharedColumns(left, right *qdata.Table) []string {
	rightSet := toSet(right.GetColumns())
	shared := make([]string, 0)

	for _, column := range left.GetColumns() {
		if _, ok := rightSet[column]; ok {
			shared = append(shared, column)
		}
	}

	slices.Sort(shared)

	return shared
}

// keyTuple builds the equijoin tuple from a row's key-column values. It reports
// false when the row lacks a key column or a value that cannot be stringified,
// so such a row never matches.
func keyTuple(row map[string]*qdata.Value, keys []string) (string, bool) {
	var tuple strings.Builder

	for _, key := range keys {
		value, ok := row[key]
		if !ok {
			return "", false
		}

		text, ok := valueString(value)
		if !ok {
			return "", false
		}

		// Prefix byte lengths so embedded separators cannot move column boundaries.
		tuple.WriteString(strconv.Itoa(len(text)))
		tuple.WriteByte(':')
		tuple.WriteString(text)
	}

	return tuple.String(), true
}

func rowMap(row *qdata.Row) map[string]*qdata.Value {
	out := make(map[string]*qdata.Value, len(row.GetValues().GetValues()))
	for _, kv := range row.GetValues().GetValues() {
		out[kv.GetKey()] = kv.GetValue()
	}

	return out
}

// valueString renders a scalar Value to a comparable string for join keys.
// Non-scalar values are not joinable and report false.
func valueString(value *qdata.Value) (string, bool) {
	switch inner := value.GetValue().(type) {
	case *qdatav1.Value_StringValue:
		return inner.StringValue, true
	case *qdatav1.Value_DoubleValue:
		return strconv.FormatFloat(inner.DoubleValue, 'f', floatFmt, floatBit), true
	case *qdatav1.Value_IntValue:
		return strconv.FormatInt(inner.IntValue, decimalBase), true
	case *qdatav1.Value_UintValue:
		return strconv.FormatUint(inner.UintValue, decimalBase), true
	case *qdatav1.Value_BoolValue:
		return strconv.FormatBool(inner.BoolValue), true
	default:
		return "", false
	}
}

func toSet(values []string) map[string]struct{} {
	out := make(map[string]struct{}, len(values))
	for _, value := range values {
		out[value] = struct{}{}
	}

	return out
}

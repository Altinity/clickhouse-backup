package partition

import (
	"context"
	"testing"

	"github.com/Altinity/clickhouse-backup/v2/pkg/clickhouse"
	"github.com/Altinity/clickhouse-backup/v2/pkg/metadata"

	"github.com/stretchr/testify/require"
)

// https://github.com/Altinity/clickhouse-backup/issues/1547
// skipped tables must not reach GetPartitionIdAndName (ch == nil would panic there)
func TestConvertPartitionsToIdsMapAndNamesListSkipTables(t *testing.T) {
	tables := []clickhouse.Table{
		{
			Database:         "system",
			Name:             "metric_log",
			Skip:             true,
			CreateTableQuery: "CREATE TABLE system.metric_log (`event_date` Date, `event_time` DateTime) ENGINE = MergeTree PARTITION BY toYYYYMM(event_date) ORDER BY (event_date, event_time)",
		},
	}
	idMap, nameList, err := ConvertPartitionsToIdsMapAndNamesList(context.Background(), nil, tables, nil, []string{"(202504,'2025-04-16')"})
	require.NoError(t, err)
	title := metadata.TableTitle{Database: "system", Table: "metric_log"}
	require.Empty(t, idMap[title])
	require.Empty(t, nameList[title])
}

func TestExtractPartitionByExpr(t *testing.T) {
	require.Equal(t, "(year_month, toString(event_date))", ExtractPartitionByExpr("CREATE TABLE vs.t (`a` Int64) ENGINE = MergeTree PARTITION BY (year_month, toString(event_date)) ORDER BY (a, b, c) SETTINGS index_granularity = 8192"))
	require.Equal(t, "toYYYYMM(event_date)", ExtractPartitionByExpr("CREATE TABLE vs.t (`a` Int64) ENGINE = MergeTree PARTITION BY toYYYYMM(event_date) ORDER BY a"))
	require.Equal(t, "", ExtractPartitionByExpr("CREATE TABLE vs.t (`a` Int64) ENGINE = MergeTree ORDER BY a"))
}

// --partitions value -> splitPartitionTuples -> splitAndParsePartition
func parsePartitionArg(arg string) [][]interface{} {
	var tuples [][]interface{}
	for _, tuple := range splitPartitionTuples(arg) {
		tuples = append(tuples, splitAndParsePartition(tuple))
	}
	return tuples
}

func TestSplitAndParsePartition(t *testing.T) {
	require.Equal(t, [][]interface{}{{"us,east", int64(202504)}}, parsePartitionArg("('us,east', 202504)"))
	require.Equal(t, [][]interface{}{{"a,b"}}, parsePartitionArg("('a,b')"))
	require.Equal(t, [][]interface{}{{`(foo)`, int64(1)}}, parsePartitionArg("('(foo)', 1)"))
	require.Equal(t, [][]interface{}{{int64(202504), "2025-04-16"}}, parsePartitionArg("(202504,'2025-04-16')"))
	require.Equal(t, [][]interface{}{{int64(1), int64(2)}, {int64(3), int64(4)}}, parsePartitionArg("((1,2),(3,4))"))
	require.Equal(t, [][]interface{}{{int64(1), int64(2)}, {int64(3), int64(4)}}, parsePartitionArg("(1,2), (3,4)"))
	require.Equal(t, [][]interface{}{{int64(1), ""}}, parsePartitionArg("(1,)"))
	require.Equal(t, [][]interface{}{{"", int64(1)}}, parsePartitionArg("(,1)"))
	require.Equal(t, [][]interface{}{{"", ""}}, parsePartitionArg("(,)"))
	require.Equal(t, [][]interface{}{{""}}, parsePartitionArg("()"))
	require.Equal(t, [][]interface{}{{"O'Reilly", int64(202504)}}, parsePartitionArg("(O'Reilly,202504)"))
	require.Equal(t, [][]interface{}{{"O'Reilly", "us,east"}}, parsePartitionArg("(O'Reilly, 'us,east')"))
	require.Equal(t, [][]interface{}{{"O''Reilly,east", int64(202504)}}, parsePartitionArg("('O''Reilly,east', 202504)"))
	require.Equal(t, [][]interface{}{{`a\',b`, int64(1)}}, parsePartitionArg(`('a\',b',1)`))
	// "),(" inside a quoted value doesn't split tuples
	require.Equal(t, [][]interface{}{{"a),(b", int64(1)}, {"c", int64(2)}}, parsePartitionArg("('a),(b',1),('c',2)"))
	// parentheses inside a bare value are literal, an unbalanced one must not swallow the following commas
	require.Equal(t, [][]interface{}{{"sales(legacy", int64(202504)}}, parsePartitionArg("(sales(legacy,202504)"))
	require.Equal(t, [][]interface{}{{"a)b", int64(1)}}, parsePartitionArg("(a)b,1)"))
	// String partition key value may be not valid UTF-8, the bytes must be passed as is
	require.Equal(t, [][]interface{}{{"\xff", int64(1)}}, parsePartitionArg("(\xff,1)"))
	require.Equal(t, [][]interface{}{{"\xffa,b", int64(1)}}, parsePartitionArg("('\xffa,b',1)"))
	require.Equal(t, [][]interface{}{{"'unterminated,1"}}, parsePartitionArg("('unterminated,1)"))
	// a quoted value keeps its text when the text of the parsed number differs
	for _, value := range []string{"007", "+1", "-0", "1.10", "1.5", "1e5", "inf", "NaN", "12345678901234567890"} {
		require.Equal(t, [][]interface{}{{value, int64(1)}}, parsePartitionArg("('"+value+"',1)"))
	}
	require.Equal(t, [][]interface{}{{int64(2025), int64(-1)}}, parsePartitionArg("('2025','-1')"))
	require.Equal(t, [][]interface{}{{int64(7), 1.1}}, parsePartitionArg("(007,1.10)"))
}

// GetPartitionIdAndName accepts a tuple with and without outer parentheses
func TestTrimOuterParens(t *testing.T) {
	for _, partition := range []string{"('2023-01-01','category1')", " ( '2023-01-01','category1' ) ", "'2023-01-01','category1'"} {
		require.Equal(t, []interface{}{"2023-01-01", "category1"}, splitAndParsePartition(trimOuterParens(partition)))
	}
	require.Equal(t, "", trimOuterParens("()"))
	require.Equal(t, "(", trimOuterParens("("))
	require.Equal(t, "sales(legacy,1", trimOuterParens("(sales(legacy,1)"))
}

func TestExtractPartitionComponents(t *testing.T) {
	require.Equal(t, []string{"year_month", "toString(event_date)"}, extractPartitionComponents("(year_month, toString(event_date))"))
	require.Equal(t, []string{"(x % 4) + intDiv(y, 10)"}, extractPartitionComponents("(x % 4) + intDiv(y, 10)"))
	require.Equal(t, []string{"`a,b`", "`c\\`d`"}, extractPartitionComponents("(`a,b`, `c\\`d`)"))
	require.Equal(t, []string{"if(s = ')', 1, 2)", "d"}, extractPartitionComponents("(if(s = ')', 1, 2), d)"))
	require.Equal(t, []string{"toYYYYMM(d)"}, extractPartitionComponents("toYYYYMM(d)"))
}

// a tuple can contain ":" itself, it must be resolved for the table (ch == nil panics there), not taken as a "db.table:" prefix
func TestConvertPartitionsTupleWithColon(t *testing.T) {
	tables := []clickhouse.Table{{Database: "db", Name: "t", CreateTableQuery: "CREATE TABLE db.t (`id` UInt32, `t` DateTime) ENGINE = MergeTree PARTITION BY (id, t) ORDER BY id"}}
	for _, value := range []string{"db.t:(1,'2025-04-16 10:00:00')", "(1,'2025-04-16')", "(1,'2025-04-16 10:00:00')"} {
		require.Panics(t, func() {
			_, _, _ = ConvertPartitionsToIdsMapAndNamesList(context.Background(), nil, tables, nil, []string{value})
		}, "partition_id of %s is not resolved", value)
	}
}

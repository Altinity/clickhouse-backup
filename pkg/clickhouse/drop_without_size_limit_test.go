package clickhouse

import (
	"context"
	"os"
	"path"
	"testing"

	"github.com/Altinity/clickhouse-backup/v2/pkg/config"
	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	"github.com/pkg/errors"
	"github.com/stretchr/testify/require"
)

type execOnlyConn struct {
	driver.Conn
	exec func(query string) error
}

func (c *execOnlyConn) Exec(_ context.Context, query string, _ ...any) error {
	return c.exec(query)
}

// TestDropWithoutSizeLimitRemovesFlag - ClickHouse doesn't consume flags/force_drop_table for a table under
// max_table_size_to_drop or when the query lifts the limit, the leftover flag let the next DROP of a big table ignore the limit
func TestDropWithoutSizeLimitRemovesFlag(t *testing.T) {
	for _, queryErr := range []error{nil, errors.New("drop failed")} {
		dataPath := t.TempDir()
		require.NoError(t, os.MkdirAll(path.Join(dataPath, "flags"), 0o755))
		flagFile := path.Join(dataPath, "flags", "force_drop_table")
		var queries []string
		ch := &ClickHouse{Config: &config.ClickHouseConfig{}, conn: &execOnlyConn{exec: func(query string) error {
			require.FileExists(t, flagFile)
			queries = append(queries, query)
			return queryErr
		}}}
		err := ch.DropWithoutSizeLimit(context.Background(), 23012000, dataPath, func(liftSizeLimit bool) string {
			if liftSizeLimit {
				return "DROP TABLE t SETTINGS max_table_size_to_drop=0"
			}
			return "DROP TABLE t"
		})
		if queryErr == nil {
			require.NoError(t, err)
		} else {
			require.ErrorContains(t, err, queryErr.Error())
		}
		require.Equal(t, []string{"DROP TABLE t SETTINGS max_table_size_to_drop=0"}, queries)
		require.NoFileExists(t, flagFile)
	}
}

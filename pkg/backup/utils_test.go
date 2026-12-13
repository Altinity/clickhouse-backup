package backup

import (
	"testing"
	"time"

	"github.com/Altinity/clickhouse-backup/v2/pkg/metadata"
	"github.com/stretchr/testify/assert"
)

// TestGetBackupsToDeleteLocal - `backups_to_keep_local` retention must keep the newest local backups
// and delete the oldest ones, like GetBackupsToDeleteRemote does for `backups_to_keep_remote`
func TestGetBackupsToDeleteLocal(t *testing.T) {
	localBackup := func(name, created string) LocalBackup {
		creationDate, err := time.Parse(time.RFC3339, created)
		if err != nil {
			t.Fatal(err)
		}
		return LocalBackup{BackupMetadata: metadata.BackupMetadata{BackupName: name, CreationDate: creationDate}}
	}
	testData := []LocalBackup{
		localBackup("three", "2019-03-28T19:50:13Z"),
		localBackup("one", "2019-03-28T19:50:11Z"),
		localBackup("five", "2019-03-28T19:50:15Z"),
		localBackup("two", "2019-03-28T19:50:12Z"),
		localBackup("four", "2019-03-28T19:50:14Z"),
	}
	expectedData := []LocalBackup{
		localBackup("two", "2019-03-28T19:50:12Z"),
		localBackup("one", "2019-03-28T19:50:11Z"),
	}
	assert.Equal(t, expectedData, GetBackupsToDeleteLocal(testData, 3))
	assert.Equal(t, []LocalBackup{}, GetBackupsToDeleteLocal([]LocalBackup{testData[0]}, 3))
}

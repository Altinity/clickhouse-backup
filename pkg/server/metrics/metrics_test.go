package metrics

import (
	"fmt"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
)

func TestRegisterMetrics(t *testing.T) {
	r := require.New(t)
	// RegisterMetrics uses prometheus.MustRegister, a fresh registry avoids duplicate registration panic with -count > 1
	registry := prometheus.NewRegistry()
	defaultRegisterer, defaultGatherer := prometheus.DefaultRegisterer, prometheus.DefaultGatherer
	prometheus.DefaultRegisterer, prometheus.DefaultGatherer = registry, registry
	t.Cleanup(func() {
		prometheus.DefaultRegisterer, prometheus.DefaultGatherer = defaultRegisterer, defaultGatherer
	})

	m := NewAPIMetrics()
	m.RegisterMetrics()

	families, err := prometheus.DefaultGatherer.Gather()
	r.NoError(err)
	registered := make(map[string]bool, len(families))
	for _, family := range families {
		registered[family.GetName()] = true
	}
	expected := []string{
		"clickhouse_backup_failed_parts_count",
		"clickhouse_backup_last_backup_size_local",
		"clickhouse_backup_last_backup_size_remote",
		"clickhouse_backup_number_backups_remote",
		"clickhouse_backup_number_backups_remote_broken",
		"clickhouse_backup_number_backups_local",
		"clickhouse_backup_number_backups_remote_expected",
		"clickhouse_backup_number_backups_local_expected",
		"clickhouse_backup_in_progress_commands",
		"clickhouse_backup_local_data_size",
		"clickhouse_backup_number_cas_backups_remote",
	}
	r.NotEmpty(m.LastStatus)
	for command := range m.LastStatus {
		expected = append(expected,
			fmt.Sprintf("clickhouse_backup_successful_%ss", command),
			fmt.Sprintf("clickhouse_backup_failed_%ss", command),
			fmt.Sprintf("clickhouse_backup_last_%s_start", command),
			fmt.Sprintf("clickhouse_backup_last_%s_finish", command),
			fmt.Sprintf("clickhouse_backup_last_%s_duration", command),
			fmt.Sprintf("clickhouse_backup_last_%s_status", command),
		)
	}
	// every collector created by RegisterMetrics shall be exposed on /metrics
	for _, name := range expected {
		r.True(registered[name], "%s is not registered", name)
	}
	r.Len(families, len(expected), "unexpected collectors registered")
}

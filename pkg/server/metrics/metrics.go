package metrics

import (
	"fmt"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/rs/zerolog/log"
)

// FailedPartsCount counts data parts skipped as broken during backup creation when
// general.max_broken_part_ratio > 0 tolerated them. It is a package-level counter because it is
// incremented from pkg/backup (which has no APIMetrics instance) and registered in RegisterMetrics,
// see https://github.com/Altinity/clickhouse-backup/issues/1418
var FailedPartsCount = prometheus.NewCounter(prometheus.CounterOpts{
	Namespace: "clickhouse_backup",
	Name:      "failed_parts_count",
	Help:      "Counter of data parts skipped as broken during backup creation with max_broken_part_ratio > 0",
})

type APIMetrics struct {
	SuccessfulCounter map[string]prometheus.Counter
	FailedCounter     map[string]prometheus.Counter
	LastStart         map[string]prometheus.Gauge
	LastFinish        map[string]prometheus.Gauge
	LastDuration      map[string]prometheus.Gauge
	LastStatus        map[string]prometheus.Gauge

	LastBackupSizeLocal         prometheus.Gauge
	LastBackupSizeRemote        prometheus.Gauge
	NumberBackupsRemote         prometheus.Gauge
	NumberBackupsRemoteBroken   prometheus.Gauge
	NumberBackupsLocal          prometheus.Gauge
	NumberBackupsRemoteExpected prometheus.Gauge
	NumberBackupsLocalExpected  prometheus.Gauge
	NumberCASBackupsRemote      prometheus.Gauge
	InProgressCommands          prometheus.Gauge
	LocalDataSize               prometheus.Gauge

	SubCommands map[string][]string
}

func NewAPIMetrics() *APIMetrics {
	metrics := &APIMetrics{
		SubCommands: map[string][]string{
			"create_remote":  {"create", "upload"},
			"restore_remote": {"download", "restore"},
		},
	}
	return metrics
}

// RegisterMetrics resister prometheus metrics and define allowed measured commands list
func (m *APIMetrics) RegisterMetrics() {
	commandList := []string{
		"create", "upload", "download", "restore", "create_remote", "restore_remote", "restore_cloud", "delete", "rebase", "rebalance",
		"cas-upload", "cas-download", "cas-restore", "cas-delete", "cas-verify", "cas-prune",
	}
	successfulCounter := map[string]prometheus.Counter{}
	failedCounter := map[string]prometheus.Counter{}
	lastStart := map[string]prometheus.Gauge{}
	lastFinish := map[string]prometheus.Gauge{}
	lastDuration := map[string]prometheus.Gauge{}
	lastStatus := map[string]prometheus.Gauge{}

	for _, command := range commandList {
		successfulCounter[command] = prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: "clickhouse_backup",
			Name:      fmt.Sprintf("successful_%ss", command),
			Help:      fmt.Sprintf("Counter of successful %ss backup", command),
		})
		failedCounter[command] = prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: "clickhouse_backup",
			Name:      fmt.Sprintf("failed_%ss", command),
			Help:      fmt.Sprintf("Counter of failed %ss backup", command),
		})
		lastStart[command] = prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: "clickhouse_backup",
			Name:      fmt.Sprintf("last_%s_start", command),
			Help:      fmt.Sprintf("Last backup %s start timestamp", command),
		})
		lastFinish[command] = prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: "clickhouse_backup",
			Name:      fmt.Sprintf("last_%s_finish", command),
			Help:      fmt.Sprintf("Last backup %s finish timestamp", command),
		})
		lastDuration[command] = prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: "clickhouse_backup",
			Name:      fmt.Sprintf("last_%s_duration", command),
			Help:      fmt.Sprintf("Backup %s duration in nanoseconds", command),
		})
		lastStatus[command] = prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: "clickhouse_backup",
			Name:      fmt.Sprintf("last_%s_status", command),
			Help:      fmt.Sprintf("Last backup %s status: 0=failed, 1=success, 2=unknown", command),
		})
	}

	m.SuccessfulCounter = successfulCounter
	m.FailedCounter = failedCounter
	m.LastStart = lastStart
	m.LastFinish = lastFinish
	m.LastDuration = lastDuration
	m.LastStatus = lastStatus

	m.LastBackupSizeLocal = prometheus.NewGauge(prometheus.GaugeOpts{
		Namespace: "clickhouse_backup",
		Name:      "last_backup_size_local",
		Help:      "Last local backup size in bytes",
	})

	m.LastBackupSizeRemote = prometheus.NewGauge(prometheus.GaugeOpts{
		Namespace: "clickhouse_backup",
		Name:      "last_backup_size_remote",
		Help:      "Last remote backup size in bytes",
	})

	m.NumberBackupsRemote = prometheus.NewGauge(prometheus.GaugeOpts{
		Namespace: "clickhouse_backup",
		Name:      "number_backups_remote",
		Help:      "Number of stored remote backups",
	})

	m.NumberBackupsRemoteBroken = prometheus.NewGauge(prometheus.GaugeOpts{
		Namespace: "clickhouse_backup",
		Name:      "number_backups_remote_broken",
		Help:      "Number of broken remote backups",
	})

	m.NumberBackupsRemoteExpected = prometheus.NewGauge(prometheus.GaugeOpts{
		Namespace: "clickhouse_backup",
		Name:      "number_backups_remote_expected",
		Help:      "How many backups expected on remote storage",
	})

	m.NumberBackupsLocal = prometheus.NewGauge(prometheus.GaugeOpts{
		Namespace: "clickhouse_backup",
		Name:      "number_backups_local",
		Help:      "Number of stored local backups",
	})

	m.NumberBackupsLocalExpected = prometheus.NewGauge(prometheus.GaugeOpts{
		Namespace: "clickhouse_backup",
		Name:      "number_backups_local_expected",
		Help:      "How many backups expected on local storage",
	})

	m.NumberCASBackupsRemote = prometheus.NewGauge(prometheus.GaugeOpts{
		Namespace: "clickhouse_backup",
		Name:      "number_cas_backups_remote",
		Help:      "Number of stored remote CAS backups",
	})

	m.InProgressCommands = prometheus.NewGauge(prometheus.GaugeOpts{
		Namespace: "clickhouse_backup",
		Name:      "in_progress_commands",
		Help:      "How many commands running in progress",
	})

	m.LocalDataSize = prometheus.NewGauge(prometheus.GaugeOpts{
		Namespace: "clickhouse_backup",
		Name:      "local_data_size",
		Help:      "How many bytes in MergeTree tables",
	})

	for _, command := range commandList {
		prometheus.MustRegister(
			m.SuccessfulCounter[command],
			m.FailedCounter[command],
			m.LastStart[command],
			m.LastFinish[command],
			m.LastDuration[command],
			m.LastStatus[command],
		)
	}

	prometheus.MustRegister(
		FailedPartsCount,
		m.LastBackupSizeLocal,
		m.LastBackupSizeRemote,
		m.NumberBackupsRemote,
		m.NumberBackupsRemoteBroken,
		m.NumberBackupsLocal,
		m.NumberBackupsRemoteExpected,
		m.NumberBackupsLocalExpected,
		m.NumberCASBackupsRemote,
		m.InProgressCommands,
		m.LocalDataSize,
	)

	for _, command := range commandList {
		m.LastStatus[command].Set(2) // 0=failed, 1=success, 2=unknown
	}
}

func (m *APIMetrics) Start(command string, startTime time.Time) {
	if _, exists := m.LastStart[command]; exists {
		m.LastStart[command].Set(float64(startTime.Unix()))
		m.InProgressCommands.Inc()
		if subCommands, subCommandsExists := m.SubCommands[command]; subCommandsExists {
			for _, subCommand := range subCommands {
				if _, exists := m.LastStart[subCommand]; exists {
					m.LastStart[subCommand].Set(float64(startTime.Unix()))
				}
			}
		}
	} else {
		log.Warn().Msgf("%s not found in LastStart metrics", command)
	}
}

func (m *APIMetrics) Finish(command string, startTime time.Time) {
	if _, exists := m.LastFinish[command]; exists {
		m.LastDuration[command].Set(float64(time.Since(startTime).Nanoseconds()))
		m.LastFinish[command].Set(float64(time.Now().Unix()))
		m.InProgressCommands.Dec()
		if subCommands, subCommandsExists := m.SubCommands[command]; subCommandsExists {
			for _, subCommand := range subCommands {
				if _, exists := m.LastFinish[subCommand]; exists {
					m.LastDuration[subCommand].Set(float64(time.Since(startTime).Nanoseconds()))
					m.LastFinish[subCommand].Set(float64(startTime.Unix()))
				}
			}
		}
	} else {
		log.Warn().Msgf("%s not found in LastFinish", command)
	}
}
func (m *APIMetrics) Success(command string) {
	if _, exists := m.SuccessfulCounter[command]; exists {
		m.SuccessfulCounter[command].Inc()
	} else {
		log.Warn().Msgf("%s not found in SuccessfulCounter metrics", command)
	}
	if _, exists := m.LastStatus[command]; exists {
		m.LastStatus[command].Set(1)
	} else {
		log.Warn().Msgf("%s not found in LastStatus metrics", command)
	}
	if subCommands, subCommandsExists := m.SubCommands[command]; subCommandsExists {
		for _, subCommand := range subCommands {
			if _, exists := m.LastStatus[subCommand]; exists {
				m.LastStatus[subCommand].Set(1)
			}
		}
	}
}

func (m *APIMetrics) Failure(command string) {
	if _, exists := m.FailedCounter[command]; exists {
		m.FailedCounter[command].Inc()
	} else {
		log.Warn().Msgf("%s not found in FailedCounter metrics", command)
	}
	if _, exists := m.LastStatus[command]; exists {
		m.LastStatus[command].Set(0)
	} else {
		log.Warn().Msgf("%s not found in LastStatus metrics", command)
	}
	if subCommands, subCommandsExists := m.SubCommands[command]; subCommandsExists {
		for _, subCommand := range subCommands {
			if _, exists := m.LastStatus[subCommand]; exists {
				m.LastStatus[subCommand].Set(0)
			}
		}
	}
}

func (m *APIMetrics) ExecuteWithMetrics(command string, errCounter int, f func() error) (error, int) {
	startTime := time.Now()
	m.Start(command, startTime)
	err := f()
	m.Finish(command, startTime)
	if err != nil {
		log.Error().Stack().Err(err).Msgf("metrics.ExecuteWithMetrics(%s) return error", command)
		errCounter += 1
		m.Failure(command)
	} else {
		errCounter = 0
		m.Success(command)
	}
	return err, errCounter
}

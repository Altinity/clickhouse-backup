package backup

import (
	"context"
	"regexp"
	"strings"
	"time"

	"github.com/Altinity/clickhouse-backup/v2/pkg/config"
	"github.com/Altinity/clickhouse-backup/v2/pkg/server/metrics"
	"github.com/Altinity/clickhouse-backup/v2/pkg/status"
	"github.com/google/uuid"
	"github.com/pkg/errors"
	"github.com/rs/zerolog/log"
	"github.com/urfave/cli/v3"
)

var watchBackupTemplateTimeRE = regexp.MustCompile(`{time:([^}]+)}`)

// watchIterationCallback builds the completion callback attached to every watch
// iteration, so each cycle notifies general.callback_url separately with its own
// operation_id. Returns nil when no callback URL is configured.
func (b *Backuper) watchIterationCallback() *status.CallbackConfig {
	if b.cfg == nil || b.cfg.General.CallbackURL == "" {
		return nil
	}
	return &status.CallbackConfig{
		URLs:    []string{b.cfg.General.CallbackURL},
		Timeout: b.cfg.General.CallbackTimeoutDuration,
	}
}

func (b *Backuper) NewBackupWatchName(ctx context.Context, backupType string) (string, error) {
	return b.newBackupWatchNameFromTemplate(ctx, b.cfg.General.WatchBackupNameTemplate, backupType)
}

func (b *Backuper) newBackupWatchNameFromTemplate(ctx context.Context, template, backupType string) (string, error) {
	backupName, err := b.ch.ApplyMacros(ctx, template)
	if err != nil {
		return "", errors.Wrap(err, "newBackupWatchNameFromTemplate ApplyMacros")
	}
	backupName = strings.Replace(backupName, "{type}", backupType, -1)
	if watchBackupTemplateTimeRE.MatchString(backupName) {
		for _, group := range watchBackupTemplateTimeRE.FindAllStringSubmatch(backupName, -1) {
			templateItem := group[0]
			layout := group[1]
			backupName = strings.ReplaceAll(backupName, templateItem, time.Now().Format(layout))
		}
	} else {
		return "", errors.New("watch_backup_name_template doesn't contain {time:layout}, backup name will non unique")
	}
	return backupName, nil
}

func (b *Backuper) ValidateWatchParams(watchInterval, fullInterval, watchBackupNameTemplate string, schedules []string) error {
	var err error
	if watchBackupNameTemplate != "" {
		b.cfg.General.WatchBackupNameTemplate = watchBackupNameTemplate
	}
	if len(schedules) > 0 {
		if b.cfg.General.WatchSchedules, err = config.ParseWatchSchedules(schedules); err != nil {
			return err
		}
	}
	if len(b.cfg.General.WatchSchedules) > 0 {
		if watchInterval != "" || fullInterval != "" {
			return errors.New("--schedule and general->watch_schedules are mutually exclusive with --watch-interval and --full-interval")
		}
		return b.cfg.General.WatchSchedules.Validate()
	}
	if watchInterval != "" {
		b.cfg.General.WatchInterval = watchInterval
		if b.cfg.General.WatchDuration, err = time.ParseDuration(watchInterval); err != nil {
			return errors.Wrapf(err, "watchInterval `%s` parsing error", watchInterval)
		}
	}
	if fullInterval != "" {
		b.cfg.General.FullInterval = fullInterval
		if b.cfg.General.FullDuration, err = time.ParseDuration(fullInterval); err != nil {
			return errors.Wrapf(err, "fullInterval `%s` parsing error", fullInterval)
		}
	}
	if b.cfg.General.FullDuration <= b.cfg.General.WatchDuration {
		return errors.Errorf("fullInterval `%s` should be more than watchInterval `%s`", b.cfg.General.FullInterval, b.cfg.General.WatchInterval)
	}
	if b.cfg.General.BackupsToKeepRemote > 0 && b.cfg.General.WatchDuration.Seconds()*float64(b.cfg.General.BackupsToKeepRemote) < b.cfg.General.FullDuration.Seconds() {
		return errors.Errorf("fullInterval `%s` is too long to keep %d remote backups with watchInterval `%s`", b.cfg.General.FullInterval, b.cfg.General.BackupsToKeepRemote, b.cfg.General.WatchInterval)
	}
	return nil
}

// Watch
// - run create_remote full + delete local full, even when upload failed
//   - if success save backup type full, next will increment, until reach full interval
//   - if fail save previous backup type empty, next try will also full
//
// - each watch-interval, run create_remote increment --diff-from=prev-name + delete local increment, even when upload failed
//   - save previous backup type incremental, next try will also incremental, until reach full interval
func (b *Backuper) Watch(watchInterval, fullInterval, watchBackupNameTemplate string, schedules []string, tablePattern string, partitions, skipProjections []string, schemaOnly, backupRBAC, backupConfigs, backupNamedCollections, skipCheckPartsColumns, deleteSource, streaming bool, version string, commandId int, metrics *metrics.APIMetrics, cliCtx *cli.Command) error {
	ctx, cancel, err := status.Current.GetContextWithCancel(commandId)
	if err != nil {
		return errors.WithStack(err)
	}
	ctx, cancel = context.WithCancel(ctx)
	defer cancel()
	// every iteration registers a status row, so the history bound matters here even
	// for a standalone CLI `watch` which never goes through the API config reload
	status.SetMaxFinishedRows(b.cfg.General.StatusHistorySize)
	if !b.ch.IsOpen {
		if err = b.ch.Connect(); err != nil {
			return errors.WithStack(err)
		}
		defer b.ch.Close()
	}

	if err := b.ValidateWatchParams(watchInterval, fullInterval, watchBackupNameTemplate, schedules); err != nil {
		return errors.Wrap(err, "Watch ValidateWatchParams")
	}
	if len(b.cfg.General.WatchSchedules) > 0 {
		return b.watchWithSchedules(ctx, watchInterval, fullInterval, watchBackupNameTemplate, schedules, tablePattern, partitions, skipProjections, schemaOnly, backupRBAC, backupConfigs, backupNamedCollections, skipCheckPartsColumns, deleteSource, streaming, version, commandId, metrics, cliCtx)
	}
	backupType := "full"
	prevBackupName := ""
	prevBackupType := ""
	lastBackup := time.Now()
	lastFullBackup := time.Now()

	prevBackupName, prevBackupType, lastBackup, lastFullBackup, backupType, err = b.calculatePrevBackupNameAndType(ctx, prevBackupName, prevBackupType, lastBackup, lastFullBackup, backupType)
	if err != nil {
		return errors.Wrap(err, "Watch calculatePrevBackupNameAndType")
	}

	createRemoteErrCount := 0
	deleteLocalErrCount := 0
	var createRemoteErr error
	var deleteLocalErr error
	for {
		if !b.ch.IsOpen {
			if err = b.ch.Connect(); err != nil {
				return errors.Wrap(err, "Watch ch.Connect")
			}
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
			if cliCtx != nil {
				if cfg, err := config.LoadConfig(config.GetConfigPath(cliCtx)); err == nil {
					b.cfg = cfg
				} else {
					log.Warn().Msgf("watch config.LoadConfig error: %v", err)
				}
				if err := b.ValidateWatchParams(watchInterval, fullInterval, watchBackupNameTemplate, schedules); err != nil {
					return errors.Wrap(err, "Watch ValidateWatchParams in loop")
				}
			}
			backupName, err := b.NewBackupWatchName(ctx, backupType)
			if err != nil {
				return errors.Wrap(err, "Watch NewBackupWatchName")
			}
			diffFromRemote := ""
			if backupType == "increment" {
				diffFromRemote = prevBackupName
			}
			iterationCommandId, _ := status.Current.StartWithCallback("create_remote "+backupName, uuid.NewString(), b.watchIterationCallback())
			if metrics != nil {
				createRemoteErr, createRemoteErrCount = metrics.ExecuteWithMetrics("create_remote", createRemoteErrCount, func() error {
					return b.CreateToRemote(backupName, deleteSource, "", diffFromRemote, tablePattern, partitions, skipProjections, schemaOnly, backupRBAC, false, backupConfigs, false, backupNamedCollections, false, skipCheckPartsColumns, false, streaming, version, commandId)
				})
				// If backups_to_keep_local=-1 then the local backup is deleted in the upload step when RemoveOldBackupsLocal is called,
				// streaming create_remote always removes the local backup itself
				if !deleteSource && !streaming && b.cfg.General.BackupsToKeepLocal >= 0 {
					deleteLocalErr, deleteLocalErrCount = metrics.ExecuteWithMetrics("delete", deleteLocalErrCount, func() error {
						return b.RemoveBackupLocal(ctx, backupName, nil, true)
					})
				}
			} else {
				createRemoteErr = b.CreateToRemote(backupName, deleteSource, "", diffFromRemote, tablePattern, partitions, skipProjections, schemaOnly, backupRBAC, false, backupConfigs, false, backupNamedCollections, false, skipCheckPartsColumns, false, streaming, version, commandId)
				if createRemoteErr != nil {
					cmd := "create_remote"
					if diffFromRemote != "" {
						cmd += " --diff-from-remote=" + diffFromRemote
					}
					if tablePattern != "" {
						cmd += " --tables=" + tablePattern
					}
					if len(partitions) > 0 {
						cmd += " --partition=" + strings.Join(partitions, ",")
					}
					if schemaOnly {
						cmd += " --schema"
					}
					if backupRBAC {
						cmd += " --rbac"
					}
					if backupConfigs {
						cmd += " --configs"
					}
					if skipCheckPartsColumns {
						cmd += " --skip-check-parts-columns"
					}
					if deleteSource {
						cmd += " --delete-source"
					}
					if streaming {
						cmd += " --streaming"
					}
					cmd += " " + backupName
					log.Error().Msgf("%s return error: %v", cmd, createRemoteErr)
					createRemoteErrCount += 1
				} else {
					createRemoteErrCount = 0
				}
				if !deleteSource && !streaming && b.cfg.General.BackupsToKeepLocal >= 0 {
					deleteLocalErr = b.RemoveBackupLocal(ctx, backupName, nil, true)
					if deleteLocalErr != nil {
						log.Error().Fields(map[string]interface{}{
							"backup":    backupName,
							"operation": "watch",
						}).Msgf("delete local %s return error: %v", backupName, deleteLocalErr)
						deleteLocalErrCount += 1
					} else {
						deleteLocalErrCount = 0
					}
				}

			}
			// the backup is completely uploaded and only retention or --delete-source after the upload failed, keep the chain and don't count it towards abort watching,
			// the error is still reported to status and callback, https://github.com/Altinity/clickhouse-backup/issues/1535
			uploaded := watchBackupUploaded(createRemoteErr)
			if uploaded {
				createRemoteErrCount = 0
			}
			if createRemoteErr != nil {
				status.Current.Stop(iterationCommandId, createRemoteErr)
			} else {
				status.Current.Stop(iterationCommandId, deleteLocalErr)
			}

			if (createRemoteErrCount > b.cfg.General.BackupsToKeepRemote && b.cfg.General.BackupsToKeepRemote >= 0) || (deleteLocalErrCount > b.cfg.General.BackupsToKeepLocal && b.cfg.General.BackupsToKeepLocal >= 0) {
				return errors.Errorf("too many errors create_remote: %d, delete local: %d, during watch full_interval: %s, abort watching", createRemoteErrCount, deleteLocalErrCount, b.cfg.General.FullInterval)
			}
			if (!uploaded || deleteLocalErr != nil) && time.Now().Sub(lastFullBackup) > b.cfg.General.FullDuration {
				return errors.Errorf("too many errors during watch full_interval: %s, abort watching", b.cfg.General.FullInterval)
			}
			// https://github.com/Altinity/clickhouse-backup/issues/1152
			// https://github.com/Altinity/clickhouse-backup/issues/1166
			// https://github.com/Altinity/clickhouse-backup/issues/1177
			if metrics != nil {
				remoteBackups, listRemoteErr := b.GetRemoteBackups(ctx, false)
				if listRemoteErr == nil && len(remoteBackups) > 0 {
					numberBackupsRemote := len(remoteBackups)
					lastBackupInstance := remoteBackups[numberBackupsRemote-1]
					lastSizeRemote := lastBackupInstance.GetFullSize()
					numberBackupsRemoteBroken := 0
					for _, remoteBackup := range remoteBackups {
						if remoteBackup.Broken != "" {
							numberBackupsRemoteBroken++
						}
					}
					metrics.LastBackupSizeRemote.Set(float64(lastSizeRemote))
					metrics.NumberBackupsRemote.Set(float64(numberBackupsRemote))
					metrics.NumberBackupsRemoteBroken.Set(float64(numberBackupsRemoteBroken))
				} else {
					metrics.LastBackupSizeRemote.Set(0)
					metrics.NumberBackupsRemote.Set(0)
					metrics.NumberBackupsRemoteBroken.Set(0)
				}
			}
			if uploaded {
				prevBackupName = backupName
				prevBackupType = backupType
				if prevBackupType == "full" {
					backupType = "increment"
				}
				now := time.Now()
				if b.cfg.General.WatchDuration.Seconds()-now.Sub(lastBackup).Seconds() > 0 {
					select {
					case <-ctx.Done(): //context cancelled
						return ctx.Err()
					case <-time.After(b.cfg.General.WatchDuration - now.Sub(lastBackup)): //timeout
					}
				}
				now = time.Now()
				lastBackup = now
				if b.cfg.General.FullDuration.Seconds()-now.Sub(lastFullBackup).Seconds() <= 0 {
					backupType = "full"
					lastFullBackup = now
				}
			}
		}
		if b.ch.IsOpen {
			b.ch.Close()
		}
	}
}

// calculatePrevBackupNameAndType - https://github.com/Altinity/clickhouse-backup/pull/804
func (b *Backuper) calculatePrevBackupNameAndType(ctx context.Context, prevBackupName string, prevBackupType string, lastBackup time.Time, lastFullBackup time.Time, backupType string) (string, string, time.Time, time.Time, string, error) {
	remoteBackups, err := b.GetRemoteBackups(ctx, true)
	if err != nil {
		return "", "", time.Time{}, time.Time{}, "", errors.Wrap(err, "calculatePrevBackupNameAndType GetRemoteBackups")
	}
	backupTemplateName, err := b.ch.ApplyMacros(ctx, b.cfg.General.WatchBackupNameTemplate)
	if err != nil {
		return "", "", time.Time{}, time.Time{}, "", errors.Wrap(err, "calculatePrevBackupNameAndType ApplyMacros")
	}
	backupTemplateNamePrepareRE := regexp.MustCompile(`{type}|{time:([^}]+)}`)
	backupTemplateNameRE := regexp.MustCompile(backupTemplateNamePrepareRE.ReplaceAllString(backupTemplateName, `\S+`))

	for _, remoteBackup := range remoteBackups {
		if remoteBackup.Broken == "" && backupTemplateNameRE.MatchString(remoteBackup.BackupName) {
			prevBackupName = remoteBackup.BackupName
			if strings.Contains(remoteBackup.BackupName, "increment") {
				prevBackupType = "increment"
				lastBackup = remoteBackup.CreationDate
			} else {
				prevBackupType = "full"
				lastBackup = remoteBackup.CreationDate
				lastFullBackup = remoteBackup.CreationDate
			}
		}
	}
	if prevBackupName != "" {
		now := time.Now()
		timeBeforeDoBackup := int(b.cfg.General.WatchDuration.Seconds() - now.Sub(lastBackup).Seconds())
		timeBeforeDoFullBackup := int(b.cfg.General.FullDuration.Seconds() - now.Sub(lastFullBackup).Seconds())
		log.Info().Msgf("Time before do backup %v", timeBeforeDoBackup)
		log.Info().Msgf("Time before do full backup %v", timeBeforeDoFullBackup)
		if timeBeforeDoBackup > 0 && timeBeforeDoFullBackup > 0 {
			log.Info().Msgf("Waiting %d seconds until continue doing backups due watch interval", timeBeforeDoBackup)
			select {
			case <-ctx.Done():
				return "", "", time.Time{}, time.Time{}, "", ctx.Err()
			case <-time.After(b.cfg.General.WatchDuration - now.Sub(lastBackup)):
			}
		}
		now = time.Now()
		lastBackup = now
		if b.cfg.General.FullDuration.Seconds()-time.Now().Sub(lastFullBackup).Seconds() <= 0 {
			backupType = "full"
			lastFullBackup = now
		} else {
			backupType = "increment"
		}
	}
	return prevBackupName, prevBackupType, lastBackup, lastFullBackup, backupType, nil
}

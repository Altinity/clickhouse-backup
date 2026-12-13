
# Altinity Backup for ClickHouse®

[![Build](https://github.com/Altinity/clickhouse-backup/actions/workflows/build.yaml/badge.svg?branch=master)](https://github.com/Altinity/clickhouse-backup/actions/workflows/build.yaml)
[![GoDoc](https://godoc.org/github.com/Altinity/clickhouse-backup?status.svg)](http://godoc.org/github.com/Altinity/clickhouse-backup)
[![Telegram](https://img.shields.io/badge/telegram-join%20chat-3796cd.svg)](https://t.me/clickhousebackup)
[![Docker Image](https://img.shields.io/docker/pulls/altinity/clickhouse-backup.svg)](https://hub.docker.com/r/altinity/clickhouse-backup)
[![Downloads](https://img.shields.io/github/downloads/Altinity/clickhouse-backup/total.svg)](http://github.com/Altinity/clickhouse-backup/releases)
[![Coverage Status](https://coveralls.io/repos/github/Altinity/clickhouse-backup/badge.svg)](https://coveralls.io/github/Altinity/clickhouse-backup)
<a href="https://altinity.com/slack">
  <img src="https://img.shields.io/static/v1?logo=slack&logoColor=959DA5&label=Slack&labelColor=333a41&message=join%20conversation&color=3AC358" alt="AltinityDB Slack" />
</a>

A tool for easy backup and restore utility for ClickHouse databases with support for many cloud and non-cloud storage types.

### Don't run `clickhouse-backup` remotely
During backup and restore data, `clickhouse-backup` requires access to the same files as `clickhouse-server` in `/var/lib/clickhouse` folders.
For that reason, it's required to run `clickhouse-backup` on the same host or same Kubernetes Pod or the neighbor container on the same host where `clickhouse-server` ran.
**WARNING** You can backup and restore only schema when connect to remote `clickhouse-server` hosts.

## Features

- Easy creating and restoring backups of all or specific tables
- Efficient storing of multiple backups on the file system
- Uploading and downloading with streaming compression
- Works with AWS, GCS, Azure, Tencent COS, FTP, SFTP
- **Support for Atomic Database Engine**
- **Support for Replicated Database Engine**
- **Support for multi disks installations**
- **Support for custom remote storage types via `rclone`, `kopia`, `restic`, `rsync` etc**
- **Support for incremental backups on remote storage**
- **Support for custom SQL disks declared as `SETTINGS disk = disk(...)`** (ClickHouse 23.2+, tested from 24.8)
- **Smart deduplicating backups** with the `cas-*` commands — every backup is independent, only changed data is uploaded, and mutations don't blow up your storage bill (see below)

## Smart deduplicating backups (opt-in, ⚠️ EXPERIMENTAL)

> **EXPERIMENTAL.** The `cas-*` commands and on-disk layout are still under active development; future releases may bump `LayoutVersion` in a way that requires re-uploading existing CAS backups. Do not rely on CAS as the sole copy of production data yet — keep a parallel v1 backup (or a copy outside the CAS namespace) until the feature is marked stable. Evaluate it on non-critical workloads first; report issues. See [`docs/cas-design.md`](docs/cas-design.md) for the full design.

Most backup tools force a tradeoff: full backups eat storage and bandwidth, while incremental backups are smaller but chain together — losing or rotating the wrong base backup breaks every dependent restore. ClickHouse mutations make this worse: a single `ALTER TABLE ... UPDATE` can rewrite one column and rename the part, leaving 99% of the bytes identical to the previous version but invisible to chain-based dedup.

The `cas-*` commands (`cas-upload`, `cas-download`, `cas-restore`, `cas-delete`, `cas-verify`, `cas-status`, `cas-prune`) use **content-addressed storage** to solve both problems. Files are keyed by their content hash, so identical bytes are stored once and shared across every backup that contains them — across mutations, across days, across tables. The result:

- **Smaller uploads than incremental, no base-backup dependency.** Each `cas-upload` only transfers files whose content isn't already in the remote — typically a small fraction of a full backup. Unlike incremental backups, every CAS backup is independently restorable. Delete any backup at any time without affecting the others.
- **Mutation-friendly.** An `ALTER UPDATE` on one column reuses every other column's bytes; the second backup uploads only the changed column.
- **Storage grows with new data, not with the number of backups.** Keeping 30 daily snapshots of a slowly-changing dataset costs roughly the same as keeping one.

### Quick start

In `config.yml`:

```yaml
cas:
  enabled: true
  cluster_id: my-prod-cluster   # required; identifies this source cluster
```

Then:

```sh
clickhouse-backup create my_backup            # snapshot the data locally
clickhouse-backup cas-upload my_backup        # push to remote (only new content)
clickhouse-backup cas-status                  # see counts, sizes, in-flight uploads
clickhouse-backup cas-restore my_backup       # restore (any backup, any time)
clickhouse-backup cas-delete   my_backup      # remove the backup's metadata atomically
clickhouse-backup cas-prune                   # reclaim blob bytes left behind by deletes
clickhouse-backup cas-verify   my_backup      # cheap integrity check (HEAD + size)
```

`cas-delete` only removes the per-backup metadata; the blob bytes are reclaimed by the periodic `cas-prune` mark-and-sweep GC. See [`docs/cas-operator-runbook.md`](docs/cas-operator-runbook.md) for cadence, monitoring, and recovery from a stranded prune marker.

CAS backups live under their own prefix in the remote bucket and don't interfere with the existing `upload` / `download` / `restore` commands — you can mix both in the same bucket if needed.

## Limitations

- ClickHouse above 1.1.54394 is supported
- Only MergeTree family tables engines (more table types for `clickhouse-server` 22.7+ and `USE_EMBEDDED_BACKUP_RESTORE=true`)

## Community

Altinity Backup for ClickHouse is a community effort sponsored by Altinity. The best way to reach us or ask questions is:

* Join the [Altinity Slack](https://altinity.com/slack) - Chat with the developers and other users
* Log an [issue on GitHub](https://github.com/Altinity/clickhouse-backup/issues) - Ask questions, log bugs and feature requests

## Support 

Altinity is the primary maintainer of clickhouse-backup. We offer a range of software and 
services related to ClickHouse. 

- [Official website](https://altinity.com/) - Get a high level overview of Altinity and our offerings.
- [Altinity.Cloud](https://altinity.com/cloud-database/) - Run ClickHouse in our cloud or yours.
- [Altinity Support](https://altinity.com/support/) - Get Enterprise-class support for ClickHouse.
- [Slack](https://altinity.com/slack) - Talk directly with ClickHouse users and Altinity devs.
- [Contact us](https://hubs.la/Q020sH3Z0) - Contact Altinity with your questions or issues.
- [Free consultation](https://hubs.la/Q020sHkv0) - Get a free consultation with a ClickHouse expert today.

## Installation

Download the latest binary from the [releases](https://github.com/Altinity/clickhouse-backup/releases) page and decompress with:

```shell
tar -zxvf clickhouse-backup.tar.gz
```

Use the official tiny Docker image and run it on a host with `clickhouse-server` installed:

```shell
docker run -u $(id -u clickhouse) --rm -it --network host -v "/var/lib/clickhouse:/var/lib/clickhouse" \
   -e CLICKHOUSE_PASSWORD="password" \
   -e S3_BUCKET="clickhouse-backup" \
   -e S3_ACCESS_KEY="access_key" \
   -e S3_SECRET_KEY="secret" \
   altinity/clickhouse-backup --help
```

Build from the sources (required go 1.21+):

```shell
GO111MODULE=on go install github.com/Altinity/clickhouse-backup/v2/cmd/clickhouse-backup@latest
```

## Brief description of how clickhouse-backup works

Data files are immutable in the `clickhouse-server`.
During a backup operation, `clickhouse-backup` creates file system hard links to existing `clickhouse-server` data parts via executing the `ALTER TABLE ... FREEZE` query.
During the restore operation, `clickhouse-backup` copies the hard links to the `detached` folder and executes the `ALTER TABLE ... ATTACH PART` query for each data part and each table in the backup.
A more detailed description is available here: https://www.youtube.com/watch?v=megsNh9Q-dw

## Signal handling

One-shot CLI commands (`create`, `upload`, `download`, `restore`, `delete`, `create_remote`, `restore_remote`, `watch`, ...):
- the first `SIGINT` (Ctrl+C) or `SIGTERM` cancels the running command: it unwinds, removes the shadow directories it froze (`FREEZE ... WITH NAME <uuid>`) and exits with a non-zero code; a `create` interrupted this way keeps its incomplete local backup directory, `clean_local_broken` or `backups_to_keep_local` retention removes it
- the second `SIGINT`/`SIGTERM` exits immediately without waiting for the cleanup to finish
- `SIGKILL` (including OOM kill and pod eviction) can't be handled, the frozen shadow of the table processed at that moment stays behind; every `FREEZE` is recorded in `<backup_name>/freezes.tmp` before it is executed, so the next `clean`, `delete local`, `clean_local_broken` or retention run unfreezes it, see `clean` for details

`server` mode:
- `SIGTERM` cancels all running commands (same as `POST /backup/kill` for each of them), removes their pid files and stops the API server; in Kubernetes make sure `terminationGracePeriodSeconds` covers the shadow cleanup of a big table, otherwise the following `SIGKILL` leaves it for the next `clean`
- `SIGHUP` reloads the config and restarts the API server, running commands are canceled the same way as via `POST /restart`

## Logging

All log messages go to stderr. stdout only carries the command output (`list`, `tables`, `print-config`, ...), so it can be piped to other tools, e.g. `clickhouse-backup list remote --format json | jq`.
To keep the log in a file, redirect stderr as well:

```shell
clickhouse-backup create_remote my_backup >> clickhouse-backup.log 2>&1
```

`docker logs` and `kubectl logs` show only the output of the container's main process, e.g. `clickhouse-backup server` in a sidecar container.
A command started with `docker exec` or `kubectl exec` writes its log to the exec session, so it doesn't appear in the container log.
To get it there, run the command through the [API](#api), e.g. `POST /backup/create_remote` or `INSERT INTO system.backup_actions`: the server executes it in its own process.

Use `log_level` / `LOG_LEVEL` to change the verbosity.

## Default Config File

By default, the config file is located at `/etc/clickhouse-backup/config.yml`, but it can be redefined via the `CLICKHOUSE_BACKUP_CONFIG` environment variable or via `--config` command line parameter.
All options can be overwritten via environment variables.
Use `clickhouse-backup default-config` to print the default config.

## Configurable Parameters

Use `clickhouse-backup print-config` to print the current config.
Environment variables can override each config parameter defined in the config file. Their names should be UPPERCASE, and exact names are provided after the comment character `#.`
The following values are not defaults; they explain what each config parameter with an example.

```yaml
general:
  remote_storage: none           # REMOTE_STORAGE, choice from: `azblob`,`gcs`,`s3`, etc; if `none` then `upload` and `download` commands will fail.
  max_file_size: 1073741824      # MAX_FILE_SIZE, 1G by default, useless when upload_by_part is true, use to split data parts files by archives
  backups_to_keep_local: 0       # BACKUPS_TO_KEEP_LOCAL, how many latest local backup should be kept, 0 means all created backups will be stored on local disk
                                 # -1 means backup will keep after `create` but will delete after `create_remote` command
                                 # You can run `clickhouse-backup delete local <backup_name>` command to remove temporary backup files from the local disk
  backups_to_keep_remote: 0      # BACKUPS_TO_KEEP_REMOTE, how many latest backup should be kept on remote storage, 0 means all uploaded backups will be stored on remote storage.
                                 # If old backups are required for newer incremental backup then it won't be deleted. Be careful with long incremental backup sequences.
                                 # Backups are ordered by `creation_date` from backup metadata (upload date is used only for backups with unreadable metadata), so `rebase` doesn't change the backup position in the retention order.
  rebase_before_remove_old_remote: false # REBASE_BEFORE_REMOVE_OLD_REMOTE, makes `backups_to_keep_remote` a strict limit: when deletion is blocked by `required_backup` links from kept backups,
                                 # the oldest kept increment is rebased first (same as the `rebase` command, requires `upload_by_part: true` and the same `compression_format` for the whole chain),
                                 # so the whole out-of-window chain becomes deletable; rebase failure is not fatal and falls back to the legacy keep-required behavior.
  rebase_during_delete: false    # REBASE_DURING_DELETE, `delete remote <backup_name>` refuses to delete a backup which other backups require via `required_backup`,
                                 # when `true` every dependent increment is rebased first (same as the `rebase` command, requires `upload_by_part: true` and the same `compression_format` for the whole chain),
                                 # so the chain stays restorable and the backup becomes deletable; rebase copies data, so deletion time grows with the copied size, rebase failure is fatal and the backup is not deleted.
                                 # `delete local|remote --force` skips both the check and the rebase.
  log_level: info                # LOG_LEVEL, a choice from `debug`, `info`, `warning`, `error`
  disable_environment_override: false # can be set ONLY in the config file (has no environment variable name on purpose); when `true` config values come only from the config file,
                                 # all environment variables and the `--env` CLI flag are ignored during config loading;
                                 # protects against accidental overrides such as Kubernetes service-discovery variables (a `clickhouse` Service in the same namespace exports `CLICKHOUSE_PORT=tcp://...`)
  allow_empty_backups: false     # ALLOW_EMPTY_BACKUPS
  # Concurrency means parallel tables and parallel parts inside tables
  # For example, 4 means max 4 parallel tables and 4 parallel parts inside one table, so equals 16 concurrent streams
  download_concurrency: 1        # DOWNLOAD_CONCURRENCY, max 255, by default, the value is floor(AVAILABLE_CPU_CORES / 2). If result is < 1, then 1.
  download_transfer_concurrency: 0 # DOWNLOAD_TRANSFER_CONCURRENCY, global limit of concurrent part/archive transfers of one `download`, shared by all tables, so the last remaining table can use the slots released by finished tables instead of draining with only `download_concurrency` streams, 0 means download_concurrency^2 (the same maximum number of connections as the nested table/part limits), a negative value restores the legacy per-table limit
  download_table_order: largest_first # DOWNLOAD_TABLE_ORDER, `largest_first` or `metadata`, order in which `download` dispatches tables; `largest_first` starts big tables first, so they are not left to drain alone at the end of the download, only the dispatch order changes, restore order is not affected
  upload_concurrency: 1          # UPLOAD_CONCURRENCY, max 255, by default, the value is round(sqrt(AVAILABLE_CPU_CORES / 2)). If result is < 1, then 1.
  file_transfer_concurrency: 1   # FILE_TRANSFER_CONCURRENCY, max concurrent file streams inside one data part, applies only to `compression_format: none` (with archive formats one part is one stream), 1 means sequential transfer of part files. Extra streams only take free slots of the global transfer budget (`download_transfer_concurrency` for download, upload_concurrency^2 for upload) and never block, so the total number of connections never grows, they use slots left idle by other parts, mostly at the tail of a transfer with high-latency remote storage. Disabled for download when `download_transfer_concurrency` is negative. Try raising `upload_concurrency` / `download_concurrency` first, values above 8 rarely help
  rebase_concurrency: 1          # REBASE_CONCURRENCY, max 255, how many tables process in parallel during `rebase` command and how many CopyObject requests run in parallel inside each table, so up to rebase_concurrency^2 copies in flight, by default the same as download_concurrency.
  
  # Throttling speed for upload and download, enforced inline via a token-bucket rate limiter shared across all concurrent workers, so the value is an aggregate cap with smooth (non-bursty) throughput.
  # Throttling does NOT apply to server-side object disk copy (`CopyObject`, e.g. S3 server-side copy / Azure copy-blob), because those bytes move inside the cloud provider and never pass through clickhouse-backup. When server-side copy is unavailable (incompatible src/dst `remote_storage`, or a failed `CopyObject` falling back to streaming through local memory), the streaming copy IS throttled.
  # Throttling does NOT apply to `remote_storage: custom`, because data transfer happens inside your external upload/download command, not through clickhouse-backup.
  # When `clickhouse->use_embedded_backup_restore: true`, throttling is delegated to the ClickHouse server via the `max_backup_bandwidth` query setting passed in the BACKUP/RESTORE SETTINGS clause (requires ClickHouse 25.1+); upload_max_bytes_per_second applies to BACKUP, download_max_bytes_per_second to RESTORE. On older ClickHouse versions embedded transfers are not throttled.
  download_max_bytes_per_second: 0  # DOWNLOAD_MAX_BYTES_PER_SECOND, 0 means no throttling 
  upload_max_bytes_per_second: 0    # UPLOAD_MAX_BYTES_PER_SECOND, 0 means no throttling
  allow_missing_files_on_download: false # ALLOW_MISSING_FILES_ON_DOWNLOAD, salvage mode for partially corrupted remote backups: `download` and `restore_remote` skip data parts whose files are missing on remote storage (404/NoSuchKey/BlobNotFound) with an `error` log and drop them from local table metadata instead of failing, metadata files are never skipped, requires `upload_by_part: true`, `--allow-missing-files` CLI argument or `allow_missing_files` API parameter overrides it per command, see https://github.com/Altinity/clickhouse-backup/issues/1456
  download_disk_limit: 0            # DOWNLOAD_DISK_LIMIT, refuse `download` and `restore_remote` when usage of any local disk would exceed this percent (1..100) after download, 0 means no limit, `--disk-limit` CLI argument or `disk_limit` API parameter overrides it per command, see https://github.com/Altinity/clickhouse-backup/issues/1458
  # MAX_BROKEN_PART_RATIO, maximum allowed fraction (0..1) of broken data parts (e.g. caused by S3-disk or filesystem failures) that still produces a successful but partial backup during backup creation (`create`, and the create stage of `create_remote`).
  # 0 (default) preserves legacy behavior where any broken part stops the backup completely. When >0 and the broken/total part ratio stays at or below this value, creation skips the broken parts, logs a warning, and the backup is marked successful.
  # Skipped parts are recorded in the `broken_parts` section of the table metadata json (next to `parts`) and counted in the `clickhouse_backup_failed_parts_count` prometheus metric in server mode, see https://github.com/Altinity/clickhouse-backup/issues/1418
  max_broken_part_ratio: 0          # MAX_BROKEN_PART_RATIO

  # Buffer tuning for high-bandwidth (10Gbit+) networks, see https://github.com/Altinity/clickhouse-backup/issues/1376 and Examples.md#tuning-for-high-bandwidth-10gbit-networks
  pipe_buffer_size: 131072          # PIPE_BUFFER_SIZE, size in bytes of the in-memory ring buffer between the compression and the upload/download stream handlers, default 128KB; raise (e.g. 8388608 = 8MB) to let compression run ahead of uploads on fast networks
  download_copy_buffer_size: 0      # DOWNLOAD_COPY_BUFFER_SIZE, explicit buffer size in bytes for io.CopyBuffer during download/extract, 0 means use the Go default (32KB); raise (e.g. 1048576 = 1MB) to reduce syscalls per file on fast networks

  # zstd/gzip compression tuning, see https://github.com/Altinity/clickhouse-backup/issues/1378 and Examples.md#multi-threaded-zstdgzip-compression
  compression_use_multi_thread: true # COMPRESSION_USE_MULTI_THREAD, enable per-stream multi-threaded zstd/gzip compression and decompression; default true to match pre-1378 behavior (gzip always used pgzip). A single large table dominating a backup is gated by per-stream compression speed and gets no benefit from upload_concurrency/download_concurrency. Set false to save CPU when many tables upload in parallel. Only affects compression_format: zstd and gzip (silently ignored for other formats)
  compression_threads: 0            # COMPRESSION_THREADS, number of per-stream compression threads when compression_use_multi_thread is enabled (zstd concurrency / pgzip block workers), 0 means auto (GOMAXPROCS); must be unset/0 when compression_use_multi_thread is false
  compression_buffer_size: 0        # COMPRESSION_BUFFER_SIZE, compression buffer size in bytes, 0 keeps library defaults. Meaning and valid range depend on compression_format and compression_use_multi_thread: zstd = encoder window (power of two, 1024..536870912, e.g. 4194304 = 4MB); single-threaded gzip = DEFLATE window (32..32768); multi-threaded gzip = pgzip block size (>16384). Other formats reject it
  
  # when table data contains in system.disks with type=ObjectStorage, then we need execute remote copy object in object storage service provider, this parameter can restrict how many files will copied in parallel  for each table 
  object_disk_server_side_copy_concurrency: 32
  # when CopyObject failure or object disk storage and backup destination have incompatible, will warning about possible high network traffic 
  allow_object_disk_streaming: false
  
  # RESTORE_SCHEMA_ON_CLUSTER, execute all schema related SQL queries with `ON CLUSTER` clause as Distributed DDL.
  # Check `system.clusters` table for the correct cluster name, also `system.macros` can be used.
  # This isn't applicable when `use_embedded_backup_restore: true`
  restore_schema_on_cluster: ""
  upload_by_part: true           # UPLOAD_BY_PART
  download_by_part: true         # DOWNLOAD_BY_PART
  use_resumable_state: true      # USE_RESUMABLE_STATE, allow resume upload and download according to the <backup_name>.resumable file. Resumable state is not supported for custom method in remote storage.

  # RESTORE_DATABASE_MAPPING, restore rules from backup databases to target databases, which is useful when changing destination database, all atomic tables will be created with new UUIDs.
  # The format for this env variable is "src_db1:target_db1,src_db2:target_db2". For YAML please continue using map syntax
  restore_database_mapping: {}

  # RESTORE_TABLE_MAPPING, restore rules from backup tables to target tables, which is useful when changing destination tables.
  # The format for this env variable is "src_table1:target_table1,src_table2:target_table2". For YAML please continue using map syntax
  restore_table_mapping: {}

  retries_on_failure: 3          # RETRIES_ON_FAILURE, how many times to retry after a failure during upload or download
  retries_pause: 5s              # RETRIES_PAUSE, duration time to pause after each download or upload failure
  retries_jitter: 30             # RETRIES_JITTER, percent of RETRIES_PAUSE for jitter to avoid same time retries from parallel operations
  delete_batch_size: 1000        # DELETE_BATCH_SIZE, default batch size for bulk DeleteObjects() requests in remote storages that support batch delete (e.g. S3); upper bound for one API call, must be between 1 and 1000 for s3

  # callback_url - CALLBACK_URL, optional HTTP endpoint notified with POST application/json when a backup command completes
  # (API, one-shot CLI commands, and each watch-loop iteration). API `?callback=` overrides this when non-empty.
  # Payload always includes status (success|error|cancel), error (empty string on success), operation_id, command and duration.
  # Read-only commands (list, tables, status, ...) never send a callback.
  # Callbacks are sent asynchronously; failures are logged and never change the backup command exit code / result.
  callback_url: ""
  callback_timeout: 5s           # CALLBACK_TIMEOUT, max wait for the completion callback HTTP POST

  # status_history_size - STATUS_HISTORY_SIZE, how many finished operations are kept in the in-memory
  # status list exposed by `/backup/status` and `system.backup_actions`. `watch` records one operation
  # per iteration, so the history needs an upper bound. Operations still running are never dropped.
  status_history_size: 1000

  watch_interval: 1h       # WATCH_INTERVAL, use only for `watch` command, backup will create every 1h
  full_interval: 24h       # FULL_INTERVAL, use only for `watch` command, full backup will create every 24h
  watch_backup_name_template: "shard{shard}-{type}-{time:20060102150405}" # WATCH_BACKUP_NAME_TEMPLATE, used only for `watch` command, macros values will apply from `system.macros` for time:XXX, look format in https://go.dev/src/time/format.go
  
  # watch_schedules - WATCH_SCHEDULES, use only for `watch` command, named cron driven backup chains, mutually exclusive with watch_interval/full_interval
  # `name` added as prefix to watch_backup_name_template to isolate backup chains, `full` and `increment` are cron expressions (standard 5 fields, optional leading seconds field, @every/@daily descriptors)
  # `full_type: rebase` creates scheduled full backup as increment + `rebase` command (server-side copy of previous chain instead of full re-upload)
  # `delete_previous_cycle: true` deletes all older backups of the chain after successful full backup
  # in WATCH_SCHEDULES env variable use `name=daily,full=0 0 * * *,increment=0 * * * *;name=weekly,full=@weekly` format, `;` as separator between schedules
  # watch_schedules:
  #   - name: daily
  #     full: "0 0 * * *"
  #     increment: "0 * * * *"
  #     full_type: create
  #     delete_previous_cycle: false
  watch_schedules: []
  
  sharded_operation_mode: none       # SHARDED_OPERATION_MODE, how different replicas will shard backing up data for tables. Options are: none (no sharding), table (table granularity), database (database granularity), first-replica (on the lexicographically sorted first active replica). If left empty, then the "none" option will be set as default.
  
  cpu_nice_priority: 15    # CPU niceness priority, to allow throttling CPU intensive operation, more details https://manpages.ubuntu.com/manpages/xenial/man1/nice.1.html
  io_nice_priority: "idle" # IO niceness priority, to allow throttling DISK intensive operation, more details https://manpages.ubuntu.com/manpages/xenial/man1/ionice.1.html, on macOS mapped to setiopolicy_np(3): none=IOPOL_DEFAULT, realtime=IOPOL_IMPORTANT, best-effort=IOPOL_STANDARD, idle=IOPOL_THROTTLE
  
  rbac_backup_always: true # always backup RBAC objects
  rbac_restore_always: false # RBAC_RESTORE_ALWAYS, always restore RBAC objects during `restore` and `restore_remote` like `--rbac`, disabled by default cause it overwrites existing RBAC objects and restarts clickhouse-server
  rbac_conflict_resolution: "recreate"  # RBAC_CONFLICT_RESOLUTION, action when RBAC object with the same name already exists during restore, allowed values "recreate", "ignore", "fail"

  config_backup_always: false # always backup CONFIGS, disabled by default cause configuration shall be manage via Infrastructure as Code approach
  config_restore_always: false # CONFIG_RESTORE_ALWAYS, always restore CONFIGS during `restore` and `restore_remote` like `--configs`, disabled by default cause it overwrites existing configuration files and restarts clickhouse-server
  named_collections_backup_always: false # always backup Named Collections, disabled by default cause configuration shall be manage via Infrastructure as Code approach 
  named_collections_restore_always: false # NAMED_COLLECTIONS_RESTORE_ALWAYS, always restore Named Collections during `restore` and `restore_remote` like `--named-collections`, disabled by default cause it drops and re-creates existing SQL named collections with the same names
  
clickhouse:
  username: default                # CLICKHOUSE_USERNAME
  password: ""                     # CLICKHOUSE_PASSWORD
  host: localhost                  # CLICKHOUSE_HOST, To make backup data `clickhouse-backup` requires access to the same file system as clickhouse-server, so `host` should localhost or address of another docker container on the same machine, or IP address bound to some network interface on the same host.
  port: 9000                       # CLICKHOUSE_PORT, don't use 8123, clickhouse-backup doesn't support HTTP protocol
  # CLICKHOUSE_DISK_MAPPING, use this mapping when your `system.disks` are different between the source and destination clusters during backup and restore process.
  # The format for this env variable is "disk_name1:disk_path1,disk_name2:disk_path2". For YAML please continue using map syntax.
  # If destination disk is different from source backup disk then you need to specify the destination disk in the config file:

  # disk_mapping:
  #  disk_destination: /var/lib/clickhouse/disks/destination
  
  # `disk_destination`  needs to be referenced in backup (source config), and all names from this map (`disk:path`) shall exist in `system.disks` on destination server.
  # During download of the backup from remote location (s3), if `name` is not present in `disk_mapping` (on the destination server config too) then `default` disk path will used for download.
  # `disk_mapping` is used to understand during download where downloaded parts shall be unpacked (which disk) on destination server and where to search for data parts directories during restore.
  # `disk_mapping` is also required when clickhouse-server is started with a relative `<path>./</path>` (ClickHouse 25.x and older then report relative paths in `system.disks`):
  # set `default` to the absolute clickhouse-server data path, it is used as the root to resolve the relative paths of all other disks, otherwise clickhouse-backup fails with an explicit error.
  disk_mapping: {}
  # CLICKHOUSE_SKIP_TABLES, the list of tables (pattern are allowed) which are ignored during backup and restore process
  # The format for this env variable is "pattern1,pattern2,pattern3". For YAML please continue using list syntax
  skip_tables:
    - system.*
    - INFORMATION_SCHEMA.*
    - information_schema.*
  # CLICKHOUSE_SKIP_TABLE_ENGINES, the list of tables engines which are ignored during backup, upload, download, restore process
  # The format for this env variable is "Engine1,Engine2,engine3". For YAML please continue using array syntax
  skip_table_engines: []
  # CLICKHOUSE_SKIP_DISKS, list of disk names which are ignored during create, upload, download and restore command
  # The format for this env variable is "Disk1,disk2,disk3". For YAML please continue using array syntax
  # a `cache` disk and the disk it wraps are one disk for clickhouse-backup, named as the wrapped disk in the backup, either of the two names skips both
  skip_disks: []
  # CLICKHOUSE_SKIP_DISK_TYPES, list of disk types which are ignored during create, upload, download and restore command
  # The format for this env variable is "Engine1,Engine2,engine3". For YAML please continue using array syntax
  skip_disk_types: []
  timeout: 5m                  # CLICKHOUSE_TIMEOUT
  freeze_by_part: false        # CLICKHOUSE_FREEZE_BY_PART, allow freezing by part instead of freezing the whole table
  freeze_by_part_where: ""     # CLICKHOUSE_FREEZE_BY_PART_WHERE, allow parts filtering during freezing when freeze_by_part: true
  secure: false                # CLICKHOUSE_SECURE, use TLS encryption for connection
  skip_verify: false           # CLICKHOUSE_SKIP_VERIFY, skip certificate verification and allow potential certificate warnings
  sync_replicated_tables: true # CLICKHOUSE_SYNC_REPLICATED_TABLES
  tls_key: ""                  # CLICKHOUSE_TLS_KEY, filename with TLS key file
  tls_cert: ""                 # CLICKHOUSE_TLS_CERT, filename with TLS certificate file
  tls_ca: ""                   # CLICKHOUSE_TLS_CA, filename with TLS custom authority file
  log_sql_queries: true        # CLICKHOUSE_LOG_SQL_QUERIES, logging `clickhouse-backup` SQL queries on `info` level, when true, `debug` level when false
  debug: false                 # CLICKHOUSE_DEBUG
  # CLICKHOUSE_FORCE_REBALANCE, when true, forces disk rebalancing during download even when the backup's disk
  # name exists on the target server. This is useful when restoring a backup taken on a single-disk machine
  # to a target with multiple JBOD disks under the same storage policy (e.g. both named "default").
  # Without this option, all data lands on the built-in "default" disk because the rebalancing logic
  # only triggers when the disk name is missing. With force_rebalance, parts are distributed across
  # all disks in the matching storage policy using the "least_used" strategy.
  force_rebalance: false       # CLICKHOUSE_FORCE_REBALANCE
  config_dir:      "/etc/clickhouse-server"              # CLICKHOUSE_CONFIG_DIR
  # CLICKHOUSE_KEEPER_IDENTITY, `user:password` for ClickHouse Keeper / ZooKeeper digest auth, used when backing up or restoring
  # `user_directories.replicated` RBAC objects and keeper-stored named collections. By default it is read from `<zookeeper><identity>`
  # in `preprocessed_configs/config.xml`; set it here when the server config hides the value (`hide_in_preprocessed="1"`, `from_env`)
  keeper_identity: ""
  # CLICKHOUSE_RESTART_COMMAND, use this command when restoring with --rbac, --rbac-only or --configs, --configs-only options
  # will split command by ; and execute one by one, all errors will logged and ignore
  # available prefixes
  # - sql: will execute SQL query
  # - exec: will execute command via shell
  restart_command: "exec:systemctl restart clickhouse-server" 
  ignore_not_exists_error_during_freeze: true # CLICKHOUSE_IGNORE_NOT_EXISTS_ERROR_DURING_FREEZE, helps to avoid backup failures when running frequent CREATE / DROP tables and databases during backup, `clickhouse-backup` will ignore `code: 60` and `code: 81` errors during execution of `ALTER TABLE ... FREEZE`
  check_replicas_before_attach: true # CLICKHOUSE_CHECK_REPLICAS_BEFORE_ATTACH, helps avoiding concurrent ATTACH PART execution when restoring ReplicatedMergeTree tables
  default_replica_path: "/clickhouse/tables/{cluster}/{shard}/{database}/{table}" # CLICKHOUSE_DEFAULT_REPLICA_PATH, will use during restore Replicated tables without macros in replication_path if replica already exists, to avoid restoring conflicts
  default_replica_name: "{replica}" # CLICKHOUSE_DEFAULT_REPLICA_NAME, will use during restore Replicated tables without macros in replica_name if replica already exists, to avoid restoring conflicts
  # CLICKHOUSE_REBIND_REPLICA_PATH_IF_EXISTS, opt-in fallback for restoring ReplicatedMergeTree tables (https://github.com/Altinity/clickhouse-backup/issues/1428).
  # A foreign/renamed table that still occupies our resolved ZK replica path on THIS node is always detected via system.replicas and rebound to default_replica_path regardless of this flag (https://github.com/Altinity/clickhouse-backup/issues/849).
  # This flag ONLY covers the residual case where the ZK path has leftover children but NO local table uses it (async-stale state after a DROP). That case is observationally identical to a temporarily-offline HA sibling replica, so it stays opt-in and defaults to false.
  # WARNING: MUST be false during a concurrent multi-replica (HA) restore, otherwise rebinding a path held by a live sibling causes split-brain. Can be overridden per invocation with the `--rebind-replica-path-if-exists` flag of `restore`/`restore_remote`.
  rebind_replica_path_if_exists: false # CLICKHOUSE_REBIND_REPLICA_PATH_IF_EXISTS
  # CLICKHOUSE_DROP_REPLICA_IF_EXISTS, opt-in alternative to the replica path rebind for restoring ReplicatedMergeTree tables (https://github.com/Altinity/clickhouse-backup/issues/1162).
  # When our OWN replica entry `<replica_path>/replicas/<replica_name>` still exists in ZooKeeper but no local table uses that path, execute `SYSTEM DROP REPLICA '<replica_name>' FROM ZKPATH '<replica_path>'` and restore the table with the ORIGINAL replication path from the backup instead of silently switching it to `default_replica_path` / `default_replica_name`.
  # Requires ClickHouse >= 20.4, restore fails when the drop is impossible (too old server, or a local table still uses the path). The statement is executed only on the current node, without ON CLUSTER, because the replica name and path are already resolved with the macros of this node.
  # WARNING: MUST be false during a concurrent multi-replica (HA) restore, a leftover replica entry is indistinguishable from an entry of a live sibling replica. Can be overridden per invocation with the `--drop-replica-if-exists` flag of `restore`/`restore_remote`.
  drop_replica_if_exists: false # CLICKHOUSE_DROP_REPLICA_IF_EXISTS
  # CLICKHOUSE_SKIP_RESTORE_NON_SHARDED_REPLICATED_TABLES, restore the data of non-sharded replicated tables on one node of the cluster only (https://github.com/Altinity/clickhouse-backup/issues/1181).
  # A non-sharded table is a Replicated*MergeTree whose ZooKeeper path from the backup DDL (for the short syntax `default_replica_path` from system.settings) resolves to the same value on every shard,
  # so every replica of every shard joins one replication queue and the data restored on several nodes would be duplicated or rejected by `check_replicas_before_attach`.
  # The macro names don't matter, only their values: `{database}`, `{table}` and `{uuid}` (restore puts the table UUID from the backup there, a table created ON CLUSTER has one UUID everywhere) are the same for the table on every node,
  # any other macro is resolved with system.macros of one replica of each shard, read with `cluster('<skip_check_non_sharded_replicated_tables_cluster>', system.macros)` only when such a macro is present.
  # A literal per shard path, e.g. `/clickhouse/tables/01/db/t`, can't be told apart from a cluster wide one, don't enable this option for such tables.
  # The node which restores the data is the first replica of the first shard (min shard_num, min replica_num) of `skip_check_non_sharded_replicated_tables_cluster` in system.clusters of the current node.
  # On a single shard cluster every replicated table is non-sharded, the data is restored on the first replica and replicated to the others.
  # Every other node restores the schema of these tables (with `--rm` the tables and databases are dropped and created again as usual) and skips only their data: it's not attached, not downloaded by `restore_remote --streaming`, and `--data --partitions` doesn't drop their partitions. The data arrives through replication.
  # So set the option to true with the same value of `skip_check_non_sharded_replicated_tables_cluster` on every node of the cluster, a shared config.yml works. The skipped tables are logged in one warning and listed in `skipped_data_tables` of `restore --dry-run`.
  # When replicated tables are selected and the cluster is missing in system.clusters, the current node is not its replica, all replicas of some shard are unavailable or a macro is not defined on some shard, the restore fails before any DROP. No query is executed when the option is false or no replicated table is selected.
  # When the replica of a non-sharded table already exists in ZooKeeper, the original path is kept instead of rebinding to `default_replica_path` which contains `{shard}`, CREATE fails with REPLICA_ALREADY_EXISTS, use `drop_replica_if_exists: true` to drop the existing replica.
  # Not supported with `use_embedded_backup_restore: true` and `restore_cloud` (restore fails). Non-streaming `restore_remote` downloads the whole backup and skips the data on restore.
  skip_restore_non_sharded_replicated_tables: false # CLICKHOUSE_SKIP_RESTORE_NON_SHARDED_REPLICATED_TABLES
  # CLICKHOUSE_SKIP_CHECK_NON_SHARDED_REPLICATED_TABLES_CLUSTER, cluster name from system.clusters (macros are applied) which defines the shards and the node restoring the data of non-sharded replicated tables when `skip_restore_non_sharded_replicated_tables: true`,
  # the value is unrelated to `use_embedded_backup_restore_cluster` and `restore_schema_on_cluster`, an empty value is an error when replicated tables are selected.
  skip_check_non_sharded_replicated_tables_cluster: "{cluster}" # CLICKHOUSE_SKIP_CHECK_NON_SHARDED_REPLICATED_TABLES_CLUSTER
  # CLICKHOUSE_ALWAYS_SHARDED_MACROS, macros which are expected to differ between shards, a configuration check only, the classification uses the macro values.
  # When such a macro from a ZooKeeper path has the same value on every shard of a multi shard cluster, restore logs a warning, usually <macros> or <remote_servers> is wrong, the tables with it are non-sharded.
  # The format for this env variable is "macro1,macro2", braces are optional.
  always_sharded_macros: ["shard"] # CLICKHOUSE_ALWAYS_SHARDED_MACROS
  use_embedded_backup_restore: false # CLICKHOUSE_USE_EMBEDDED_BACKUP_RESTORE, use BACKUP / RESTORE SQL statements instead of regular SQL queries to use features of modern ClickHouse server versions
  use_embedded_backup_restore_cluster: "" # CLICKHOUSE_USE_EMBEDDED_BACKUP_RESTORE_CLUSTER, add ON CLUSTER clause to BACKUP / RESTORE SQL statements when `use_embedded_backup_restore: true`, value is cluster name from system.clusters, e.g. "{cluster}", every node writes its own `shards/N/replicas/M/` part into the SAME shared destination (S3 / GCS / AzureBlob or a shared mount, node local disks don't work), `create`, `create_remote`, `restore`, `restore_remote` on one node drive the other nodes through their `system.backup_actions` tables, so every node needs a running `clickhouse-backup server` with `api.create_integration_tables: true` and the same `clickhouse.username` / `clickhouse.password` / `clickhouse.secure` (system.clusters has no secure column, the initiator connects to other nodes with remote() or remoteSecure() according to its own `clickhouse.secure`), the same `remote_storage` `path` on all nodes, the initiator writes `.backup`, `metadata.json` (tagged `embedded,cluster=<name>`), rbac, configs, named collections, each node writes `shards/N/replicas/M/metadata/<db>/<table>.json`, `delete local <name>` on one node is propagated to the other nodes, `delete remote` is not (shared destination)
  embedded_backup_disk: ""  # CLICKHOUSE_EMBEDDED_BACKUP_DISK - disk from system.disks which will use when `use_embedded_backup_restore: true`
  backup_mutations: true # CLICKHOUSE_BACKUP_MUTATIONS, allow backup mutations from system.mutations WHERE is_done=0 and apply it during restore
  restore_as_attach: false # CLICKHOUSE_RESTORE_AS_ATTACH, allow restore tables which have inconsistent data parts structure and mutations in progress
  restore_distributed_cluster: "" # CLICKHOUSE_RESTORE_DISTRIBUTED_CLUSTER, cluster name (can use macros) which will use during restore `engine=Distributed` tables, when cluster defined in backup table definition not exists in `system.clusters`
  check_parts_columns: true # CLICKHOUSE_CHECK_PARTS_COLUMNS, check data types from system.parts_columns during create backup to guarantee mutation is complete
  parts_columns_batch_size: 25 # CLICKHOUSE_PARTS_COLUMNS_BATCH_SIZE, batch size for system.parts_columns checks
  parts_columns_max_bytes_before_external_group_by: 100000000 # CLICKHOUSE_PARTS_COLUMNS_MAX_BYTES_BEFORE_EXTERNAL_GROUP_BY, `max_bytes_before_external_group_by` setting injected into the system.parts_columns check query, 0 means don't inject the setting
  parts_columns_max_memory_usage: 200000000 # CLICKHOUSE_PARTS_COLUMNS_MAX_MEMORY_USAGE, `max_memory_usage` setting injected into the system.parts_columns check query, 0 means don't inject the setting
  max_connections: 0 # CLICKHOUSE_MAX_CONNECTIONS, how many parallel connections could be opened during operations
azblob:
  endpoint_schema: "https"            # AZBLOB_ENDPOINT_SCHEMA, URL scheme used to build the AZBLOB endpoint (e.g. http for Azurite emulator)
  endpoint_suffix: "core.windows.net" # AZBLOB_ENDPOINT_SUFFIX
  account_name: ""               # AZBLOB_ACCOUNT_NAME
  account_key: ""                # AZBLOB_ACCOUNT_KEY
  sas: ""                        # AZBLOB_SAS
  use_managed_identity: false    # AZBLOB_USE_MANAGED_IDENTITY
  container: ""                  # AZBLOB_CONTAINER
  assume_container_exists: false # AZBLOB_ASSUME_CONTAINER_EXISTS, enables assignment of rights granting clickhouse-backup access only to blobs in the container
  path: ""                       # AZBLOB_PATH, `system.macros` values can be applied as {macro_name}
  object_disk_path: ""           # AZBLOB_OBJECT_DISK_PATH, path for backup of part from clickhouse object disks, if object disks present in clickhouse, then shall not be zero and shall not be prefixed by `path`
  compression_level: 1           # AZBLOB_COMPRESSION_LEVEL
  compression_format: tar        # AZBLOB_COMPRESSION_FORMAT, allowed values tar, lz4, bzip2, gzip, sz, xz, brortli, zstd, `none` for upload data part folders as is
  sse_key: ""                    # AZBLOB_SSE_KEY
  max_parts_count: 256           # AZBLOB_MAX_PARTS_COUNT, number of parts for AZBLOB uploads, for properly calculate buffer size
  chunk_size: 0                  # AZBLOB_CHUNK_SIZE, fixed block size for uploads, used when ceil(file size / chunk_size) <= max_parts_count, otherwise file size / max_parts_count, clamped to [2MiB, 4000MiB]; 0 means file size / max_parts_count clamped to [2MiB, 10MiB]; with chunk_size > 0 the fallback block size could reach 4000MiB, each upload allocates up to buffer_count * block size bytes of memory, multiplied by the number of concurrent uploads
  buffer_count: 3                # AZBLOB_MAX_BUFFERS, similar with S3_CONCURRENCY
  timeout: 4h                    # AZBLOB_TIMEOUT, per-blob upload/download/delete operation timeout (Go duration), defaults to 4h
  delete_concurrency: 50         # AZBLOB_DELETE_CONCURRENCY, how many blobs delete in parallel during clean/delete operations
  debug: false                   # AZBLOB_DEBUG
s3:
  access_key: ""                   # S3_ACCESS_KEY
  secret_key: ""                   # S3_SECRET_KEY
  bucket: ""                       # S3_BUCKET
  endpoint: ""                     # S3_ENDPOINT
  region: us-east-1                # S3_REGION
  # AWS changed S3 defaults in April 2023 so that all new buckets have ACL disabled: https://aws.amazon.com/blogs/aws/heads-up-amazon-s3-security-changes-are-coming-in-april-of-2023/
  # They also recommend that ACLs are disabled: https://docs.aws.amazon.com/AmazonS3/latest/userguide/ensure-object-ownership.html
  # use `acl: ""` if you see "api error AccessControlListNotSupported: The bucket does not allow ACLs"
  acl: private                     # S3_ACL 
  assume_role_arn: ""              # S3_ASSUME_ROLE_ARN
  force_path_style: false          # S3_FORCE_PATH_STYLE, set to `true` for S3-compatible storage (MinIO, Ceph, etc.) or when using custom endpoints that require path-style URLs (https://endpoint/bucket/key) instead of virtual-hosted style (https://bucket.endpoint/key)
  path: ""                         # S3_PATH, `system.macros` values can be applied as {macro_name}
  object_disk_path: ""             # S3_OBJECT_DISK_PATH, path for backup of part from clickhouse object disks, if object disks present in clickhouse, then shall not be zero and shall not be prefixed by `path`
  disable_ssl: false               # S3_DISABLE_SSL
  compression_level: 1             # S3_COMPRESSION_LEVEL
  compression_format: tar          # S3_COMPRESSION_FORMAT, allowed values tar, lz4, bzip2, gzip, sz, xz, brortli, zstd, `none` for upload data part folders as is
  # look at details in https://docs.aws.amazon.com/AmazonS3/latest/userguide/UsingKMSEncryption.html
  sse: ""                          # S3_SSE, empty (default), AES256, or aws:kms
  sse_customer_algorithm: ""       # S3_SSE_CUSTOMER_ALGORITHM, encryption algorithm, for example, AES256
  sse_customer_key: ""             # S3_SSE_CUSTOMER_KEY, customer-provided encryption key use `openssl rand 32 > aws_sse.key` and `cat aws_sse.key | base64` 
  sse_customer_key_md5: ""         # S3_SSE_CUSTOMER_KEY_MD5, 128-bit MD5 digest of the encryption key according to RFC 1321 use `cat aws_sse.key |  openssl dgst -md5 -binary | base64`
  sse_kms_key_id: ""               # S3_SSE_KMS_KEY_ID, if S3_SSE is aws:kms then specifies the ID of the Amazon Web Services Key Management Service
  sse_kms_encryption_context: ""   # S3_SSE_KMS_ENCRYPTION_CONTEXT, base64-encoded UTF-8 string holding a JSON with the encryption context
                                   # Specifies the Amazon Web Services KMS Encryption Context to use for object encryption.
                                   # This is a collection of non-secret key-value pairs that represent additional authenticated data.
                                   # When you use an encryption context to encrypt data, you must specify the same (an exact case-sensitive match)
                                   # encryption context to decrypt the data. An encryption context is supported only on operations with symmetric encryption KMS keys
  disable_cert_verification: false # S3_DISABLE_CERT_VERIFICATION
  use_custom_storage_class: false  # S3_USE_CUSTOM_STORAGE_CLASS
  storage_class: STANDARD          # S3_STORAGE_CLASS, by default allow only from list https://github.com/aws/aws-sdk-go-v2/blob/main/service/s3/types/enums.go#L787-L799
  concurrency: 1                   # S3_CONCURRENCY, default: (download_concurrency + 1)
  chunk_size: 5242880              # S3_CHUNK_SIZE, fixed part size for multipart upload, download and copy, used when ceil(file size / chunk_size) <= max_parts_count, otherwise file size / max_parts_count, 0 means always file size / max_parts_count, result is clamped to [5MiB, 5GiB] (minimum 128MiB for CopyObject); each multipart upload allocates about (concurrency + 2) * part size bytes of memory, multiplied by the number of concurrent uploads, so a bigger value like 67108864 makes big files upload as fewer bigger parts at the cost of memory
  max_parts_count: 4000            # S3_MAX_PARTS_COUNT, number of parts for S3 multipart uploads and downloads
  allow_multipart_download: false  # S3_ALLOW_MULTIPART_DOWNLOAD, allow faster multipart download speed, but will require additional disk space, download_concurrency * part size in worst case
  multipart_download_type: range   # S3_MULTIPART_DOWNLOAD_TYPE, `range` (default) uses byte ranges of `chunk_size` pinned with `If-Match` to the object ETag, `part` uses partNumber GETs (fails with HTTP 412 on Ceph RGW, where every part has its own ETag); applies only when multipart download actually runs (`allow_multipart_download: true` and `download_max_bytes_per_second: 0`, because `BackupDestination.DownloadCompressedStream` still forces the single-stream reader when a rate limit is set)
  checksum_algorithm: ""           # S3_CHECKSUM_ALGORITHM, use it when you use object lock which allow to avoid delete keys from bucket until some timeout after creation, use CRC32 as fastest
  request_content_md5: false       # S3_REQUEST_CONTENT_MD5, set to true for S3-compatible storage that requires Content-MD5 header for DeleteObjects API (e.g., some MinIO configurations), see https://github.com/aws/aws-sdk-go-v2/discussions/2960
  retry_mode: standard             # S3_RETRY_MODE, AWS SDK retry mode, allowed values: standard, adaptive
  delete_concurrency: 10           # S3_DELETE_CONCURRENCY, how many parallel DeleteObjects requests during clean/delete operations
  delete_batch_min_size: 0         # S3_DELETE_BATCH_MIN_SIZE, when a whole DeleteObjects batch fails, split it in halves and retry until the batch is not bigger than this value, 0 disables splitting; some S3-compatible gateways (e.g. DigitalOcean Spaces) reset the response when the batch contains large objects, see https://github.com/Altinity/clickhouse-backup/issues/1532
  delete_batch_fallback_to_single: true # S3_DELETE_BATCH_FALLBACK_TO_SINGLE, when a whole DeleteObjects batch fails (after splitting down to delete_batch_min_size), delete its objects one by one with DeleteObject (delete_concurrency in parallel) instead of retrying the same failing batch

  # HTTP transport and buffer tuning for high-bandwidth (10Gbit+) networks, see https://github.com/Altinity/clickhouse-backup/issues/1376 and Examples.md#tuning-for-high-bandwidth-10gbit-networks
  http_max_idle_conns: 0              # S3_HTTP_MAX_IDLE_CONNS, http.Transport.MaxIdleConns, 0 keeps the AWS SDK default (100)
  http_max_idle_conns_per_host: 0     # S3_HTTP_MAX_IDLE_CONNS_PER_HOST, http.Transport.MaxIdleConnsPerHost, 0 keeps the AWS SDK default (10); raise (e.g. 128) to avoid serializing parallel up/downloads to the same endpoint when concurrency is high
  http_max_conns_per_host: 0          # S3_HTTP_MAX_CONNS_PER_HOST, http.Transport.MaxConnsPerHost, 0 keeps the AWS SDK default (2048)
  http_write_buffer_size: 0           # S3_HTTP_WRITE_BUFFER_SIZE, http.Transport.WriteBufferSize in bytes, 0 keeps the Go default (4KB); raise (e.g. 1048576 = 1MB) on fast networks
  http_read_buffer_size: 0            # S3_HTTP_READ_BUFFER_SIZE, http.Transport.ReadBufferSize in bytes, 0 keeps the Go default (4KB); raise (e.g. 1048576 = 1MB) on fast networks
  http_idle_conn_timeout: ""          # S3_HTTP_IDLE_CONN_TIMEOUT, http.Transport.IdleConnTimeout as a duration string, empty keeps the AWS SDK default (90s)

  # HTTP/2 health checks, only apply to endpoints which negotiate HTTP/2 (AWS S3 doesn't, most S3-compatible providers do), see https://github.com/Altinity/clickhouse-backup/issues/1490
  http2_send_ping_timeout: 30s        # S3_HTTP2_SEND_PING_TIMEOUT, PING the peer when no frame was received on the connection for that long, empty or 0s disables the health check
  http2_ping_timeout: 15s             # S3_HTTP2_PING_TIMEOUT, close the connection when the PING response doesn't arrive in time
  http2_write_byte_timeout: 60s       # S3_HTTP2_WRITE_BYTE_TIMEOUT, close the connection when a single write stalls for longer, in-flight requests fail and are retried on a fresh connection, empty or 0s disables it
  timeout: 30m                        # S3_TIMEOUT, http.Transport.ResponseHeaderTimeout as a duration string or a bare integer number of seconds, empty or 0 disables it; fails and retries requests which the server accepted but never answered (e.g. UploadPartCopy during server-side copy of object disk data), doesn't cut long uploads/downloads, see https://github.com/Altinity/clickhouse-backup/issues/1645

  # S3_OBJECT_LABELS, allow setup metadata for each object during upload, use {macro_name} from system.macros and {backupName} for current backup name
  # The format for this env variable is "key1:value1,key2:value2". For YAML please continue using map syntax
  object_labels: {}
  # S3_CUSTOM_STORAGE_CLASS_MAP, allow setup storage class depending on the backup name regexp pattern, format nameRegexp > className
  custom_storage_class_map: {}
  # S3_REQUEST_PAYER, define who will pay to request, look https://docs.aws.amazon.com/AmazonS3/latest/userguide/RequesterPaysBuckets.html for details, possible values requester, if empty then bucket owner
  request_payer: ""
  debug: false                     # S3_DEBUG
gcs:
  credentials_file: ""         # GCS_CREDENTIALS_FILE
  credentials_json: ""         # GCS_CREDENTIALS_JSON
  credentials_json_encoded: "" # GCS_CREDENTIALS_JSON_ENCODED, base64 encoded json with credentials
  sa_email: ""                 # GCS_SA_EMAIL, service account email for authorization without credentials
  # look https://cloud.google.com/storage/docs/authentication/managing-hmackeys#create how to get HMAC keys for access to bucket
  embedded_access_key: ""      # GCS_EMBEDDED_ACCESS_KEY, use it when `use_embedded_backup_restore: true`, `embedded_backup_disk: ""`, `remote_storage: gcs`
  embedded_secret_key: ""      # GCS_EMBEDDED_SECRET_KEY, use it when `use_embedded_backup_restore: true`, `embedded_backup_disk: ""`, `remote_storage: gcs`
  skip_credentials: false      # GCS_SKIP_CREDENTIALS, skip add credentials to requests to allow anonymous access to bucket
  endpoint: ""                 # GCS_ENDPOINT, use it for custom GCS endpoint/compatible storage. For example, when using custom endpoint via private service connect
  bucket: ""                   # GCS_BUCKET
  path: ""                     # GCS_PATH, `system.macros` values can be applied as {macro_name}
  object_disk_path: ""         # GCS_OBJECT_DISK_PATH, path for backup of part from clickhouse object disks, if object disks present in clickhouse, then shall not be zero and shall not be prefixed by `path`
  compression_level: 1         # GCS_COMPRESSION_LEVEL
  compression_format: tar      # GCS_COMPRESSION_FORMAT, allowed values tar, lz4, bzip2, gzip, sz, xz, brortli, zstd, `none` for upload data part folders as is
  storage_class: STANDARD      # GCS_STORAGE_CLASS
  chunk_size: 0                # GCS_CHUNK_SIZE, default 16 * 1024 * 1024 (16MB)
  client_pool_size: 500        # GCS_CLIENT_POOL_SIZE, default max(upload_concurrency, download concurrency) * 3, should be at least 3 times bigger than `UPLOAD_CONCURRENCY` or `DOWNLOAD_CONCURRENCY` in each upload and download case to avoid stuck
  delete_concurrency: 50       # GCS_DELETE_CONCURRENCY, how many objects delete in parallel during clean/delete operations
  upload_buffer_size: 131072   # GCS_UPLOAD_BUFFER_SIZE, io.CopyBuffer size in bytes feeding the GCS object writer, default 128KB; raise (e.g. 1048576 = 1MB) on high-bandwidth networks, see https://github.com/Altinity/clickhouse-backup/issues/1376
  # GCS_ALLOW_MULTIPART_UPLOAD, experimental: upload files bigger than `multipart_upload_min_size` as multiple parts (part size is `chunk_size`, minimum 5MiB) in parallel and compose them into the final object, see https://github.com/Altinity/clickhouse-backup/issues/1028
  # requires direct gRPC connection to storage.googleapis.com, not compatible with `endpoint`, `force_http` and `encryption_key`
  # temporary parts are written to the `gcs-go-sdk-pu-tmp/` prefix in the bucket root and deleted after compose; setup a bucket lifecycle rule for this prefix to clean up leftovers after crashes
  allow_multipart_upload: false
  upload_concurrency: 0        # GCS_UPLOAD_CONCURRENCY, how many parts of one file upload in parallel when `allow_multipart_upload` enabled, default min(4 + CPU/2, 16)
  multipart_upload_min_size: 1073741824 # GCS_MULTIPART_UPLOAD_MIN_SIZE, files smaller than this size in bytes use the regular single-stream upload, default 1GB
  # GCS_ALLOW_MULTIPART_DOWNLOAD, download each file as parallel range reads (part size is `chunk_size`) into a temporary file, requires additional disk space, see https://github.com/Altinity/clickhouse-backup/issues/1028
  allow_multipart_download: false
  download_concurrency: 1      # GCS_DOWNLOAD_CONCURRENCY, how many parts of one file download in parallel when `allow_multipart_download` enabled, default `max(CPU/2, 1) + 1`
  # GCS_RANGED_DOWNLOAD_CONCURRENCY, stream one large archive as N concurrent byte-range requests straight into decompression, without a temporary file and compatible with `download_max_bytes_per_second`,
  # one GCS read stream has a fixed ceiling, so a single big part is often the whole tail of a download, 0 or 1 disables, takes precedence over `allow_multipart_download` for archives >= `ranged_download_min_size`, see https://github.com/Altinity/clickhouse-backup/issues/1592
  ranged_download_concurrency: 0
  ranged_download_min_size: 67108864   # GCS_RANGED_DOWNLOAD_MIN_SIZE, archives smaller than this size in bytes keep the single-stream reader, at least 2 * `ranged_download_chunk_size`
  ranged_download_chunk_size: 33554432 # GCS_RANGED_DOWNLOAD_CHUNK_SIZE, bytes per range request, one chunk is one in-memory buffer
  ranged_download_max_buffers: 64      # GCS_RANGED_DOWNLOAD_MAX_BUFFERS, process-wide limit of chunk buffers in flight for all ranged readers, so extra memory is at most `ranged_download_max_buffers` * `ranged_download_chunk_size` (2GiB by default) however many archives are in flight
  # GCS_OBJECT_LABELS, allow setup metadata for each object during upload, use {macro_name} from system.macros and {backupName} for current backup name
  # The format for this env variable is "key1:value1,key2:value2". For YAML please continue using map syntax
  object_labels: {}
  # GCS_CUSTOM_STORAGE_CLASS_MAP, allow setup storage class depends on backup name regexp pattern, format nameRegexp > className
  custom_storage_class_map: {}
  debug: false                 # GCS_DEBUG
  force_http: false            # GCS_FORCE_HTTP
  # GCS_ENCRYPTION_KEY, base64-encoded 256-bit key for customer-supplied encryption (CSEK)
  # This encrypts backup data at rest using a key you control. Generate with: `openssl rand -base64 32`
  # See https://cloud.google.com/storage/docs/encryption/customer-supplied-keys
  encryption_key: ""
cos:
  url: ""                      # COS_URL
  timeout: 2m                  # COS_TIMEOUT
  secret_id: ""                # COS_SECRET_ID
  secret_key: ""               # COS_SECRET_KEY
  path: ""                     # COS_PATH, `system.macros` values can be applied as {macro_name}
  object_disk_path: ""         # GOS_OBJECT_DISK_PATH, path for backup of part from clickhouse object disks, if object disks present in clickhouse, then shall not be zero and shall not be prefixed by `path`
  compression_format: tar      # COS_COMPRESSION_FORMAT, allowed values tar, lz4, bzip2, gzip, sz, xz, brortli, zstd, `none` for upload data part folders as is
  compression_level: 1         # COS_COMPRESSION_LEVEL
  max_parts_count: 1000        # COS_MAX_PARTS_COUNT, number of parts for COS multipart uploads and downloads
  concurrency: 1               # COS_CONCURRENCY, concurrency for multipart upload and download, default: (download_concurrency + 1)
  allow_multipart_download: false  # COS_ALLOW_MULTIPART_DOWNLOAD, allow faster multipart download speed, but will require additional disk space, download_concurrency * part size in worst case
  delete_concurrency: 50       # COS_DELETE_CONCURRENCY, how many objects delete in parallel during clean/delete operations
ftp:
  address: ""                  # FTP_ADDRESS in format `host:port`
  timeout: 2m                  # FTP_TIMEOUT
  username: ""                 # FTP_USERNAME
  password: ""                 # FTP_PASSWORD
  tls: false                   # FTP_TLS
  tls_skip_verify: false       # FTP_TLS_SKIP_VERIFY
  path: ""                     # FTP_PATH, `system.macros` values can be applied as {macro_name}
  object_disk_path: ""         # FTP_OBJECT_DISK_PATH, path for backup of part from clickhouse object disks, if object disks present in clickhouse, then shall not be zero and shall not be prefixed by `path`
  concurrency: 1               # FTP_CONCURRENCY, default: (download_concurrency * 3)
  compression_format: tar      # FTP_COMPRESSION_FORMAT, allowed values tar, lz4, bzip2, gzip, sz, xz, brortli, zstd, `none` for upload data part folders as is
  compression_level: 1         # FTP_COMPRESSION_LEVEL
  debug: false                 # FTP_DEBUG
sftp:
  address: ""                  # SFTP_ADDRESS
  username: ""                 # SFTP_USERNAME
  password: ""                 # SFTP_PASSWORD
  port: 22                     # SFTP_PORT
  key: ""                      # SFTP_KEY
  known_hosts: ""              # SFTP_KNOWN_HOSTS, path to OpenSSH known_hosts file; when set, the server host key is verified against it, when empty host key is not checked
  path: ""                     # SFTP_PATH, `system.macros` values can be applied as {macro_name}
  object_disk_path: ""         # SFTP_OBJECT_DISK_PATH, path for backup of part from clickhouse object disks, if object disks present in clickhouse, then shall not be zero and shall not be prefixed by `path`
  concurrency: 1               # SFTP_CONCURRENCY, default: (download_concurrency * 3)
  max_packet_size: 0           # SFTP_MAX_PACKET_SIZE, max SFTP payload in bytes per packet, 0 keeps the default 32KB; raise (e.g. 262144 = 256KB) to cut round-trips on high-bandwidth/high-latency links, only works with servers that accept packets larger than 32KB, see https://github.com/Altinity/clickhouse-backup/issues/1376
  compression_format: tar      # SFTP_COMPRESSION_FORMAT, allowed values tar, lz4, bzip2, gzip, sz, xz, brortli, zstd, `none` for upload data part folders as is
  compression_level: 1         # SFTP_COMPRESSION_LEVEL
  debug: false                 # SFTP_DEBUG
custom:
  upload_command: ""           # CUSTOM_UPLOAD_COMMAND
  download_command: ""         # CUSTOM_DOWNLOAD_COMMAND
  delete_command: ""           # CUSTOM_DELETE_COMMAND
  list_command: ""             # CUSTOM_LIST_COMMAND
  command_timeout: "4h"        # CUSTOM_COMMAND_TIMEOUT
api:
  listen: "localhost:7171"     # API_LISTEN
  metrics_listen: ""           # API_METRICS_LISTEN, when not empty and `enable_metrics: true`, `/metrics` is served only on this address by a separate server with `/metrics` and `/health` only, without basic authorization, TLS settings (`secure`, `certificate_file`, `private_key_file`, `ca_cert_file`) are the same as for `listen`, allows to keep `listen` on `127.0.0.1` and expose only `/metrics` for Prometheus
  enable_metrics: true         # API_ENABLE_METRICS
  enable_pprof: false          # API_ENABLE_PPROF
  username: ""                 # API_USERNAME, basic authorization for API endpoint, `/health`, `/metrics` and `/debug/pprof/*` don't require it
  password: ""                 # API_PASSWORD
  secure: false                # API_SECURE, use TLS for listen API socket
  ca_cert_file: ""             # API_CA_CERT_FILE
                               # openssl genrsa -out /etc/clickhouse-backup/ca-key.pem 4096
                               # openssl req -subj "/O=altinity" -x509 -new -nodes -key /etc/clickhouse-backup/ca-key.pem -sha256 -days 365 -out /etc/clickhouse-backup/ca-cert.pem
  private_key_file: ""         # API_PRIVATE_KEY_FILE, openssl genrsa -out /etc/clickhouse-backup/server-key.pem 4096
  certificate_file: ""         # API_CERTIFICATE_FILE,
                               # openssl req -subj "/CN=localhost" -addext "subjectAltName = DNS:localhost,DNS:*.cluster.local" -new -key /etc/clickhouse-backup/server-key.pem -out /etc/clickhouse-backup/server-req.csr
                               # openssl x509 -req -days 365000 -extensions SAN -extfile <(printf "\n[SAN]\nsubjectAltName=DNS:localhost,DNS:*.cluster.local") -in /etc/clickhouse-backup/server-req.csr -out /etc/clickhouse-backup/server-cert.pem -CA /etc/clickhouse-backup/ca-cert.pem -CAkey /etc/clickhouse-backup/ca-key.pem -CAcreateserial
  integration_tables_host: ""  # API_INTEGRATION_TABLES_HOST, allow using DNS name to connect in `system.backup_list` and `system.backup_actions`
  allow_parallel: false        # API_ALLOW_PARALLEL, enable parallel operations, this allows for significant memory allocation and spawns go-routines, don't enable it if you are not sure
  create_integration_tables: false # API_CREATE_INTEGRATION_TABLES, create `system.backup_list` and `system.backup_actions`
  complete_resumable_after_restart: true # API_COMPLETE_RESUMABLE_AFTER_RESTART, after API server startup, if `/var/lib/clickhouse/backup/*/{command}.state2` present and command is allowed by complete_resumable_after_restart_commands, then operation will continue in the background
  complete_resumable_after_restart_commands: [upload, download] # API_COMPLETE_RESUMABLE_AFTER_RESTART_COMMANDS, commands allowed for automatic resume after API server restart, add `create_upload_streaming` and `download_restore_streaming` to also resume interrupted `create_remote --streaming` / `restore_remote --streaming`
  watch_is_main_process: false # WATCH_IS_MAIN_PROCESS, treats 'watch' command as a main api process, if it is stopped unexpectedly, api server is also stopped. Does not stop api server if 'watch' command canceled by the user. 
  backup_actions_skip_commands: [] # API_BACKUP_ACTIONS_SKIP_COMMANDS, list of commands that must NOT be recorded into the in-memory async status exposed via `system.backup_actions` and `/backup/actions`. Useful to keep high-frequency monitoring calls (typically `list`) from growing the actions state and consuming RAM during long-running backups. Example: `[list]`
  cancel_operation_timeout: "1800s" # API_CANCEL_OPERATION_TIMEOUT, how long `/backup/kill` (and server stop/restart) waits for the underlying command goroutine to actually return after the context is canceled. If the goroutine is stuck on an IO without timeout, kill returns once this timeout elapses. See https://github.com/Altinity/clickhouse-backup/issues/1365

```

## Concurrency, CPU and Memory usage recommendation

`upload_concurrency` and `download_concurrency` define how many parallel download / upload go-routines will start independently of the remote storage type.
In 1.3.0+ it means how many parallel data parts will be uploaded, assuming `upload_by_part` and `download_by_part` are `true` (which is the default value).

`concurrency` in the `s3` section means how many concurrent `upload` streams will run during multipart upload in each upload go-routine.
A high value for `S3_CONCURRENCY` will allocate more memory for buffers inside the AWS golang SDK.

`concurrency` in the `sftp` section means how many concurrent request will be used for `upload` and `download` for each file.

For `compression_format`, a good default is `tar`, which uses less CPU. In most cases the data in clickhouse is already compressed, so you may not get a lot of space savings when compressing already-compressed data.

On high-bandwidth (10Gbit+) networks the default buffer sizes and HTTP transport settings limit throughput. See [Tuning for high-bandwidth (10Gbit) networks](Examples.md#tuning-for-high-bandwidth-10gbit-networks) for a config example.

## Streaming mode

`create_remote --streaming`, `restore_remote --streaming`, `watch --streaming` and `server --watch-streaming` process the backup table by table instead of materializing the whole local backup first.
`create_remote --streaming` runs freeze -> upload -> remove local copy for each table (freeze parallelism is `clickhouse.max_connections`, upload parallelism is `general.upload_concurrency`), `restore_remote --streaming` runs download -> attach -> remove local copy (download parallelism is `general.download_concurrency`, restore parallelism is `clickhouse.max_connections`).
Only the tables currently in flight occupy space under `/var/lib/clickhouse/backup`, roughly one table per concurrent go-routine, so a backup which is bigger than the free local disk space can still be uploaded or restored.
The local backup is not kept afterwards: `list local` doesn't show it, `create_remote --streaming` behaves as if `create` + `upload --delete-source` were executed and `restore_remote --streaming` as if `download` + `restore` + `delete local` were executed.
The regular free space check during restore is unchanged, because attached parts land on the same disks as the downloaded data.
Streaming uses dedicated resumable state files `create_upload_streaming.state2` and `download_restore_streaming.state2` (`--resume` continues an interrupted run, `restore_remote` also remembers already attached tables), which can be resumed after an API server restart by adding these names to `api.complete_resumable_after_restart_commands`.
Streaming is not available with `use_embedded_backup_restore: true` (`BACKUP` SQL produces the whole backup at once) or with `remote_storage: custom`, and `--dry-run` reports the same estimate as without `--streaming`.
See [#780](https://github.com/Altinity/clickhouse-backup/issues/780) for details.

## Custom SQL disks (`SETTINGS disk = disk(...)`)

ClickHouse allows a `MergeTree` table to declare its storage inline in the DDL instead of referencing a storage policy from the server configuration:

```sql
CREATE TABLE default.t (id UInt64) ENGINE=MergeTree() ORDER BY id
SETTINGS disk = disk(type = s3, endpoint = 'https://s3.amazonaws.com/bucket/prefix/', access_key_id = '...', secret_access_key = '...');
```

ClickHouse registers such a disk under a generated name `__tmp_internal_<hash>` (or under the value of `name = '...'` when the definition provides one) and it never appears in `preprocessed_configs/config.xml`.
Backup and restore of these tables is supported for ClickHouse 23.2+ (where `disk(...)` appeared) and tested from 24.8+ (the `__tmp_internal_` disk registry rework), including nested `cache` and `encrypted` wrappers over an object storage disk.

- Object storage credentials are taken from the table DDL, because the disk is not present in the server configuration.
- The DDL is stored verbatim in the backup metadata, so the backup contains the `secret_access_key` (or the `encrypted` disk `key`) in plain text, the same way it already happens for `S3`/`MySQL` engine tables, see [#640](https://github.com/Altinity/clickhouse-backup/issues/640). Protect your backup destination accordingly.
- `SHOW CREATE TABLE` masks every `disk(...)` argument as `'[HIDDEN]'`. `clickhouse-backup` falls back to reading `/var/lib/clickhouse/metadata/<db>/<table>.sql`, so it has to run on the ClickHouse host, otherwise set `display_secrets_in_show_and_select=1` in the server configuration and grant `displaySecretsInShowAndSelect` to the backup user.
- The generated `__tmp_internal_<hash>` name is not portable, it changes with any change of the disk declaration and may change between ClickHouse versions. On restore the disk is resolved again from the restored DDL, so the name recorded in the backup doesn't have to exist on the target server.
- `--restore-database-mapping` and `--restore-table-mapping` replay the DDL unchanged, so the mapped table reuses the same custom disk definition.
- Custom disks of type `s3_plain_rewritable` follow the same rules as `plain_rewritable` disks from the server configuration, `restore` of their data requires ClickHouse 25.11+.
- The `CREATE TABLE` executed by `restore` registers the disk on the target server, so ClickHouse runs its disk access check (write, read back, remove a probe object) against the object storage before the table exists. On a slow or loaded target this check can make `restore` fail with a client read timeout. Add `skip_access_check = true` to the `disk(...)` declaration if you hit it.

See [#943](https://github.com/Altinity/clickhouse-backup/issues/943) for details.

## remote_storage: custom

All custom commands use the go-template language. For example, you can use `{{ .cfg.* }}` `{{ .backupName }}` `{{ .diffFromRemote }}`.
A custom `list_command` returns JSON which is compatible with the `metadata.BackupMetadata` type with [JSONEachRow](https://clickhouse.com/docs/en/interfaces/formats/#jsoneachrow) format.
For examples, see [restic](https://github.com/Altinity/clickhouse-backup/tree/master/test/integration/restic/), [rsync](https://github.com/Altinity/clickhouse-backup/tree/master/test/integration/rsync/) and [kopia](https://github.com/Altinity/clickhouse-backup/tree/master/test/integration/kopia/). Feel free to add yours custom storage.

## ATTENTION!

**Never change file permissions in `/var/lib/clickhouse/backup`.**
This path contains hard links. Permissions on all hard links to the same data on disk are always identical.
That means that if you change the permissions/owner/attributes on a hard link in backup path, permissions on files with which ClickHouse works will be changed too.
That can lead to data corruption.

## API

Use the `clickhouse-backup server` command to run as a REST API server. In general, the API attempts to mirror the CLI commands.

### GET /

List all current applicable HTTP routes

### POST /

### POST /restart

Restart HTTP server, close all current connections, close listen socket, open listen socket again, all background go-routines breaks with contexts

### POST /backup/kill

Kill selected command from `GET /backup/actions` command list, kill process should be near immediate, but some go-routines (upload one data part) could continue to run.

- Optional query argument `command` may contain the command name to kill, or if it is omitted then kill the first "in progress" command.

### GET /backup/tables

Print list of tables: `curl -s localhost:7171/backup/tables | jq .`, exclude pattern matched tables from `skip_tables` configuration parameters.

- Optional query argument `table` works the same as the `--table=pattern` CLI argument.
- Optional query argument `remote_backup` (or `remote-backup`) works the same as the `--remote-backup=name` CLI argument. The response then includes per-table `size`, `total_bytes`, `parts`, and `disks` (JSON array of disk names) fields read from the remote backup metadata.
- Optional query argument `local_backup` (or `local-backup`) works the same as the `--local-backup=name` CLI argument: it lists tables from a local backup directly from disk (no live ClickHouse query required), with `size`, `total_bytes`, `parts`, and `disks` (JSON array) fields.
- Optional boolean query argument `list_parts` (alias `parts`) works the same as the `--list-parts`/`--parts` CLI argument: it attaches a `parts_list` array per table (`name`, `partition_id`, and against the live server also `total_bytes`/`size`). Works standalone against the live server or together with `remote_backup`/`local_backup`; against a remote/local backup, `partition_id` is derived from the `_`-delimited prefix of each part's name (no size available there).
- Optional boolean query argument `partitions` (alias `list_partitions`) works the same as the `--partitions`/`--list-partitions` CLI argument: it attaches a `partitions` array per table (`partition_id`, and against the live server also `partition`/`parts`/`total_bytes`/`size`), aggregated from parts. Independent of `list_parts`; against a remote/local backup, `partition_id` is derived the same way as `list_parts` (no partition value or size available there).
- Every table has `engine`, the same value as `system.tables.engine` (`View`, `MaterializedView`, `Dictionary` for views and dictionaries), read from the CREATE query in the backup metadata for `remote_backup`/`local_backup`. `Replicated*` tables of a backup also have `sharded`: `false` when the zookeeper path resolves to one value on every shard of `skip_check_non_sharded_replicated_tables_cluster` (default `{cluster}`), compared by macro values from `system.macros` of each shard. Listing a backup with `Replicated*` tables fails when this cluster isn't found in `system.clusters`. For an embedded backup created `ON CLUSTER` (`embedded,cluster=<name>` tag) `parts` and `size` cover the whole cluster and come from the `.backup` manifest the way `RESTORE ON CLUSTER` inserts them: a part of a `Replicated*` table is listed in the folders of all replicas of its zookeeper path, so it is counted once per shard when `sharded` is `true` and once for the cluster when it's `false`, parts of other engines are counted on every node. ClickHouse stores files with equal content once even across tables, so the physical folders of a node don't show its parts. When `.backup` can't be read the tables are listed without size and parts with a warning.

### GET /backup/tables/all

Print list of tables: `curl -s localhost:7171/backup/tables/all | jq .`, ignore `skip_tables` configuration parameters.

- Optional query argument `table` works the same as the `--table=pattern` CLI argument.
- Optional query argument `remote_backup` (or `remote-backup`) works the same as the `--remote-backup=name` CLI argument; response shape matches `GET /backup/tables` with the remote-backup parameter.
- Optional query argument `local_backup` (or `local-backup`) works the same as the `--local-backup=name` CLI argument; response shape matches `GET /backup/tables` with the local-backup parameter.
- Optional boolean query arguments `list_parts`/`parts` and `partitions`/`list_partitions` work the same as on `GET /backup/tables`.

### POST /backup/create

Create new backup: `curl -s localhost:7171/backup/create -X POST | jq .`

- Optional boolean query argument `dry-run` or `dry_run` works the same as the `--dry-run` CLI argument (show the number of tables and the data size which would be backed up, without creating a backup). A dry-run request executes synchronously, is allowed even when another operation is in progress regardless of `api.allow_parallel`, and returns the report as JSON in the response body instead of the asynchronous acknowledgement.
- Optional string query argument `table` works the same as the `--table=pattern` CLI argument.
- Optional string query argument `partitions` works the same as the `--partitions=value` CLI argument.
- Optional string query argument `diff-from-remote` or `diff_from_remote` works the same as the `--diff-from-remote=backup_name` CLI argument (will calculate increment for object disks).
- Optional string query argument `name` works the same as specifying a backup name with the CLI.
- Optional boolean query argument `schema` works the same as the `--schema` CLI argument (backup schema only).
- Optional boolean query argument `rbac` works the same as the `--rbac` CLI argument (backup RBAC).
- Optional boolean query argument `rbac-only` or `rbac_only` works the same as the `--rbac-only` CLI argument (backup only RBAC).
- Optional boolean query argument `configs` works the same as the `--configs` CLI argument (backup configs).
- Optional boolean query argument `configs-only` or `configs_only` works the same as the `--configs-only` CLI argument (backup only configs).
- Optional boolean query argument `skip-check-parts-columns` or `skip_check_parts_columns` works the same as the `--skip-check-parts-columns` CLI argument (allow backup inconsistent column types for data parts).
- Optional boolean query argument `resume` works the same as the `--resume` CLI argument (resume upload for object disk data).
- Optional string query argument `callback` allow pass callback URL which will call with POST with `application/json` with payload `{"status":"error|success|cancel","error":"not empty when error happens", "operation_id" : "<random_uuid>", "command":"<full command line>", "duration":"<elapsed>"}`. When omitted or empty, falls back to `general.callback_url` if configured.

Additional example: `curl -s 'localhost:7171/backup/create?table=default.billing&name=billing_test' -X POST`

Note: this operation is asynchronous, so the API will return once the operation has started. The response includes an `operation_id` field that can be used to track the operation status via `/backup/status?operationid=<operation_id>`.

### POST /backup/create_remote

Create new backup and upload to remote storage: `curl -s localhost:7171/backup/create_remote -X POST | jq .`

- Optional boolean query argument `dry-run` or `dry_run` works the same as the `--dry-run` CLI argument (show the number of tables and the data size which would be backed up, without creating and uploading a backup; the report reflects the local create estimate, the compressed upload size is unknown before compression). A dry-run request executes synchronously, is allowed even when another operation is in progress regardless of `api.allow_parallel`, and returns the report as JSON in the response body instead of the asynchronous acknowledgement.
- Optional string query argument `table` works the same as the `--table=pattern` CLI argument.
- Optional string query argument `partitions` works the same as the `--partitions=value` CLI argument.
- Optional string query argument `diff-from` or `diff_from` works the same as the `--diff-from=backup_name` CLI argument.
- Optional string query argument `diff-from-remote` or `diff_from_remote` works the same as the `--diff-from-remote=backup_name` CLI argument (will calculate increment for object disks).
- Optional string query argument `name` works the same as specifying a backup name with the CLI.
- Optional boolean query argument `schema` works the same as the `--schema` CLI argument (backup schema only).
- Optional boolean query argument `rbac` works the same as the `--rbac` CLI argument (backup RBAC).
- Optional boolean query argument `rbac-only` or `rbac_only` works the same as the `--rbac-only` CLI argument (backup only RBAC).
- Optional boolean query argument `configs` works the same as the `--configs` CLI argument (backup configs).
- Optional boolean query argument `configs-only` or `configs_only` works the same as the `--configs-only` CLI argument (backup only configs).
- Optional boolean query argument `skip-check-parts-columns` or `skip_check_parts_columns` works the same as the `--skip-check-parts-columns` CLI argument (allow backup inconsistent column types for data parts).
- Optional string query argument `skip-projections` or `skip_projections` works the same as the `--skip-projections` CLI argument.
- Optional boolean query argument `delete-source` or `delete_source` works the same as `--delete-source` CLI argument.
- Optional boolean query argument `streaming` works the same as the `--streaming` CLI argument (upload each table right after its freeze and delete its local copy, see [Streaming mode](#streaming-mode)).
- Optional boolean query argument `resume` works the same as the `--resume` CLI argument (resume upload for object disk data).
- Optional string query argument `callback` allow pass callback URL which will call with POST with `application/json` with payload `{"status":"error|success|cancel","error":"not empty when error happens", "operation_id" : "<random_uuid>", "command":"<full command line>", "duration":"<elapsed>"}`. When omitted or empty, falls back to `general.callback_url` if configured.

Note: this operation is asynchronous, so the API will return once the operation has started. The response includes an `operation_id` field that can be used to track the operation status via `/backup/status?operationid=<operation_id>`.

### POST /backup/watch

Run background watch process and create full+incremental backups sequence: `curl -s localhost:7171/backup/watch -X POST | jq .`
You can't run watch twice with the same parameters even when `allow_parallel: true`

- Optional string query argument `watch_interval` or `watch-interval` works the same as the `--watch-interval value` CLI argument.
- Optional string query argument `full_interval` or `full-interval` works the same as the `--full-interval value` CLI argument.
- Optional string query argument `watch_backup_name_template` or `watch-backup-name-template` works the same as the `--watch-backup-name-template value` CLI argument.
- Optional string query argument `schedule` works the same as the `--schedule value` CLI argument (named cron driven backup chain in `name=<name>,full=<cron>[,increment=<cron>][,full_type=create|rebase][,delete_previous_cycle=true|false]` format, can be specified multiple times, mutually exclusive with `watch_interval`/`full_interval`).
- Optional string query argument `table` works the same as the `--table value` CLI argument (backup only selected tables).
- Optional string query argument `partitions` works the same as the `--partitions value` CLI argument (backup only selected partitions).
- Optional boolean query argument `schema` works the same as the `--schema` CLI argument (backup schema only).
- Optional boolean query argument `rbac` works the same as the `--rbac` CLI argument (backup RBAC).
- Optional boolean query argument `configs` works the same as the `--configs` CLI argument (backup configs).
- Optional boolean query argument `skip-check-parts-columns` or `skip_check_parts_columns` works the same as the `--skip-check-parts-columns` CLI argument (allow backup inconsistent column types for data parts).
- Optional boolean query argument `delete-source` or `delete_source` works the same as the `--delete-source` CLI argument (delete source files during upload backup).
- Optional boolean query argument `streaming` works the same as the `--streaming` CLI argument (use `create_remote --streaming` for every backup of the sequence, see [Streaming mode](#streaming-mode)).
- Additional example: `curl -s 'localhost:7171/backup/watch?table=default.billing&watch_interval=1h&full_interval=24h' -X POST`

Note: this operation is asynchronous and can only be stopped with `kill -s SIGHUP $(pgrep -f clickhouse-backup)` or call `/restart`, `/backup/kill`. The API will return immediately once the operation has started.

### POST /backup/clean

Unfreeze the orphaned `shadow` directories recorded in `<backup_name>/freezes.tmp` of local backups which are not processed by a running `clickhouse-backup` process (left by a `create` killed between `FREEZE` and `UNFREEZE`), using all available paths from `system.disks`.

Optional query argument: `older_than` — also remove `shadow` directories without such a record which were not modified for the given duration, e.g. `24h` (orphans of versions before 2.8.1 or manual `FREEZE`).

Optional query argument: `all` — remove everything in the `shadow` folders on every disk, including the data of concurrently running commands and manual `FREEZE` (behavior of versions before 2.8.1).

Optional query argument: `dry_run` — only log which `shadow` directories would be removed.

### POST /backup/clean/remote_broken

Remove all remote backups which marked as broken. 
Note: this operation is sync, and could take a lot of time, increase http timeouts during call

### POST /backup/clean/local_broken

Remove all local backups which marked as broken.
Note: this operation is sync, and could take a lot of time, increase http timeouts during call

### POST /backup/upload

Upload backup to remote storage: `curl -s localhost:7171/backup/upload/<BACKUP_NAME> -X POST | jq .`

- Optional boolean query argument `dry-run` or `dry_run` works the same as the `--dry-run` CLI argument (show the number of tables and the data size which would be uploaded, without uploading). A dry-run request executes synchronously, is allowed even when another operation is in progress regardless of `api.allow_parallel`, and returns the report as JSON in the response body instead of the asynchronous acknowledgement.
- Optional boolean query argument `delete-source` or `delete_source` works the same as the `--delete-source` CLI argument.
- Optional string query argument `diff-from` or `diff_from` works the same as the `--diff-from` CLI argument.
- Optional string query argument `diff-from-remote` or `diff_from_remote` works the same as the `--diff-from-remote` CLI argument.
- Optional string query argument `table` works the same as the `--table value` CLI argument.
- Optional string query argument `partitions` works the same as the `--partitions value` CLI argument.
- Optional boolean query argument `schema` works the same as the `--schema` CLI argument (upload schema only).
- Optional boolean query argument `rbac-only` works the same as the `--rbac-only` CLI argument (upload rbac only).
- Optional boolean query argument `configs-only` works the same as the `--configs-only` CLI argument (upload configs
  only).
- Optional boolean query argument `resumable` works the same as the `--resumable` CLI argument (save intermediate upload state and resume upload if data already exists on remote storage).
- Optional string query argument `callback` allow pass callback URL which will call with POST with `application/json` with payload `{"status":"error|success|cancel","error":"not empty when error happens", "operation_id" : "<random_uuid>", "command":"<full command line>", "duration":"<elapsed>"}`. When omitted or empty, falls back to `general.callback_url` if configured.

Note: this operation is asynchronous, so the API will return once the operation has started. The response includes an `operation_id` field that can be used to track the operation status via `/backup/status?operationid=<operation_id>`.

### GET /backup/list/{where}

Print a list of backups: `curl -s localhost:7171/backup/list | jq .`
Print a list of only local backups: `curl -s localhost:7171/backup/list/local | jq .`
Print a list of only remote backups: `curl -s localhost:7171/backup/list/remote | jq .`

Note: The `Size` field will not be set for the local backups that have just been created or are in progress.
Note: The `Size` field will not be set for the remote backups with upload status in progress.

### POST /backup/download

Download backup from remote storage: `curl -s localhost:7171/backup/download/<BACKUP_NAME> -X POST | jq .`

- Optional boolean query argument `dry-run` or `dry_run` works the same as the `--dry-run` CLI argument (show the number of tables and the data size which would be downloaded, without downloading). A dry-run request executes synchronously, is allowed even when another operation is in progress regardless of `api.allow_parallel`, and returns the report as JSON in the response body instead of the asynchronous acknowledgement.
- Optional string query argument `table` works the same as the `--table value` CLI argument.
- Optional string query argument `partitions` works the same as the `--partitions value` CLI argument.
- Optional boolean query argument `schema` works the same as the `--schema` CLI argument (download schema only).
- Optional boolean query argument `rbac-only` works the same as the `--rbac-only` CLI argument (download rbac only).
- Optional boolean query argument `configs-only` works the same as the `--configs-only` CLI argument (download configs
  only).
- Optional boolean query argument `resumable` works the same as the `--resumable` CLI argument (save intermediate download state and resume download if it already exists on local storage).
- Optional integer query argument `disk_limit` or `disk-limit` works the same as the `--disk-limit` CLI argument (refuse download when usage of any local disk would exceed this percent after download, 1-100).
- Optional boolean query argument `allow_missing_files` or `allow-missing-files` works the same as the `--allow-missing-files` CLI argument (skip data parts missing on remote storage instead of failing, overrides `general.allow_missing_files_on_download` for this request).
- Optional string query argument `callback` allow pass callback URL which will call with POST with `application/json` with payload `{"status":"error|success|cancel","error":"not empty when error happens", "operation_id" : "<random_uuid>", "command":"<full command line>", "duration":"<elapsed>"}`. When omitted or empty, falls back to `general.callback_url` if configured.

Note: this operation is asynchronous, so the API will return once the operation has started. The response includes an `operation_id` field that can be used to track the operation status via `/backup/status?operationid=<operation_id>`.

### POST /backup/rebase

Copy required parts from the `required_backup` chain into remote backup and remove the `required_backup` dependency, so the incremental backup becomes a full one: `curl -s localhost:7171/backup/rebase/<BACKUP_NAME> -X POST | jq .`

- Optional string query argument `callback` allow pass callback URL which will call with POST with `application/json` with payload `{"status":"error|success|cancel","error":"not empty when error happens", "operation_id" : "<random_uuid>", "command":"<full command line>", "duration":"<elapsed>"}`. When omitted or empty, falls back to `general.callback_url` if configured.

Note: this operation is asynchronous, so the API will return once the operation has started. The response includes an `operation_id` field that can be used to track the operation status via `/backup/status?operationid=<operation_id>`.

### POST /backup/rebalance

Move data parts inside local backup between disks to match the current `system.parts` layout and the table storage policy, skip parts on object disks: `curl -s localhost:7171/backup/rebalance/<BACKUP_NAME> -X POST | jq .`

- Optional string query argument `table` works the same as the `--tables value` CLI argument.
- Optional boolean query argument `dry-run` works the same as the `--dry-run` CLI argument (only log which parts would move between disks, change nothing).
- Optional string query argument `callback` allow pass callback URL which will call with POST with `application/json` with payload `{"status":"error|success|cancel","error":"not empty when error happens", "operation_id" : "<random_uuid>", "command":"<full command line>", "duration":"<elapsed>"}`. When omitted or empty, falls back to `general.callback_url` if configured.

Note: this operation is asynchronous, so the API will return once the operation has started. The response includes an `operation_id` field that can be used to track the operation status via `/backup/status?operationid=<operation_id>`.

### POST /backup/restore

Create schema and restore data from backup: `curl -s localhost:7171/backup/restore/<BACKUP_NAME> -X POST | jq .`

- Optional boolean query argument `dry-run` or `dry_run` works the same as the `--dry-run` CLI argument (show the number of tables and the data size which would be restored, without restoring). A dry-run request executes synchronously, is allowed even when another operation is in progress regardless of `api.allow_parallel`, and returns the report as JSON in the response body instead of the asynchronous acknowledgement.
- Optional string query argument `table` works the same as the `--table value` CLI argument.
- Optional string query argument `partitions` works the same as the `--partitions value` CLI argument.
- Optional boolean query argument `schema` works the same as the `--schema` CLI argument (restore schema only).
- Optional boolean query argument `data` works the same as the `--data` CLI argument (restore data only).
- Optional boolean query argument `rm` works the same as the `--rm` CLI argument (drop tables before restore).
- Optional boolean query argument `ignore_dependencies` or `ignore-dependencies` works the as same the `--ignore-dependencies` CLI argument.
- Optional boolean query argument `rbac` works the same as the `--rbac` CLI argument (restore RBAC).
- Optional boolean query argument `rbac-only` works the same as the `--rbac` CLI argument (restore only RBAC).
- Optional boolean query argument `configs` works the same as the `--configs` CLI argument (restore configs).
- Optional boolean query argument `configs-only` works the same as the `--configs-only` CLI argument (restore configs).
- Optional string query argument `restore_database_mapping` or `restore-database-mapping` works the same as the `--restore-database-mapping=old_db:new_db` CLI argument.
- Optional string query argument `restore_table_mapping` or `restore-table-mapping` works the same as the `--restore-table-mapping=old_table:new_table` CLI argument.
- Optional string query argument `restore_schema_as_attach` or `restore-schema-as-attach` works the same as the `--restore-schema-as-attach` CLI argument.
- Optional boolean query argument `resume` works the same as the `--resume` CLI argument (resume download for object disk data).
- Optional boolean query argument `skip_empty_tables` or `skip-empty-tables` works the same as the `--skip-empty-tables` CLI argument (skip restoring tables that have no data).
- Optional boolean query argument `skip_kafka_keeper_hold` or `skip-kafka-keeper-hold` works the same as the `--skip-kafka-keeper-hold` CLI argument (don't hold consumption of restored Kafka tables with `kafka_keeper_path` via partition locks until data restore completes, release already placed locks).
- Optional boolean query argument `rebind_replica_path_if_exists` or `rebind-replica-path-if-exists` works the same as the `--rebind-replica-path-if-exists` CLI argument (overrides `clickhouse.rebind_replica_path_if_exists` for this request, rebind a restored ReplicatedMergeTree to `default_replica_path` when the original ZK path still has leftover state but our replica entry is absent). WARNING: never set during a concurrent HA multi-replica restore.
- Optional boolean query argument `drop_replica_if_exists` or `drop-replica-if-exists` works the same as the `--drop-replica-if-exists` CLI argument (overrides `clickhouse.drop_replica_if_exists` for this request, execute `SYSTEM DROP REPLICA ... FROM ZKPATH ...` and keep the original replication path when our own replica entry still exists in ZooKeeper but no local table uses it). WARNING: never set during a concurrent HA multi-replica restore.
- Optional string query argument `callback` allow pass callback URL which will call with POST with `application/json` with payload `{"status":"error|success|cancel","error":"not empty when error happens", "operation_id" : "<random_uuid>", "command":"<full command line>", "duration":"<elapsed>"}`. When omitted or empty, falls back to `general.callback_url` if configured.

Note: this operation is asynchronous, so the API will return once the operation has started. The response includes an `operation_id` field that can be used to track the operation status via `/backup/status?operationid=<operation_id>`.

### POST /backup/restore_remote

Download and restore data from remote backup: `curl -s localhost:7171/backup/restore_remote/<BACKUP_NAME> -X POST | jq .`

A backup with ClickHouse Cloud / native `BACKUP ... TO S3/AzureBlobStorage` layout (`.backup` without `metadata.json`, shown as `cloud` in `/backup/list/remote`) is restored the same way as `POST /backup/restore_cloud`, see the `restore_remote` CLI command description.

- Optional boolean query argument `dry-run` or `dry_run` works the same as the `--dry-run` CLI argument (show the number of tables and the data size which would be downloaded and restored, without downloading and restoring). A dry-run request executes synchronously, is allowed even when another operation is in progress regardless of `api.allow_parallel`, and returns the report as JSON in the response body instead of the asynchronous acknowledgement.
- Optional string query argument `table` works the same as the `--table value` CLI argument.
- Optional string query argument `partitions` works the same as the `--partitions value` CLI argument.
- Optional boolean query argument `schema` works the same as the `--schema` CLI argument (restore schema only).
- Optional boolean query argument `data` works the same as the `--data` CLI argument (restore data only).
- Optional boolean query argument `rm` works the same as the `--rm` CLI argument (drop tables before restore).
- Optional boolean query argument `ignore_dependencies` or `ignore-dependencies` works the as same the `--ignore-dependencies` CLI argument.
- Optional boolean query argument `rbac` works the same as the `--rbac` CLI argument (restore RBAC).
- Optional boolean query argument `rbac-only` works the same as the `--rbac-only` CLI argument (restore only RBAC).
- Optional boolean query argument `configs` works the same as the `--configs` CLI argument (restore configs).
- Optional boolean query argument `configs-only` works the same as the `--configs-only` CLI argument (restore only configs).
- Optional string query argument `restore_database_mapping` or `restore-database-mapping` works the same as the `--restore-database-mapping=old_db:new_db` CLI argument.
- Optional string query argument `restore_table_mapping` or `restore-table-mapping` works the same as the `--restore-table-mapping=old_table:new_table` CLI argument.
- Optional string query argument `skip-projections` or `skip_projections` works the same as the `--skip-projections` CLI argument.
- Optional boolean query argument `restore_schema_as_attach` or `restore-schema-as-attach` works the same as the `--restore-schema-as-attach` CLI argument.
- Optional boolean query argument `replicated_copy_to_detached` or `replicated-copy-to-detached` works the same as the `--replicated-copy-to-detached` CLI argument.
- Optional boolean query argument `resume` works the same as the `--resume` CLI argument (resume download for object disk data).
- Optional boolean query argument `hardlink_exists_files` or `hardlink-exists-files` works the same as the `--hardlink-exists-files` CLI argument (Create hardlinks for existing files instead of downloading).
- Optional integer query argument `disk_limit` or `disk-limit` works the same as the `--disk-limit` CLI argument (refuse download when usage of any local disk would exceed this percent after download, 1-100).
- Optional boolean query argument `allow_missing_files` or `allow-missing-files` works the same as the `--allow-missing-files` CLI argument (skip data parts missing on remote storage instead of failing, overrides `general.allow_missing_files_on_download` for this request).
- Optional boolean query argument `streaming` works the same as the `--streaming` CLI argument (restore each table right after its download and delete its local copy, see [Streaming mode](#streaming-mode)).
- Optional boolean query argument `skip_empty_tables` or `skip-empty-tables` works the same as the `--skip-empty-tables` CLI argument (skip restoring tables that have no data).
- Optional boolean query argument `skip_kafka_keeper_hold` or `skip-kafka-keeper-hold` works the same as the `--skip-kafka-keeper-hold` CLI argument (don't hold consumption of restored Kafka tables with `kafka_keeper_path` via partition locks until data restore completes, release already placed locks).
- Optional boolean query argument `rebind_replica_path_if_exists` or `rebind-replica-path-if-exists` works the same as the `--rebind-replica-path-if-exists` CLI argument (overrides `clickhouse.rebind_replica_path_if_exists` for this request, rebind a restored ReplicatedMergeTree to `default_replica_path` when the original ZK path still has leftover state but our replica entry is absent). WARNING: never set during a concurrent HA multi-replica restore.
- Optional boolean query argument `drop_replica_if_exists` or `drop-replica-if-exists` works the same as the `--drop-replica-if-exists` CLI argument (overrides `clickhouse.drop_replica_if_exists` for this request, execute `SYSTEM DROP REPLICA ... FROM ZKPATH ...` and keep the original replication path when our own replica entry still exists in ZooKeeper but no local table uses it). WARNING: never set during a concurrent HA multi-replica restore.
- Optional string query argument `callback` allow pass callback URL which will call with POST with `application/json` with payload `{"status":"error|success|cancel","error":"not empty when error happens", "operation_id" : "<random_uuid>", "command":"<full command line>", "duration":"<elapsed>"}`. When omitted or empty, falls back to `general.callback_url` if configured.

Note: this operation is asynchronous, so the API will return once the operation has started. The response includes an `operation_id` field that can be used to track the operation status via `/backup/status?operationid=<operation_id>`.

### POST /backup/delete

Delete specific remote backup: `curl -s localhost:7171/backup/delete/remote/<BACKUP_NAME> -X POST | jq .`

Delete specific local backup: `curl -s localhost:7171/backup/delete/local/<BACKUP_NAME> -X POST | jq .`

Deleting a backup which other backups require via `required_backup` returns an error and keeps the backup, so an incremental backups chain can't be broken by accident, see `general.rebase_during_delete` to rebase the dependent backups instead.

- Optional boolean query argument `force` works the same as the `--force` CLI argument (delete the backup even when other backups depend on it via `required_backup`, breaks the incremental backups chain and skips `general.rebase_during_delete`).
- Optional boolean query argument `dry-run` or `dry_run` works the same as the `--dry-run` CLI argument (show the number of tables, the data size and the dependent backups which would be affected, without deleting). A dry-run request executes synchronously, is allowed even when another operation is in progress regardless of `api.allow_parallel`, and returns the report as JSON in the response body.

### GET /backup/status

Display list of currently running asynchronous operations: `curl -s localhost:7171/backup/status | jq .`
Or latest command result if no backup operations executed.

- Optional string query argument `operationid` allows retrieving the status of a specific operation by its ID: `curl -s 'localhost:7171/backup/status?operationid=<operation_id>' | jq .`

When `operationid` is provided, returns only the status of the specified operation. If the operation ID doesn't exist, returns an empty array `[]`.
When `operationid` is omitted, returns the status of all operations (existing behavior).

A `--dry-run` command fills the `result` field of its status row with the dry-run report as a JSON string, so the report is available via `GET /backup/status`, `GET /backup/actions` and the `system.backup_actions` table, not only in the log. `api.create_integration_tables` creates `system.backup_actions` with the `result String` column, a manually created table needs the column added, or `SETTINGS input_format_skip_unknown_fields=1`.

### POST /backup/actions

Execute multiple backup actions: `curl -X POST -d '{"command":"create test_backup"}' -s localhost:7171/backup/actions`
You could pass multi line json each row in POST body
Will return result for each command as separate json string in each line.

A command executed with `--dry-run` fills the `result` field of its status row with the dry-run report, see `GET /backup/status`.

`tables` accepts the same arguments as the CLI command (`--remote-backup`, `--local-backup`, `--tables`, `--all`, `--parts`, `--partitions`) and runs synchronously, the `result` field of its status row holds the `--format=json` output, see `GET /backup/tables` for the fields. Warnings, e.g. table metadata which can't be read in a partially downloaded backup, don't fail `tables`: such a table is listed with `engine` `unknown` and without size and parts, the warnings are in the `error` field while `status` stays `success`. It isn't blocked by other commands in progress:
```sql
INSERT INTO system.backup_actions(command) VALUES ('tables --remote-backup=backup_name');
SELECT status, error, result FROM system.backup_actions WHERE command='tables --remote-backup=backup_name';
```

### GET /backup/actions

Display a list of all operations from start of API server: `curl -s localhost:7171/backup/actions | jq .`

- Optional string query argument `filter` to filter actions on server side.
- Optional string query argument `last` to show only the last `N` actions.

### CAS endpoints

For CAS commands (`cas-upload`, `cas-restore`, etc.), see the corresponding
`/backup/cas-*` endpoints documented in [docs/cas-operator-runbook.md](docs/cas-operator-runbook.md).

## Examples

- [Simple cron script for daily backups and remote upload](Examples.md#simple-cron-script-for-daily-backups-and-remote-upload)
- [How to convert MergeTree to ReplicatedMergeTree](Examples.md#how-to-convert-mergetree-to-replicatedmergetree)
- [How to store backups on NFS or another server](Examples.md#how-to-store-backups-on-nfs-backup-drive-or-another-server-via-sftp)
- [How to move data to another clickhouse server](Examples.md#how-to-move-data-to-another-clickhouse-server)
- [How to monitor that backups created and uploaded correctly](Examples.md#how-to-monitor-that-backups-were-created-and-uploaded-correctly)
- [How to back up / restore a sharded cluster](Examples.md#how-to-back-up--restore-a-sharded-cluster)
- [How to back up a sharded cluster with Ansible](Examples.md#how-to-back-up-a-sharded-cluster-with-ansible)
- [How to back up a database with several terabytes of data](Examples.md#how-to-back-up-a-database-with-several-terabytes-of-data)
- [How to use clickhouse-backup in Kubernetes](Examples.md#how-to-use-clickhouse-backup-in-kubernetes)
- [How to back up object disks to s3 with s3:CopyObject](Examples.md#how-to-back-up-object-disks-to-s3-with-s3copyobject)
- [How to restore object disks to s3 with s3:CopyObject](Examples.md#how-to-restore-object-disks-to-s3-with-s3copyobject)
- [How to use AWS IRSA and IAM to allow S3 backup without Explicit credentials](Examples.md#how-to-use-aws-irsa-and-iam-to-allow-s3-backup-without-explicit-credentials)
- [How to use Azure AD Workload Identity to allow AZBLOB backup without Explicit credentials](Examples.md#how-to-use-azure-ad-workload-identity-to-allow-azblob-backup-without-explicit-credentials)
- [How to use GCP Workload Identity to allow GCS backup without Explicit credentials](Examples.md#how-to-use-gcp-workload-identity-to-allow-gcs-backup-without-explicit-credentials)
- [How incremental backups work with remote storage](Examples.md#how-incremental-backups-work-with-remote-storage)
- [How to watch backups work](Examples.md#how-to-watch-backups-work)
- [How to track operation status with operation_id](Examples.md#How-to-track-operation-status-with-operation_id)
- [How to restore RBAC objects between different user_directories types](Examples.md#how-to-restore-rbac-objects-between-different-user_directories-types)

## Original Author
Altinity wants to thank [@AlexAkulov](https://github.com/AlexAkulov) for creating this tool and for his valuable contributions.

## Common CLI Usage

### CLI command - tables
```
NAME:
   clickhouse-backup tables - List of tables, exclude skip_tables

USAGE:
   clickhouse-backup tables [--tables=<db>.<table>] [--remote-backup=<backup-name>] [--local-backup=<backup-name>] [-f, --format=<text|json|yaml|csv|tsv>] [--all] [--parts] [--partitions]

OPTIONS:
   --all, -a                                        Print table even when match with skip_tables pattern
   --table string, --tables string, -t string       List tables only match with table name patterns, separated by comma, allow ? and * as wildcard
   --remote-backup string                           List tables from a remote backup, including per-table size and parts count
   --local-backup string                            List tables from a local backup (read from disk, no live ClickHouse query), including per-table size and parts count
   --format string, -f string                       Output format (text|json|yaml|csv|tsv)
   --parts system.parts, --list-parts system.parts  Also list every physical part for each table (name, partition_id, size)
      Against the live server, reads name/partition_id/bytes_on_disk from system.parts
      Against --local-backup/--remote-backup, reads part names from backup metadata (partition_id derived from the name, no size available)
   --partitions system.parts, --list-partitions system.parts  Also list the distinct partitions for each table (partition_id, partition, parts count, size), aggregated from parts
      Against the live server, reads partition_id/partition/parts/size from system.parts
      Against --local-backup/--remote-backup, derives partition_id and parts count from part names (no partition value or per-partition size available)
   --help, -h  show help

GLOBAL OPTIONS:
   --config string, -c string                                                                   Config 'FILE' name. (default: "/etc/clickhouse-backup/config.yml") [$CLICKHOUSE_BACKUP_CONFIG]
   --environment-override string, --env string [ --environment-override string, --env string ]  override any environment variable via CLI parameter
```
### CLI command - create
```
NAME:
   clickhouse-backup create - Create new backup

USAGE:
   clickhouse-backup create [-t, --tables=<db>.<table>] [--partitions=<partition_names>] [--diff-from-remote=<backup-name>] [-s, --schema] [--rbac] [--configs] [--named-collections] [--skip-check-parts-columns] [--resume] <backup_name>

DESCRIPTION:
   Create new backup

OPTIONS:
   --table string, --tables string, -t string               Create backup only matched with table name patterns, separated by comma, allow ? and * as wildcard
   --diff-from-remote string                                Create incremental embedded backup or upload incremental object disk data based on other remote backup name
   --partitions partition_id [ --partitions partition_id ]  Create backup only for selected partition names, separated by comma
      If PARTITION BY clause returns numeric not hashed values for partition_id field in system.parts table, then use --partitions=partition_id1,partition_id2 format
      If PARTITION BY clause returns hashed string values, then use --partitions=('non_numeric_field_value_for_part1'),('non_numeric_field_value_for_part2') format
      If PARTITION BY clause returns tuple with multiple fields, then use --partitions=(numeric_value1,'string_value1','date_or_datetime_value'),(...) format
      If you need different partitions for different tables, then use --partitions=db.table1:part1,part2 --partitions=db.table?:*
      Values depends on field types in your table, use single quotes for String and Date/DateTime related types
      Look at the system.parts partition and partition_id fields for details https://clickhouse.com/docs/en/operations/system-tables/parts/
   --schema, -s                                                                                                                         Backup schemas only, will skip data
   --rbac, --backup-rbac, --do-backup-rbac                                                                                              Backup RBAC related objects
   --configs, --backup-configs, --do-backup-configs                                                                                     Backup 'clickhouse-server' configuration files
   --named-collections, --backup-named-collections, --do-backup-named-collections                                                       Backup named collections
   --rbac-only                                                                                                                          Backup RBAC related objects only, will skip backup data, will backup schema only if --schema added
   --configs-only                                                                                                                       Backup 'clickhouse-server' configuration files only, will skip backup data, will backup schema only if --schema added
   --named-collections-only                                                                                                             Backup named collections only, will skip backup data, will backup schema only if --schema added
   --skip-check-parts-columns                                                                                                           Skip check system.parts_columns to allow backup inconsistent column types for data parts
   --skip-projections db_pattern.table_pattern:projections_pattern [ --skip-projections db_pattern.table_pattern:projections_pattern ]  Skip make hardlinks to *.proj/* files during backup creation, format db_pattern.table_pattern:projections_pattern, use https://pkg.go.dev/path/filepath#Match syntax
   --resume use_embedded_backup_restore: true, --resumable use_embedded_backup_restore: true                                            Will resume upload for object disk data, hard links on local disk still continue to recreate, not work when use_embedded_backup_restore: true
   --embedded-on-cluster-worker                                                                                                         Run only this node's part of an embedded BACKUP/RESTORE ON CLUSTER (skip BACKUP/RESTORE SQL, handle own shards/N/replicas/M metadata), the initiator node passes it to other nodes through system.backup_actions, requires use_embedded_backup_restore: true and use_embedded_backup_restore_cluster
   --dry-run                                                                                                                            Show tables count and data size which would be created, without creating
   --help, -h                                                                                                                           show help

GLOBAL OPTIONS:
   --config string, -c string                                                                   Config 'FILE' name. (default: "/etc/clickhouse-backup/config.yml") [$CLICKHOUSE_BACKUP_CONFIG]
   --environment-override string, --env string [ --environment-override string, --env string ]  override any environment variable via CLI parameter
```
### CLI command - create_remote
```
NAME:
   clickhouse-backup create_remote - Create and upload new backup

USAGE:
   clickhouse-backup create_remote [-t, --tables=<db>.<table>] [--partitions=<partition_names>] [--diff-from=<local_backup_name>] [--diff-from-remote=<local_backup_name>] [--schema] [--rbac] [--configs] [--named-collections] [--resumable] [--skip-check-parts-columns] <backup_name>

DESCRIPTION:
   Create and upload

OPTIONS:
   --table string, --tables string, -t string               Create and upload backup only matched with table name patterns, separated by comma, allow ? and * as wildcard
   --partitions partition_id [ --partitions partition_id ]  Create and upload backup only for selected partition names, separated by comma
      If PARTITION BY clause returns numeric not hashed values for partition_id field in system.parts table, then use --partitions=partition_id1,partition_id2 format
      If PARTITION BY clause returns hashed string values, then use --partitions=('non_numeric_field_value_for_part1'),('non_numeric_field_value_for_part2') format
      If PARTITION BY clause returns tuple with multiple fields, then use --partitions=(numeric_value1,'string_value1','date_or_datetime_value'),(...) format
      If you need different partitions for different tables, then use --partitions=db.table1:part1,part2 --partitions=db.table?:*
      Values depends on field types in your table, use single quotes for String and Date/DateTime related types
      Look at the system.parts partition and partition_id fields for details https://clickhouse.com/docs/en/operations/system-tables/parts/
   --diff-from string                                                                                                                   Local backup name which used to upload current backup as incremental
   --diff-from-remote string                                                                                                            Remote backup name which used to upload current backup as incremental
   --schema, -s                                                                                                                         Backup and upload metadata schema only, will skip data backup
   --rbac, --backup-rbac, --do-backup-rbac                                                                                              Backup and upload RBAC related objects
   --configs, --backup-configs, --do-backup-configs                                                                                     Backup and upload 'clickhouse-server' configuration files
   --named-collections, --backup-named-collections, --do-backup-named-collections                                                       Backup and upload named collections and settings
   --rbac-only                                                                                                                          Backup RBAC related objects only, will skip backup data, will backup schema only if --schema added
   --configs-only                                                                                                                       Backup 'clickhouse-server' configuration files only, will skip backup data, will backup schema only if --schema added
   --named-collections-only                                                                                                             Backup named collections only, will skip backup data, will backup schema only if --schema added
   --resume, --resumable                                                                                                                Save intermediate upload state and resume upload if backup exists on remote storage, ignore when 'remote_storage: custom' or 'use_embedded_backup_restore: true'
   --skip-check-parts-columns                                                                                                           Skip check system.parts_columns to allow backup inconsistent column types for data parts
   --skip-projections db_pattern.table_pattern:projections_pattern [ --skip-projections db_pattern.table_pattern:projections_pattern ]  Skip make and upload hardlinks to *.proj/* files during backup creation, format db_pattern.table_pattern:projections_pattern, use https://pkg.go.dev/path/filepath#Match syntax
   --delete, --delete-source, --delete-local                                                                                            explicitly delete local backup during upload
   --streaming                                                                                                                          Upload each table right after its freeze and delete its local copy, keeps only a small local footprint, https://github.com/Altinity/clickhouse-backup/issues/780
   --embedded-on-cluster-worker                                                                                                         Run only this node's part of an embedded BACKUP/RESTORE ON CLUSTER (skip BACKUP/RESTORE SQL, handle own shards/N/replicas/M metadata), the initiator node passes it to other nodes through system.backup_actions, requires use_embedded_backup_restore: true and use_embedded_backup_restore_cluster
   --dry-run                                                                                                                            Show tables count and data size which would be created and uploaded, without creating and uploading
   --help, -h                                                                                                                           show help

GLOBAL OPTIONS:
   --config string, -c string                                                                   Config 'FILE' name. (default: "/etc/clickhouse-backup/config.yml") [$CLICKHOUSE_BACKUP_CONFIG]
   --environment-override string, --env string [ --environment-override string, --env string ]  override any environment variable via CLI parameter
```
### CLI command - upload
```
NAME:
   clickhouse-backup upload - Upload backup to remote storage

USAGE:
   clickhouse-backup upload [-t, --tables=<db>.<table>] [--partitions=<partition_names>] [-s, --schema] [--diff-from=<local_backup_name>] [--diff-from-remote=<remote_backup_name>] [--resumable] <backup_name>

OPTIONS:
   --diff-from string                                       Local backup name which used to upload current backup as incremental
   --diff-from-remote string                                Remote backup name which used to upload current backup as incremental
   --table string, --tables string, -t string               Upload data only for matched table name patterns, separated by comma, allow ? and * as wildcard
   --partitions partition_id [ --partitions partition_id ]  Upload backup only for selected partition names, separated by comma
      If PARTITION BY clause returns numeric not hashed values for partition_id field in system.parts table, then use --partitions=partition_id1,partition_id2 format
      If PARTITION BY clause returns hashed string values, then use --partitions=('non_numeric_field_value_for_part1'),('non_numeric_field_value_for_part2') format
      If PARTITION BY clause returns tuple with multiple fields, then use --partitions=(numeric_value1,'string_value1','date_or_datetime_value'),(...) format
      If you need different partitions for different tables, then use --partitions=db.table1:part1,part2 --partitions=db.table?:*
      Values depends on field types in your table, use single quotes for String and Date/DateTime related types
      Look at the system.parts partition and partition_id fields for details https://clickhouse.com/docs/en/operations/system-tables/parts/
   --schema, -s                                                                                                                         Upload schemas only
   --rbac-only, --rbac                                                                                                                  Upload RBAC related objects only, will skip upload data, will backup schema only if --schema added
   --configs-only, --configs                                                                                                            Upload 'clickhouse-server' configuration files only, will skip upload data, will backup schema only if --schema added
   --named-collections-only, --named-collections                                                                                        Upload named collections and settings only, will skip upload data, will backup schema only if --schema added
   --skip-projections db_pattern.table_pattern:projections_pattern [ --skip-projections db_pattern.table_pattern:projections_pattern ]  Skip make and upload hardlinks to *.proj/* files during backup creation, format db_pattern.table_pattern:projections_pattern, use https://pkg.go.dev/path/filepath#Match syntax
   --resume, --resumable                                                                                                                Save intermediate upload state and resume upload if backup exists on remote storage, ignored with 'remote_storage: custom' or 'use_embedded_backup_restore: true'
   --delete, --delete-source, --delete-local                                                                                            explicitly delete local backup during upload
   --embedded-on-cluster-worker                                                                                                         Run only this node's part of an embedded BACKUP/RESTORE ON CLUSTER (skip BACKUP/RESTORE SQL, handle own shards/N/replicas/M metadata), the initiator node passes it to other nodes through system.backup_actions, requires use_embedded_backup_restore: true and use_embedded_backup_restore_cluster
   --dry-run                                                                                                                            Show tables count and data size which would be uploaded, without uploading
   --help, -h                                                                                                                           show help

GLOBAL OPTIONS:
   --config string, -c string                                                                   Config 'FILE' name. (default: "/etc/clickhouse-backup/config.yml") [$CLICKHOUSE_BACKUP_CONFIG]
   --environment-override string, --env string [ --environment-override string, --env string ]  override any environment variable via CLI parameter
```
### CLI command - list
```
NAME:
   clickhouse-backup list - List of backups

USAGE:
   clickhouse-backup list [all|local|remote] [latest|previous]

OPTIONS:
   --format string, -f string  Output format (text|json|yaml|csv|tsv)
   --help, -h                  show help

GLOBAL OPTIONS:
   --config string, -c string                                                                   Config 'FILE' name. (default: "/etc/clickhouse-backup/config.yml") [$CLICKHOUSE_BACKUP_CONFIG]
   --environment-override string, --env string [ --environment-override string, --env string ]  override any environment variable via CLI parameter
```
### CLI command - download
```
NAME:
   clickhouse-backup download - Download backup from remote storage

USAGE:
   clickhouse-backup download [-t, --tables=<db>.<table>] [--partitions=<partition_names>] [-s, --schema] [--resumable] <backup_name>

OPTIONS:
   --table string, --tables string, -t string               Download objects which matched with table name patterns, separated by comma, allow ? and * as wildcard
   --partitions partition_id [ --partitions partition_id ]  Download backup data only for selected partition names, separated by comma
      If PARTITION BY clause returns numeric not hashed values for partition_id field in system.parts table, then use --partitions=partition_id1,partition_id2 format
      If PARTITION BY clause returns hashed string values, then use --partitions=('non_numeric_field_value_for_part1'),('non_numeric_field_value_for_part2') format
      If PARTITION BY clause returns tuple with multiple fields, then use --partitions=(numeric_value1,'string_value1','date_or_datetime_value'),(...) format
      If you need different partitions for different tables, then use --partitions=db.table1:part1,part2 --partitions=db.table?:*
      Values depends on field types in your table, use single quotes for String and Date/DateTime related types
      Look at the system.parts partition and partition_id fields for details https://clickhouse.com/docs/en/operations/system-tables/parts/
   --schema, --schema-only, -s                    Download schema only
   --rbac-only, --rbac                            Download RBAC related objects only, will skip download data, will download schema only if --schema added
   --configs-only, --configs                      Download 'clickhouse-server' configuration files only, will skip download data, will download schema only if --schema added
   --named-collections-only, --named-collections  Download named collections and settings only, will skip download data, will download schema only if --schema added
   --resume, --resumable                          Save intermediate download state and resume download if backup exists on local storage, ignored with 'remote_storage: custom' or 'use_embedded_backup_restore: true'
   --hardlink-exists-files                        Create hardlinks for existing files instead of downloading
   --disk-limit int                               Refuse download when usage of any local disk would exceed this percent (1-100) after download, overrides general->download_disk_limit, 0 means use config value, https://github.com/Altinity/clickhouse-backup/issues/1458 (default: 0)
   --allow-missing-files                          Skip data part files which are missing on remote storage (404/NoSuchKey) with an error log and drop them from local table metadata instead of failing, salvage mode for partially corrupted backups, overrides general->allow_missing_files_on_download, https://github.com/Altinity/clickhouse-backup/issues/1456
   --embedded-on-cluster-worker                   Run only this node's part of an embedded BACKUP/RESTORE ON CLUSTER (skip BACKUP/RESTORE SQL, handle own shards/N/replicas/M metadata), the initiator node passes it to other nodes through system.backup_actions, requires use_embedded_backup_restore: true and use_embedded_backup_restore_cluster
   --dry-run                                      Show tables count and data size which would be downloaded, without downloading
   --help, -h                                     show help

GLOBAL OPTIONS:
   --config string, -c string                                                                   Config 'FILE' name. (default: "/etc/clickhouse-backup/config.yml") [$CLICKHOUSE_BACKUP_CONFIG]
   --environment-override string, --env string [ --environment-override string, --env string ]  override any environment variable via CLI parameter
```
### CLI command - rebase
```
NAME:
   clickhouse-backup rebase - Copy required parts from `required_backup` chain into remote backup and remove `required_backup` dependency, so backup becomes full

USAGE:
   clickhouse-backup rebase <backup_name>

OPTIONS:
   --help, -h  show help

GLOBAL OPTIONS:
   --config string, -c string                                                                   Config 'FILE' name. (default: "/etc/clickhouse-backup/config.yml") [$CLICKHOUSE_BACKUP_CONFIG]
   --environment-override string, --env string [ --environment-override string, --env string ]  override any environment variable via CLI parameter
```
### CLI command - rebalance
```
NAME:
   clickhouse-backup rebalance - Move data parts inside local backup between disks to match current system.parts layout and storage policy, skip parts on object disks

USAGE:
   clickhouse-backup rebalance [-t, --tables=<db>.<table>] [--dry-run] <backup_name>

OPTIONS:
   --table string, --tables string, -t string  Rebalance only database and objects which matched with table name patterns, separated by comma, allow ? and * as wildcard
   --dry-run                                   Only log which parts would move between disks, change nothing
   --help, -h                                  show help

GLOBAL OPTIONS:
   --config string, -c string                                                                   Config 'FILE' name. (default: "/etc/clickhouse-backup/config.yml") [$CLICKHOUSE_BACKUP_CONFIG]
   --environment-override string, --env string [ --environment-override string, --env string ]  override any environment variable via CLI parameter
```
### CLI command - restore
```
NAME:
   clickhouse-backup restore - Create schema and restore data from backup

USAGE:
   clickhouse-backup restore  [-t, --tables=<db>.<table>] [-m, --restore-database-mapping=<originDB>:<targetDB>[,<...>]] [--tm, --restore-table-mapping=<originTable>:<targetTable>[,<...>]] [--partitions=<partitions_names>] [-s, --schema] [-d, --data] [--rm, --drop] [-i, --ignore-dependencies] [--rbac] [--configs] [--named-collections] [--resume] [--skip-empty-tables] [--skip-kafka-keeper-hold] <backup_name>

OPTIONS:
   --table string, --tables string, -t string                                                     Restore only database and objects which matched with table name patterns, separated by comma, allow ? and * as wildcard
   --restore-database-mapping string, -m string [ --restore-database-mapping string, -m string ]  Define the rule to restore data. For the database not defined in this struct, the program will not deal with it.
   --restore-table-mapping string, --tm string [ --restore-table-mapping string, --tm string ]    Define the rule to restore data. For the table not defined in this struct, the program will not deal with it.
   --partitions partition_id [ --partitions partition_id ]                                        Restore backup only for selected partition names, separated by comma
      If PARTITION BY clause returns numeric not hashed values for partition_id field in system.parts table, then use --partitions=partition_id1,partition_id2 format
      If PARTITION BY clause returns hashed string values, then use --partitions=('non_numeric_field_value_for_part1'),('non_numeric_field_value_for_part2') format
      If PARTITION BY clause returns tuple with multiple fields, then use --partitions=(numeric_value1,'string_value1','date_or_datetime_value'),(...) format
      If you need different partitions for different tables, then use --partitions=db.table1:part1,part2 --partitions=db.table?:*
      Values depends on field types in your table, use single quotes for String and Date/DateTime related types
      Look at the system.parts partition and partition_id fields for details https://clickhouse.com/docs/en/operations/system-tables/parts/
   --schema, -s                                                                                                                         Restore schema only
   --data, -d                                                                                                                           Restore data only
   --rm, --drop                                                                                                                         Drop exists schema objects before restore
   --skip-kafka-keeper-hold                                                                                                             Don't hold consumption of restored Kafka tables with kafka_keeper_path via partition locks until data restore completes, release already placed locks
   -i, --ignore-dependencies                                                                                                            Ignore dependencies when drop exists schema objects
   --rbac, --restore-rbac, --do-restore-rbac                                                                                            Restore RBAC related objects, enabled always when general->rbac_restore_always: true
   --configs, --restore-configs, --do-restore-configs                                                                                   Restore 'clickhouse-server' CONFIG related files, enabled always when general->config_restore_always: true
   --named-collections, --restore-named-collections, --do-restore-named-collections                                                     Restore named collections and settings, enabled always when general->named_collections_restore_always: true
   --rbac-only                                                                                                                          Restore RBAC related objects only, will skip restore data, will restore schema only if --schema added
   --configs-only                                                                                                                       Restore 'clickhouse-server' configuration files only, will skip restore data, will restore schema only if --schema added
   --named-collections-only                                                                                                             Restore named collections only, will skip restore data, will restore schema only if --schema added
   --skip-projections db_pattern.table_pattern:projections_pattern [ --skip-projections db_pattern.table_pattern:projections_pattern ]  Skip make hardlinks to *.proj/* files during backup restoring, format db_pattern.table_pattern:projections_pattern, use https://pkg.go.dev/path/filepath#Match syntax
   --resume, --resumable                                                                                                                Will resume download for object disk data
   --restore-schema-as-attach                                                                                                           Use DETACH/ATTACH instead of DROP/CREATE for schema restoration
   --replicated-copy-to-detached                                                                                                        Copy data to detached folder for Replicated*MergeTree tables but skip ATTACH PART step
   --skip-empty-tables                                                                                                                  Skip restoring tables that have no data (empty tables with only schema)
   --rebind-replica-path-if-exists                                                                                                      Override clickhouse.rebind_replica_path_if_exists, rebind a restored ReplicatedMergeTree to default_replica_path when the original ZK path still has leftover state but our replica entry is absent
   --drop-replica-if-exists                                                                                                             Override clickhouse.drop_replica_if_exists, execute SYSTEM DROP REPLICA ... FROM ZKPATH ... and keep the original replication path when our own replica entry still exists in ZooKeeper but no local table uses it
   --embedded-on-cluster-worker                                                                                                         Run only this node's part of an embedded BACKUP/RESTORE ON CLUSTER (skip BACKUP/RESTORE SQL, handle own shards/N/replicas/M metadata), the initiator node passes it to other nodes through system.backup_actions, requires use_embedded_backup_restore: true and use_embedded_backup_restore_cluster
   --dry-run                                                                                                                            Show tables count and data size which would be restored, without restoring
   --help, -h                                                                                                                           show help

GLOBAL OPTIONS:
   --config string, -c string                                                                   Config 'FILE' name. (default: "/etc/clickhouse-backup/config.yml") [$CLICKHOUSE_BACKUP_CONFIG]
   --environment-override string, --env string [ --environment-override string, --env string ]  override any environment variable via CLI parameter
```
### CLI command - restore_remote
```
NAME:
   clickhouse-backup restore_remote - Download and restore

USAGE:
   clickhouse-backup restore_remote [--schema] [--data] [-t, --tables=<db>.<table>] [-m, --restore-database-mapping=<originDB>:<targetDB>[,<...>]] [--tm, --restore-table-mapping=<originTable>:<targetTable>[,<...>]] [--partitions=<partitions_names>] [--rm, --drop] [-i, --ignore-dependencies] [--rbac] [--configs] [--named-collections] [--resumable] [--skip-empty-tables] [--skip-kafka-keeper-hold] <backup_name>

DESCRIPTION:
   A remote backup with ClickHouse Cloud / native BACKUP layout (.backup without metadata.json, `cloud` in `list remote`) is restored via restore_cloud, only with remote_storage s3 or azblob and without mapping, --schema, --data, --rbac, --configs, --named-collections, --resume and --streaming options
      https://github.com/Altinity/clickhouse-backup/issues/1574

OPTIONS:
   --table string, --tables string, -t string                                                     Download and restore objects which matched with table name patterns, separated by comma, allow ? and * as wildcard
   --restore-database-mapping string, -m string [ --restore-database-mapping string, -m string ]  Define the rule to restore data. For the database not defined in this struct, the program will not deal with it.
   --restore-table-mapping string, --tm string [ --restore-table-mapping string, --tm string ]    Define the rule to restore data. For the database not defined in this struct, the program will not deal with it.
   --partitions partition_id [ --partitions partition_id ]                                        Download and restore backup only for selected partition names, separated by comma
      If PARTITION BY clause returns numeric not hashed values for partition_id field in system.parts table, then use --partitions=partition_id1,partition_id2 format
      If PARTITION BY clause returns hashed string values, then use --partitions=('non_numeric_field_value_for_part1'),('non_numeric_field_value_for_part2') format
      If PARTITION BY clause returns tuple with multiple fields, then use --partitions=(numeric_value1,'string_value1','date_or_datetime_value'),(...) format
      If you need different partitions for different tables, then use --partitions=db.table1:part1,part2 --partitions=db.table?:*
      Values depends on field types in your table, use single quotes for String and Date/DateTime related types
      Look at the system.parts partition and partition_id fields for details https://clickhouse.com/docs/en/operations/system-tables/parts/
   --schema, -s                                                                                                                         Download and Restore schema only
   --data, -d                                                                                                                           Download and Restore data only
   --rm, --drop                                                                                                                         Drop schema objects before restore
   --skip-kafka-keeper-hold                                                                                                             Don't hold consumption of restored Kafka tables with kafka_keeper_path via partition locks until data restore completes, release already placed locks
   -i, --ignore-dependencies                                                                                                            Ignore dependencies when drop exists schema objects
   --rbac, --restore-rbac, --do-restore-rbac                                                                                            Download and Restore RBAC related objects, enabled always when general->rbac_restore_always: true
   --configs, --restore-configs, --do-restore-configs                                                                                   Download and Restore 'clickhouse-server' CONFIG related files, enabled always when general->config_restore_always: true
   --named-collections, --restore-named-collections, --do-restore-named-collections                                                     Download and Restore named collections and settings, enabled always when general->named_collections_restore_always: true
   --rbac-only                                                                                                                          Restore RBAC related objects only, will skip backup data, will backup schema only if --schema added
   --configs-only                                                                                                                       Restore 'clickhouse-server' configuration files only, will skip backup data, will backup schema only if --schema added
   --named-collections-only                                                                                                             Restore named collections only, will skip restore data, will restore schema only if --schema added
   --skip-projections db_pattern.table_pattern:projections_pattern [ --skip-projections db_pattern.table_pattern:projections_pattern ]  Skip make hardlinks to *.proj/* files during backup restoring, format db_pattern.table_pattern:projections_pattern, use https://pkg.go.dev/path/filepath#Match syntax
   --resume, --resumable                                                                                                                Save intermediate download state and resume download if backup exists on remote storage, ignored with 'remote_storage: custom' or 'use_embedded_backup_restore: true'
   --restore-schema-as-attach                                                                                                           Use DETACH/ATTACH instead of DROP/CREATE for schema restoration
   --hardlink-exists-files                                                                                                              Create hardlinks for existing files instead of downloading
   --disk-limit int                                                                                                                     Refuse download when usage of any local disk would exceed this percent (1-100) after download, overrides general->download_disk_limit, 0 means use config value, https://github.com/Altinity/clickhouse-backup/issues/1458 (default: 0)
   --allow-missing-files                                                                                                                Skip data part files which are missing on remote storage (404/NoSuchKey) with an error log and drop them from local table metadata instead of failing, salvage mode for partially corrupted backups, overrides general->allow_missing_files_on_download, https://github.com/Altinity/clickhouse-backup/issues/1456
   --skip-empty-tables                                                                                                                  Skip restoring tables that have no data (empty tables with only schema)
   --streaming                                                                                                                          Restore each table right after its download and delete its local copy, keeps only a small local footprint, https://github.com/Altinity/clickhouse-backup/issues/780
   --rebind-replica-path-if-exists                                                                                                      Override clickhouse.rebind_replica_path_if_exists, rebind a restored ReplicatedMergeTree to default_replica_path when the original ZK path still has leftover state but our replica entry is absent
   --drop-replica-if-exists                                                                                                             Override clickhouse.drop_replica_if_exists, execute SYSTEM DROP REPLICA ... FROM ZKPATH ... and keep the original replication path when our own replica entry still exists in ZooKeeper but no local table uses it
   --embedded-on-cluster-worker                                                                                                         Run only this node's part of an embedded BACKUP/RESTORE ON CLUSTER (skip BACKUP/RESTORE SQL, handle own shards/N/replicas/M metadata), the initiator node passes it to other nodes through system.backup_actions, requires use_embedded_backup_restore: true and use_embedded_backup_restore_cluster
   --dry-run                                                                                                                            Show tables count and data size which would be downloaded and restored, without downloading and restoring
   --help, -h                                                                                                                           show help

GLOBAL OPTIONS:
   --config string, -c string                                                                   Config 'FILE' name. (default: "/etc/clickhouse-backup/config.yml") [$CLICKHOUSE_BACKUP_CONFIG]
   --environment-override string, --env string [ --environment-override string, --env string ]  override any environment variable via CLI parameter
```
### CLI command - restore_cloud
```
NAME:
   clickhouse-backup restore_cloud - Restore ClickHouse Cloud native S3 backup (Shared engines) as Atomic databases and Replicated*MergeTree tables on the current server

USAGE:
   clickhouse-backup restore_cloud [--bucket=<bucket>] [--region=<region>] [--endpoint=<url>] [--container=<container>] [--base-prefix=<prefix>] [--s3-restore-url=<url>] [--azblob-restore-url=<url>] [-t, --tables=<db>.<table>] [--partitions=<partition_names>] [--restore-on-cluster=<cluster>] [--replicated-zk-path=<path>] [--replicated-replica=<replica>] [--skip-empty-tables] [--continue-on-error] [--drop] [--parallel=<n>] [--dry-run] <backup_prefix>

DESCRIPTION:
   Read the .backup manifest from S3 or AzureBlobStorage, rewrite ClickHouse Cloud DDL (database ENGINE=Shared to Atomic, Shared*MergeTree to Replicated*MergeTree) and run RESTORE TABLE ... FROM S3(...) / AzureBlobStorage(...) with allow_different_database_def/allow_different_table_def
      Credentials and defaults are taken from the s3 config section (also works for GCS via s3->endpoint=https://storage.googleapis.com with HMAC keys), or from the azblob config section when --container / --azblob-restore-url is passed or general->remote_storage is azblob
      When s3->assume_role_arn is set, the manifest is read and RESTORE ... FROM S3(..., extra_credentials(role_arn='...')) is executed with the assumed AWS IAM role, the static keys only sign the STS AssumeRole call (requires ClickHouse 25.8+);
      without any static keys the STS AssumeRole call is signed by the ambient AWS identity instead: shared credentials file / IRSA / EC2-ECS instance profile for the manifest reads, and the ClickHouse server's own environment for the RESTORE statement
      For an incremental backup the base backups chain is resolved from <base_backup> of each .backup inside the same bucket/container, RESTORE gets SETTINGS base_backup with the configured credentials
      https://github.com/Altinity/clickhouse-backup/issues/1508

OPTIONS:
   --bucket string                                          S3 bucket with the ClickHouse Cloud backup, overrides s3->bucket from config
   --region string                                          AWS region of the bucket, overrides s3->region from config
   --endpoint string                                        Custom S3 endpoint (MinIO, etc.), overrides s3->endpoint from config
   --base-prefix string                                     Key prefix of the base backup for incremental backups, by default the chain of base backups is resolved from <base_backup> of the .backup manifest, use it when the backups were copied from another bucket/prefix
   --s3-restore-url string                                  URL passed to RESTORE ... FROM S3('...'), default https://s3.<region>.amazonaws.com/<bucket>/<prefix>
   --container string                                       AzureBlobStorage container with the ClickHouse Cloud backup, overrides azblob->container from config and switches the source to AzureBlobStorage
   --azblob-restore-url string                              Blob endpoint passed to RESTORE ... FROM AzureBlobStorage(...), e.g. http://azurite:10000/devstoreaccount1, when it differs from azblob config section, switches the source to AzureBlobStorage
   --table string, --tables string, -t string               Restore only objects matched with table name patterns, separated by comma, allow ? and * as wildcard
   --partitions partition_id [ --partitions partition_id ]  Restore backup only for selected partition names, separated by comma
      If PARTITION BY clause returns numeric not hashed values for partition_id field in system.parts table, then use --partitions=partition_id1,partition_id2 format
      If PARTITION BY clause returns hashed string values, then use --partitions=('non_numeric_field_value_for_part1'),('non_numeric_field_value_for_part2') format
      If PARTITION BY clause returns tuple with multiple fields, then use --partitions=(numeric_value1,'string_value1','date_or_datetime_value'),(...) format
      If you need different partitions for different tables, then use --partitions=db.table1:part1,part2 --partitions=db.table?:*
      Values depends on field types in your table, use single quotes for String and Date/DateTime related types
      Look at the system.parts partition and partition_id fields for details https://clickhouse.com/docs/en/operations/system-tables/parts/
   --restore-on-cluster string  Execute CREATE and RESTORE with ON CLUSTER '<cluster>', macros like {cluster} are resolved via system.macros; requires the same shard count in the backup and in the cluster, replica counts may differ (ReplicatedMergeTree replicates the restored data)
   --replicated-zk-path string  First Replicated*MergeTree engine argument when Cloud DDL has none, default '/clickhouse/tables/{uuid}/{shard}'
   --replicated-replica string  Second Replicated*MergeTree engine argument when Cloud DDL has none, default '{replica}'
   --skip-empty-tables          Skip objects with no data/<db>/<table>/ files in the backup, also skips views and dictionaries
   --continue-on-error          Continue with the next object after an error, exit code is still non-zero
   --drop                       Execute DROP TABLE / DICTIONARY IF EXISTS ... SYNC before CREATE, to re-run a failed or interrupted restore into non-empty tables
   --parallel int               How many tables of one database restore concurrently (dictionaries and tables first, then views), default is the number of CPU cores (default: 0)
   --dry-run                    Only log DDL and RESTORE statements which would be executed, without executing
   --help, -h                   show help

GLOBAL OPTIONS:
   --config string, -c string                                                                   Config 'FILE' name. (default: "/etc/clickhouse-backup/config.yml") [$CLICKHOUSE_BACKUP_CONFIG]
   --environment-override string, --env string [ --environment-override string, --env string ]  override any environment variable via CLI parameter
```
### CLI command - delete
```
NAME:
   clickhouse-backup delete - Delete specific backup

USAGE:
   clickhouse-backup delete [--force] <local|remote> <backup_name>

OPTIONS:
   --force, -f                                Delete the backup even when other backups depend on it via required_backup, breaks the incremental backups chain, also skips general.rebase_during_delete
   --embedded-on-cluster-worker delete local  Delete only the local copy of this node, don't propagate delete local to the other nodes of `use_embedded_backup_restore_cluster`, used by the initiator node
   --dry-run                                  Show tables count and data size which would be deleted, without deleting
   --help, -h                                 show help

GLOBAL OPTIONS:
   --config string, -c string                                                                   Config 'FILE' name. (default: "/etc/clickhouse-backup/config.yml") [$CLICKHOUSE_BACKUP_CONFIG]
   --environment-override string, --env string [ --environment-override string, --env string ]  override any environment variable via CLI parameter
```
### CLI command - default-config
```
NAME:
   clickhouse-backup default-config - Print default config

USAGE:
   clickhouse-backup default-config [options]

OPTIONS:
   --help, -h  show help

GLOBAL OPTIONS:
   --config string, -c string                                                                   Config 'FILE' name. (default: "/etc/clickhouse-backup/config.yml") [$CLICKHOUSE_BACKUP_CONFIG]
   --environment-override string, --env string [ --environment-override string, --env string ]  override any environment variable via CLI parameter
```
### CLI command - print-config
```
NAME:
   clickhouse-backup print-config - Print current config merged with environment variables

USAGE:
   clickhouse-backup print-config [options]

OPTIONS:
   --help, -h  show help

GLOBAL OPTIONS:
   --config string, -c string                                                                   Config 'FILE' name. (default: "/etc/clickhouse-backup/config.yml") [$CLICKHOUSE_BACKUP_CONFIG]
   --environment-override string, --env string [ --environment-override string, --env string ]  override any environment variable via CLI parameter
```
### CLI command - clean
```
NAME:
   clickhouse-backup clean - Remove orphaned 'shadow' data left by killed `create` commands from all 'path' folders available from 'system.disks'

USAGE:
   clickhouse-backup clean [--older-than=<duration>] [--all] [--dry-run]

DESCRIPTION:
   Unfreeze the shadow directories recorded in `<backup_name>/freezes.tmp` of local backups which are not processed by a running clickhouse-backup process
   Use --older-than to also remove shadow directories without such record which were not modified for the given duration, use --all to remove everything in 'shadow'

OPTIONS:
   --older-than duration  Also remove 'shadow' directories without freezes.tmp record (created by versions before 2.8.1 or by manual FREEZE) not modified for this duration, e.g. 24h (default: 0s)
   --all                  Remove everything in 'shadow' folder on every disk, including data frozen by other running commands and manual FREEZE, except the FREEZE counter increment.txt
   --dry-run              Only log which 'shadow' directories would be removed
   --help, -h             show help

GLOBAL OPTIONS:
   --config string, -c string                                                                   Config 'FILE' name. (default: "/etc/clickhouse-backup/config.yml") [$CLICKHOUSE_BACKUP_CONFIG]
   --environment-override string, --env string [ --environment-override string, --env string ]  override any environment variable via CLI parameter
```
### CLI command - clean_remote_broken
```
NAME:
   clickhouse-backup clean_remote_broken - Remove all broken remote backups

USAGE:
   clickhouse-backup clean_remote_broken [--include=glob ...]

OPTIONS:
   --include string [ --include string ]  Glob (path.Match syntax) to scope cleanup only to broken backup names matching these patterns; can be passed multiple times; if omitted, all broken backups are deleted
   --help, -h                             show help

GLOBAL OPTIONS:
   --config string, -c string                                                                   Config 'FILE' name. (default: "/etc/clickhouse-backup/config.yml") [$CLICKHOUSE_BACKUP_CONFIG]
   --environment-override string, --env string [ --environment-override string, --env string ]  override any environment variable via CLI parameter
```
### CLI command - clean_local_broken
```
NAME:
   clickhouse-backup clean_local_broken - Remove all broken local backups

USAGE:
   clickhouse-backup clean_local_broken [options]

OPTIONS:
   --help, -h  show help

GLOBAL OPTIONS:
   --config string, -c string                                                                   Config 'FILE' name. (default: "/etc/clickhouse-backup/config.yml") [$CLICKHOUSE_BACKUP_CONFIG]
   --environment-override string, --env string [ --environment-override string, --env string ]  override any environment variable via CLI parameter
```
### CLI command - clean_broken_retention
```
NAME:
   clickhouse-backup clean_broken_retention - Remove orphan entries under remote `path` and `object_disks_path` that are not in the live backup list

USAGE:
   clickhouse-backup clean_broken_retention [--commit] [--include=glob ...] [--exclude=glob ...]

DESCRIPTION:
   Walks top-level of remote `path` and `object_disks_path`, batch-deletes (with retry) every entry that is not a live backup and is not excluded by --exclude globs and is matched by --include globs (if provided). Object disk orphans are deleted in parallel with progress tracking. Pass --commit to actually delete; without it the command only logs what would be deleted.

OPTIONS:
   --include string [ --include string ]  Glob (path.Match syntax) to scope cleanup only to backup names matching these patterns; can be passed multiple times; if omitted, all orphans are candidates
   --exclude string [ --exclude string ]  Glob (path.Match syntax) of backup names to preserve even if they appear as orphans; can be passed multiple times
   --commit                               Actually delete orphans; without this flag the command only logs what would be deleted
   --help, -h                             show help

GLOBAL OPTIONS:
   --config string, -c string                                                                   Config 'FILE' name. (default: "/etc/clickhouse-backup/config.yml") [$CLICKHOUSE_BACKUP_CONFIG]
   --environment-override string, --env string [ --environment-override string, --env string ]  override any environment variable via CLI parameter
```
### CLI command - watch
```
NAME:
   clickhouse-backup watch - Run infinite loop which create full + incremental backup sequence to allow efficient backup sequences

USAGE:
   clickhouse-backup watch [--watch-interval=1h] [--full-interval=24h] [--watch-backup-name-template=shard{shard}-{type}-{time:20060102150405}] [--schedule=name=<name>,full=<cron>,increment=<cron>] [-t, --tables=<db>.<table>] [--partitions=<partitions_names>] [--schema] [--rbac] [--configs] [--skip-check-parts-columns]

DESCRIPTION:
   Execute create_remote + delete local, create full backup every `--full-interval`, create and upload incremental backup every `--watch-interval` use previous backup as base with `--diff-from-remote` option, use `backups_to_keep_remote` config option for properly deletion remote backups, will delete old backups which not have references from other backups. Use `--schedule` instead of intervals to run backups on cron expressions

OPTIONS:
   --watch-interval string                                  Interval for run 'create_remote' + 'delete local' for incremental backup, look format https://pkg.go.dev/time#ParseDuration
   --full-interval string                                   Interval for run 'create_remote'+'delete local' when stop create incremental backup sequence and create full backup, look format https://pkg.go.dev/time#ParseDuration
   --watch-backup-name-template string                      Template for new backup name, could contain names from system.macros, {type} - full or incremental and {time:LAYOUT}, look to https://go.dev/src/time/format.go for layout examples
   --schedule string [ --schedule string ]                  Named cron driven backup chain in name=<name>,full=<cron>[,increment=<cron>][,full_type=create|rebase][,delete_previous_cycle=true|false] format, can be specified multiple times, mutually exclusive with --watch-interval and --full-interval
                                                            cron expression contains standard 5 fields, optional leading seconds field and @every/@daily descriptors, see https://pkg.go.dev/github.com/robfig/cron/v3#hdr-CRON_Expression_Format
                                                            name added as prefix to --watch-backup-name-template to isolate backup chains
                                                            full_type=rebase creates scheduled full backup as increment + rebase command, server-side copy of previous chain instead of full re-upload
                                                            delete_previous_cycle=true deletes all older backups of the chain after successful full backup
   --table string, --tables string, -t string               Create and upload only objects which matched with table name patterns, separated by comma, allow ? and * as wildcard
   --partitions partition_id [ --partitions partition_id ]  Partitions names, separated by comma
      If PARTITION BY clause returns numeric not hashed values for partition_id field in system.parts table, then use --partitions=partition_id1,partition_id2 format
      If PARTITION BY clause returns hashed string values, then use --partitions=('non_numeric_field_value_for_part1'),('non_numeric_field_value_for_part2') format
      If PARTITION BY clause returns tuple with multiple fields, then use --partitions=(numeric_value1,'string_value1','date_or_datetime_value'),(...) format
      If you need different partitions for different tables, then use --partitions=db.table1:part1,part2 --partitions=db.table?:*
      Values depends on field types in your table, use single quotes for String and Date/DateTime related types
      Look at the system.parts partition and partition_id fields for details https://clickhouse.com/docs/en/operations/system-tables/parts/
   --schema, -s                                                                                                                         Schemas only
   --rbac, --backup-rbac, --do-backup-rbac                                                                                              Backup RBAC related objects
   --configs, --backup-configs, --do-backup-configs                                                                                     Backup `clickhouse-server' configuration files
   --named-collections, --backup-named-collections, --do-backup-named-collections                                                       Backup named collections and settings
   --skip-check-parts-columns                                                                                                           Skip check system.parts_columns to allow backup inconsistent column types for data parts
   --skip-projections db_pattern.table_pattern:projections_pattern [ --skip-projections db_pattern.table_pattern:projections_pattern ]  Skip make and upload hardlinks to *.proj/* files during backup creation, format db_pattern.table_pattern:projections_pattern, use https://pkg.go.dev/path/filepath#Match syntax
   --delete, --delete-source, --delete-local                                                                                            explicitly delete local backup during upload
   --streaming                                                                                                                          Use streaming mode for create_remote inside watch, see create_remote --streaming
   --help, -h                                                                                                                           show help

GLOBAL OPTIONS:
   --config string, -c string                                                                   Config 'FILE' name. (default: "/etc/clickhouse-backup/config.yml") [$CLICKHOUSE_BACKUP_CONFIG]
   --environment-override string, --env string [ --environment-override string, --env string ]  override any environment variable via CLI parameter
```
### CLI command - acvp
```
NAME:
   clickhouse-backup acvp - Run ACVP wrapper protocol over stdin/stdout

USAGE:
   clickhouse-backup acvp

OPTIONS:
   --help, -h  show help

GLOBAL OPTIONS:
   --config string, -c string                                                                   Config 'FILE' name. (default: "/etc/clickhouse-backup/config.yml") [$CLICKHOUSE_BACKUP_CONFIG]
   --environment-override string, --env string [ --environment-override string, --env string ]  override any environment variable via CLI parameter
```
### CLI command - server
```
NAME:
   clickhouse-backup server - Run API server

USAGE:
   clickhouse-backup server [options]

OPTIONS:
   --watch                                                                         Run watch go-routine for 'create_remote' + 'delete local', after API server startup
   --watch-interval string                                                         Interval for run 'create_remote' + 'delete local' for incremental backup, look format https://pkg.go.dev/time#ParseDuration
   --full-interval string                                                          Interval for run 'create_remote'+'delete local' when stop create incremental backup sequence and create full backup, look format https://pkg.go.dev/time#ParseDuration
   --watch-backup-name-template string                                             Template for new backup name, could contain names from system.macros, {type} - full or incremental and {time:LAYOUT}, look to https://go.dev/src/time/format.go for layout examples
   --schedule string [ --schedule string ]                                         Named cron driven backup chain for watch in name=<name>,full=<cron>[,increment=<cron>][,full_type=create|rebase][,delete_previous_cycle=true|false] format, can be specified multiple times, mutually exclusive with --watch-interval and --full-interval
   --rbac, --backup-rbac, --do-backup-rbac                                         Backup RBAC related objects during --watch
   --configs, --backup-configs, --do-backup-configs                                Backup `clickhouse-server' configuration files during --watch
   --named-collections, --backup-named-collections, --do-backup-named-collections  Backup named collections and settings during --watch
   --watch-delete-source, --watch-delete-local                                     explicitly delete local backup during upload in watch
   --watch-streaming                                                               Use streaming mode for create_remote inside watch, see create_remote --streaming
   --help, -h                                                                      show help

GLOBAL OPTIONS:
   --config string, -c string                                                                   Config 'FILE' name. (default: "/etc/clickhouse-backup/config.yml") [$CLICKHOUSE_BACKUP_CONFIG]
   --environment-override string, --env string [ --environment-override string, --env string ]  override any environment variable via CLI parameter
```

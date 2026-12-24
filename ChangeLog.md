# v2.8.5
NEW FEATURES
- support Kubernetes Secret references in config string values: `clickhouse.username: kubernetes/secretName/keyName` or `kubernetes/namespace/secretName/keyName`, the referenced secret data (`data`, then `stringData`) is applied verbatim on every config load and reload via client-go (in-cluster credentials, kubeconfig fallback outside the cluster, default namespace from `$POD_NAMESPACE` / service account file, lazy client which is never created when no config value uses the reserved `kubernetes/` prefix, 10s timeout), so `server` and `watch` pick up rotated credentials without restart, see #1145
- add `clickhouse.apply_patches_before_freeze` (`CLICKHOUSE_APPLY_PATCHES_BEFORE_FREEZE`, default `false`), `ALTER TABLE ... FREEZE` and embedded `BACKUP` skip patch parts of lightweight `UPDATE` / `DELETE` with `lightweight_delete_mode='lightweight_update'`, so `restore` silently brought back deleted rows and old values; when enabled, `create` and `create_remote` run `ALTER TABLE ... APPLY PATCHES IN PARTITION ID ... SETTINGS mutations_sync=1` before FREEZE / embedded BACKUP only for partitions with active patch parts (intersected with `--partitions`), requires ClickHouse 25.7+, skipped on older versions; mutated parts get new names, so the next incremental backup uploads them again, updates arriving between `APPLY PATCHES` and `FREEZE` are still not backed up, for embedded `ON CLUSTER` patches are applied on the initiator only, fix [#1734](https://github.com/Altinity/clickhouse-backup/issues/1734)

IMPROVEMENTS
- update go dependencies: aws-sdk-go-v2/service/s3 1.119.1, aws-sdk-go-v2/feature/s3/transfermanager 0.6.8, smithy-go 1.31.0, urfave/cli/v3 3.15.2, klauspost/compress 1.21.0, google.golang.org/api 0.319.0 and others; aws-sdk-go-v2/service/s3 v1.119.0 is excluded in `go.mod`, its new restXml decoder silently dropped a `<Version>` followed by a `<DeleteMarker>` in `ListObjectVersions` responses, so `delete` on versioned buckets could leave object versions behind, look details [aws/aws-sdk-go-v2#3697](https://github.com/aws/aws-sdk-go-v2/issues/3697)

BUG FIXES
- `download`, `restore`, `restore_remote`, `list`, `rebase` and other commands reject `metadata/<db>/<table>.json` from remote storage with unsafe path elements, previously disk names, part names, archive names, `rebalanced_disk` and the table UUID were used as filesystem path elements without validation, so a crafted backup on remote storage could make `restore` hardlink files outside the backup and table data directories (for example into `user_scripts`); now a disk, part, archive or `rebalanced_disk` name which is empty, `.`, `..` or contains `/`, `\` or NUL, and a UUID which is not a canonical 36-character UUID (empty UUID is still allowed for Ordinary databases) fail the command, fix [#1732](https://github.com/Altinity/clickhouse-backup/issues/1732)
- `restore` of an embedded backup made with `BACKUP TO S3/GCS/AzureBlobStorage(url)` (without `embedded_backup_disk`) no longer breaks native incremental backups based on it, the restore rewrites `metadata/**/*.sql` and their size and checksum in `.backup` in place, so every incremental backup based on it directly or transitively failed with `code: 603, Entry ... is marked to be read from a base backup, but doesn't exist there`; now the new size and checksum are also written to `.backup` of all remote backups which require the restored one; `download` of an embedded incremental backup on `embedded_backup_disk` always downloads the required backup completely, previously with default `download_by_part: true` restore failed with `code: 599, Backup Disk(...) not found`, fix [#1735](https://github.com/Altinity/clickhouse-backup/issues/1735)
- `ftp` no longer leaks a pooled connection when a file read fails, for example a 550 on `metadata.json` of a broken backup; the reader kept the connection and callers don't close it on error, so after `ftp.concurrency * 4` failed reads every later read blocked and `list`, `download` and `restore` hung, thanks @SaiPisey2, fix [#1724](https://github.com/Altinity/clickhouse-backup/issues/1724)
- `upload --diff-from-remote`, `upload --diff-from` and `create --diff-from-remote` on top of a backup created by v2.6.x and earlier no longer re-upload every part; such backups keep only `checksums` while v2.7.0+ keeps only `hash_of_all_files` for ClickHouse 19.11+, so every part matched by name failed the content check, now checksums are calculated for these parts from the local backup or shadow, fix [#1726](https://github.com/Altinity/clickhouse-backup/pull/1726)
- security: `POST /backup/actions` rejects the persistent `--config` / `-c` flag inside a command (HTTP 400), previously the flag replaced the API server config file for that command and a missing or empty file also turned `general.disable_environment_override` off, so `--env` could set any `*_COMMAND` option even when the operator had disabled it, commands now always run with the API server config; `pidlock` cleans the backup name before it builds the pid file path, previously a name containing `../` could write and then remove a `*.pid` file outside `os.TempDir()`; the single-pass `CleanBackupNameRE` is replaced by `utils.CleanBackupName`, which turned `./.` and `. .` into `..` and left `.` unchanged, so a backup named `.` was created directly in the backup root and `list local` showed its `shadow` and `metadata` dirs as broken backups, `.` and `..` now clean to an empty name, which every command rejects, thanks Qedix by Qohere (@qedix — [https://qedix.qohere.ai](https://qedix.qohere.ai)), fix [#1738](https://github.com/Altinity/clickhouse-backup/pull/1738)
- `cos` follows `NextMarker` when it lists a bucket, previously only the first 1000 keys were read, so `delete remote` and `backups_to_keep_remote` left the other objects of a bigger backup in the bucket and `list remote` could miss backups
- `upload` with `compression_format: none` and `upload` of an embedded backup no longer store an empty or truncated file and report success when an attempt fails and `general.retries_on_failure` repeats it, all attempts shared one file descriptor, which the failed attempt had already read, fix [#1291](https://github.com/Altinity/clickhouse-backup/issues/1291)

# v2.8.4
NEW FEATURES
- add `api.metrics_listen` (`API_METRICS_LISTEN`), when not empty and `api.enable_metrics: true`, `/metrics` is served by a separate HTTP server on this address, which serves only `/metrics` and `/health`, and is no longer registered on `api.listen`; the REST API and integration tables can stay on `127.0.0.1` while Prometheus scrapes metrics from outside the pod, the metrics server doesn't require `api.username` / `api.password` (like `/metrics` on `api.listen`) and uses the same TLS settings as `api.listen`, empty by default keeps previous behavior, fix [#1680](https://github.com/Altinity/clickhouse-backup/issues/1680)
- add `sftp.known_hosts` (`SFTP_KNOWN_HOSTS`), when set, the SSH client verifies the SFTP server host key against this `known_hosts` file and limits host key algorithms to the pinned key types, empty by default keeps previous behavior (host key is not verified), thanks @maratsh, fix [#1660](https://github.com/Altinity/clickhouse-backup/pull/1660)
- `INSERT INTO system.backup_actions(command) VALUES ('tables --remote-backup=<name> [--tables=<pattern>]')` (also `--local-backup`, `--all`, `--parts`, `--partitions`) runs synchronously and returns the `--format=json` output in the `result` column, it is not blocked with 423 when another command is in progress; `tables` output gets `engine` (from `system.tables` for live tables, parsed from the CREATE query for backups) and, for `Replicated*` tables in a backup, `sharded`, calculated from macro values of `skip_check_non_sharded_replicated_tables_cluster` shards, fix [#1688](https://github.com/Altinity/clickhouse-backup/issues/1688)

IMPROVEMENTS
- `/health`, `/metrics` and `/debug/pprof/*` no longer require `api.username` / `api.password`, so Kubernetes probes and Prometheus work with API authorization enabled, other API routes still require it, `/metrics` and `/debug/pprof/*` are still registered only with `api.enable_metrics` / `api.enable_pprof`, fix [#1703](https://github.com/Altinity/clickhouse-backup/pull/1703)
- `delete` of an embedded backup reads object disk metadata files with limited concurrency and deletes referenced data objects in batches of `general.delete_batch_size` with storage `delete_concurrency`, previously every object was deleted one by one (10000 objects: ~10s instead of ~220s), disks with `support_batch_delete: false` keep single deletes, read and partial delete errors are returned before the backup catalog is removed, contributed by @cryptoque, fix [#1677](https://github.com/Altinity/clickhouse-backup/pull/1677)
- update go dependencies: golang.org/x/sync 0.25.0

BUG FIXES
- API server no longer writes the API password to the log, previously a rejected request logged `Authorization failed <user>:<password>` with the password it sent, and the full URL with the query string, so `?user=...&pass=...` credentials were logged for rejected requests and, with the right password, for requests to an unknown path, whose 404 response also returned the full URL; now only the method, the path and the user are logged, the 404 response returns only the path, `api.username` and `api.password` are compared in constant time
- `restore --rm` and `restore --schema --rm` no longer fail with `code: 359, Table or Partition in ... was not dropped` and no longer leave a database dropped on some hosts only when tables are bigger than `max_table_size_to_drop`, the `flags/force_drop_table` file lifts the limit only on the host where clickhouse-backup runs and ClickHouse removes it after the first table, while `DROP ... ON CLUSTER` with `restore_schema_on_cluster` runs on every host and `DROP DATABASE` drops every table of the database; on ClickHouse 23.12+ `DROP TABLE` and `DROP DATABASE` also add `SETTINGS max_table_size_to_drop=0`, unless a settings profile doesn't allow to change it, fix [#1689](https://github.com/Altinity/clickhouse-backup/issues/1689)
- `general.retries_jitter` defaults to `30` as documented in ReadMe.md, previously the default config had `0`, so parallel operations retried at the same time
- `upload` and `create_remote` no longer fail when remote storage returns object-not-found for the stat of a just uploaded archive (table data, `--rbac`, `--configs`, `--named-collections`), the stat is retried within `general.retries_on_failure` and `general.retries_pause`, previously not-found failed the stat immediately; the archive is not uploaded again when only the stat fails, previously a failed stat of `--rbac`, `--configs` and `--named-collections` archives repeated the whole upload; an object which never becomes visible now fails the backup after the retry budget instead of immediately, with `retries_on_failure: 0` not-found still fails immediately, fix [#1679](https://github.com/Altinity/clickhouse-backup/issues/1679)
- `delete local` no longer deletes `<object_disk_path>/<backup>` of a backup which still exists on remote storage when listing of remote storage fails, previously `BackupList` only logged `BackupList bd.Walk return error` and returned a partial (often empty) list, so the backup looked absent, the same happened automatically after `upload` with `backups_to_keep_local: -1`; now a failed listing is returned as an error, so `delete local` keeps the local backup and the remote object disk data, `list remote`, retention and other commands fail instead of working with a partial list and the metadata cache is not truncated, a failed object disk cleanup during `delete local` is returned as an error instead of a warning, a missing remote path on `sftp` is listed as empty like on object storages, fix [#1706](https://github.com/Altinity/clickhouse-backup/issues/1706)
- `download`, `restore`, `restore_remote` and `upload` of an embedded backup take embedded mode from the `embedded` tag in the backup metadata instead of `clickhouse.use_embedded_backup_restore`, previously a backup created with `--env CLICKHOUSE_USE_EMBEDDED_BACKUP_RESTORE=1` failed with `disk "cas" ... has no local files, set clickhouse.use_embedded_backup_restore: true` on Antalya CAS disks unless the override was repeated for every command, and without CAS disks the embedded backup path was not resolved; with `use_embedded_backup_restore_cluster` set, `restore`, `restore_remote` and `delete local` of an embedded backup drive the other nodes of the cluster the same way and pass `--env CLICKHOUSE_USE_EMBEDDED_BACKUP_RESTORE=1` to the worker commands, `create` still relies on the config only, fix [#1671](https://github.com/Altinity/clickhouse-backup/issues/1671)
- `create --rbac` no longer backs up `*.sql` from the access path when `system.user_directories` has no `local_directory`, clickhouse-server doesn't read such files, they are left there after a switch from `local_directory` to `replicated` access storage; previously the backup got every RBAC object twice, as inactive `<uuid>.sql` and in the live Keeper dump, and since v2.8.1 `restore --rbac` on a server with only a `replicated` user directory wrote both copies to Keeper, the inactive definition replaced the live one (for example the old user password) and after clickhouse-server restart both were skipped with `due to conflicts with other access entities`; `restore --rbac` of already created backups with such duplicates on a server with only a `replicated` or only a `local_directory` user directory restores the RBAC object only from the Keeper dump and logs a warning for every skipped `*.sql`, fix [#1666](https://github.com/Altinity/clickhouse-backup/issues/1666)
- `download` and `restore_remote` extract every compressed archive into a temporary `.tmp_extract_*` directory next to the target and move it into place only after the whole archive was read, previously an interrupted or failed download left a half-extracted part directory, which a following `download` of an incremental backup or `--hardlink-exists-files` treated as complete and hardlinked, so the restored part missed files; an existing part directory is merged file by file, because with `upload_by_part: false` one part can be split across several archives, leftovers of a killed download are removed when `download` / `restore_remote` starts, `compression_format: none` still writes directly into the target, fix [#1633](https://github.com/Altinity/clickhouse-backup/issues/1633)
- `create`, `create_remote` and `create_remote --streaming` no longer fail with `code: 32, File .../shadow/increment.txt is empty` on a fresh clickhouse-server with `clickhouse.max_connections` > 1, concurrent first `ALTER TABLE ... FREEZE` queries raced on creating the FREEZE counter `shadow/increment.txt`; now the first successful `FREEZE` query of a backup runs alone and the other ones wait for it, then all run in parallel, an empty `increment.txt` left by a killed server, which failed every next `FREEZE`, is removed so clickhouse-server recreates it, fix [#1651](https://github.com/Altinity/clickhouse-backup/issues/1651)
- `upload` and `create_remote` with `general.upload_by_part: false` no longer fail with `code: 47, Unknown identifier: disk_name` on ClickHouse before 19.15, `system.parts` has no `disk_name` column there, so `max_file_size` is calculated over all active parts of the only disk
- `clickhouse_backup_number_backups_remote_broken` is exposed on `/metrics`, the gauge was calculated since v2.1.0 but never registered, so the series was missing; `watch` now refreshes it together with `clickhouse_backup_number_backups_remote`, fix [#1693](https://github.com/Altinity/clickhouse-backup/issues/1693)
- `delete` executed through `POST /backup/actions` or `INSERT INTO system.backup_actions` updates `clickhouse_backup_successful_deletes`, `clickhouse_backup_failed_deletes`, `clickhouse_backup_last_delete_*` and `clickhouse_backup_in_progress_commands` the same way as `POST /backup/delete/{where}/{name}`, previously these metrics did not change; like the other commands of `POST /backup/actions`, `delete --dry-run` sent this way is counted as a successful delete, while `POST /backup/delete/{where}/{name}?dry-run` leaves the metrics unchanged, fix [#1694](https://github.com/Altinity/clickhouse-backup/issues/1694)
- `delete` of a backup on a versioned S3 bucket no longer leaves object versions behind when listing object versions fails for a reason other than missing permission (expired token, 5xx after retries, network error, canceled `delete`), previously the batch delete (`DeleteKeysBatch`, `DeleteKeysFromObjectDiskBackupBatch`) only logged a warning and sent a key-only delete, which on a versioned bucket just adds a delete marker, then the backup catalog was removed and the remaining versions were no longer referenced by any backup; now the error is returned and a later `delete` can retry, when `ListObjectVersions` answers 403 (no `s3:ListBucketVersions` permission), 405 or 501 (S3-compatible storage without object versions listing) the key-only delete is kept, also for a single key delete, and the warning says that object versions are left behind, fix [#1713](https://github.com/Altinity/clickhouse-backup/issues/1713)
- `restore`, `restore_remote` and `restore --dry-run` with `skip_restore_non_sharded_replicated_tables: true` no longer fail at random with `macro {shard} from zookeeper path ... is not defined in system.macros on <host>` on a cluster with 2 or more replicas per shard, the host names and `system.macros` were read with two `cluster()` queries, which could pick different replicas of one shard, now one query reads both from the same replica and keeps a replica with empty `system.macros`, fix [#1702](https://github.com/Altinity/clickhouse-backup/issues/1702)
- `restore` and `restore_remote` of an embedded backup with `--restore-database-mapping` or `--restore-table-mapping` no longer fail with `code: 605, Table <target_db>.<table> not found in backup`, `RESTORE` now uses `<original> AS <target>`, previously the target name was looked up inside the backup, thanks @dfdemar, fix [#1658](https://github.com/Altinity/clickhouse-backup/issues/1658)
- `create --diff-from-remote` and `upload --diff-from-remote` no longer upload again parts moved to another disk by `TTL ... TO VOLUME` / `ALTER TABLE ... MOVE PARTITION ... TO DISK`, a part is looked up on all disks of the diff backup, cross-disk reuse is allowed only between plain local disks (not object or encrypted disks); `download` and `restore` don't take a required part from a disk of another type, fix [#1663](https://github.com/Altinity/clickhouse-backup/issues/1663)
- `restore` and `restore_remote` of an embedded backup made with `BACKUP TO S3/GCS/AzureBlobStorage(url)` (without `embedded_backup_disk`) update size and checksum of the rewritten `metadata/**/*.sql` in the `.backup` manifest, previously ClickHouse 26.9 - 26.10.1 failed with `code: 1009 S3_OBJECT_CHANGED_DURING_READ`; also `{database}` / `{table}` in the rewritten `ReplicatedMergeTree()` path were taken from wrong path components, so all tables of a database got one replica path and restore failed with `code: 253 Replica ... already exists`, fix [#1668](https://github.com/Altinity/clickhouse-backup/issues/1668)
- `metadata.json` records encrypted disks in `disk_encrypted` (from `system.disks.is_encrypted`, ClickHouse 22.9+ reports an encrypted disk over a local one as `local`), `download` re-balance of parts from a removed disk and `rebalance` no longer place parts of a plain disk on an encrypted disk and vice versa, fix [#1670](https://github.com/Altinity/clickhouse-backup/issues/1670)
- `restore` with `restore_schema_on_cluster` no longer fails with `code: 62, Syntax error` for parameterized views with `DEFINER` / `SQL SECURITY`, `ON CLUSTER` is placed before these clauses, thanks @cmzr, fix [#1698](https://github.com/Altinity/clickhouse-backup/issues/1698)
- `upload` with `s3.check_sum_algorithm: CRC32` and SSE-C (`s3.sse_customer_*`) no longer fails for files bigger than the part size, SSE-C headers are sent on `UploadPart` and `CompleteMultipartUpload`, previously stores enforcing SSE-C (Backblaze B2) rejected every part, thanks @vshuraeff, fix [#1700](https://github.com/Altinity/clickhouse-backup/pull/1700)
- `create` and `create_remote` on ClickHouse 26.2+ no longer fail with `have parts on plain disks and on disk ... which is not a local disk of system.disks` for tables with a `cache` disk over a `plain_rewritable` disk, ClickHouse 26.2+ reports the cache disk name in `system.parts.disk_name`, it is now matched as an alias of the wrapped disk, `skip_disks` works with either name, thanks @kolsys, fix [#1701](https://github.com/Altinity/clickhouse-backup/pull/1701)
- `restore_remote` of an incremental backup no longer hangs forever when the download of an archive from the required backup chain fails, other workers waiting for the same archive now get the error, thanks @compiler-segfault, fix [#1681](https://github.com/Altinity/clickhouse-backup/issues/1681)
- `download`, `restore` and `restore_remote` of an incremental backup no longer delete local backup directories without `metadata.json` which other clickhouse-backup processes are still writing (running `download`, `create`, required backup staging dirs), writers hold a shared `flock` on `backup/.<name>.lock` and the cleanup skips locked directories, thanks @mvanhorn, fix [#1634](https://github.com/Altinity/clickhouse-backup/issues/1634)
- `start` / `finish` of `system.backup_actions` and `/backup/actions`, and `created` of `system.backup_list` and `/backup/list` are written in UTC, integration tables declare them as `DateTime('UTC')`, previously they were written in the clickhouse-backup container time zone and ClickHouse read them in its own server time zone; REST clients reading the JSON directly now get UTC, CLI `list` is unchanged, fix [#1687](https://github.com/Altinity/clickhouse-backup/issues/1687)

# v2.8.3
NEW FEATURES
- support tables with local and `plain_rewritable` disks in one storage policy: ClickHouse rejects FREEZE for them, so `create` hardlinks the local parts into `shadow` the way FREEZE does and copies the parts of the plain disks from the bucket, with merges and moves of the table stopped (needs `SYSTEM MERGES` and `SYSTEM MOVES` grants, moves are now stopped for every table on a storage policy with plain disks), plain disks in `skip_disks` are skipped, `clickhouse.disk_mapping` is applied to the part paths, `sync_replicated_tables`, `freeze_by_part_where` and `ignore_not_exists_error_during_freeze` apply to such tables as they apply to FREEZE, parts on object disks with local metadata (including `cache` and `encrypted` wrappers over them) next to plain disks are rejected, default `restore` of such tables requires ClickHouse 25.4+ (older versions reject `ATTACH PART` for a storage policy with plain disks, use `restore_as_attach` there)
- support Antalya `metadata_type=cas` disks with `use_embedded_backup_restore: true`, `create_remote` no longer fails with `disk "cas" ... is not exists locally` and `restore_remote` no longer fails with `unsupported <metadata_type>cas</metadata_type>`, without embedded mode a table on a CAS disk fails with an explicit error, because `FREEZE` on CAS leaves no local files to hardlink, fix [#1562](https://github.com/Altinity/clickhouse-backup/issues/1562)

IMPROVEMENTS
- `rebase` copies parts, archives and object disk blobs of one table in parallel, previously every `CopyObject` inside a table ran strictly one by one and `general.rebase_concurrency` limited only the number of tables, now it also limits parallel `CopyObject` requests per table, so up to `rebase_concurrency^2` copies are in flight, `rebase` logs the required backups chain, `rebase_concurrency` and `max_copy_object` on start and `rebase table start` / `rebase table finish` with `progress`, `duration`, `copied_size` and `object_disk_size` for each table at `info` level, fix [#1648](https://github.com/Altinity/clickhouse-backup/issues/1648)
- update go dependencies: aws-sdk-go-v2, aws-sdk-go-v2/feature/s3/transfermanager 0.5.1, cloud.google.com/go/storage 1.70.0, clickhouse-go/v2 2.50.0, klauspost/pgzip 1.3.0, pkg/sftp 1.13.12, cos-go-sdk-v5 0.7.76, google.golang.org/api 0.309.0 and others

BUG FIXES
- `restore` and `restore_remote` no longer drop and recreate every user-defined SQL function from the backup, previously each function got `DROP FUNCTION IF EXISTS` + `CREATE OR REPLACE FUNCTION` (function was unavailable between them) even with `--tables` for a single table, and silently rolled back definitions changed after the backup; now existing functions are read from `system.functions` first, a missing function is created with `CREATE FUNCTION IF NOT EXISTS`, an identical one is skipped without any query (so `CREATE FUNCTION` / `DROP FUNCTION` grants are not required), a changed one is kept with a warning and overwritten by atomic `CREATE OR REPLACE FUNCTION` only with `--rm`, the same as tables and RBAC objects; functions are restored before tables, so tables and materialized views which use UDF can be created on a clean server; `restore --dry-run` and `restore_remote --dry-run` show `functions` with `create`, `replace`, `keep_existing` or `skip_identical` for each function, fix [#1636](https://github.com/Altinity/clickhouse-backup/issues/1636)
- FIPS builds no longer overwrite an explicit `AWS_USE_FIPS_ENDPOINT`, `clickhouse-backup-fips` set it to `true` unconditionally at startup, so with a custom `s3.endpoint` (MinIO, Ceph RGW, other S3-compatible storage) every S3 call failed with `S3 ResolveEndpoint: endpoint rule error, A custom endpoint cannot be combined with FIPS` and `AWS_USE_FIPS_ENDPOINT=false` had no effect; it is still `true` by default when unset, the variable only selects AWS `s3-fips.*` hostnames and does not affect the FIPS 140-3 crypto module
- `s3.allow_multipart_download` now uses byte-range GETs by default, new `s3.multipart_download_type` (env `S3_MULTIPART_DOWNLOAD_TYPE`, default `range`): `range` requests byte ranges of `chunk_size` with `If-Match` set to the multipart object ETag, `part` keeps the previous partNumber GETs, which send the first part ETag as `If-Match` and get HTTP 412 PreconditionFailed on Ceph RGW (Hetzner Object Storage) from part 2 on (each part has its own ETag); the setting applies only when multipart download actually runs (`allow_multipart_download: true` and `download_max_bytes_per_second: 0`), on other S3-compatible storage (NuObject) part-number downloads failed with `unexpected EOF`, fix [#1632](https://github.com/Altinity/clickhouse-backup/issues/1632), [#1655](https://github.com/Altinity/clickhouse-backup/issues/1655)
- `rebase` with `remote_storage: azblob` no longer fails with `BlobNotFound` for databases and tables whose names need encoding, such as `test-db` or the `.inner_id.` table of a materialized view, the server-side copy source URL is escaped now, fix [#1637](https://github.com/Altinity/clickhouse-backup/issues/1637)
- add `s3.timeout` (env `S3_TIMEOUT`, default `30m`, empty or `0` disables it) as HTTP response header timeout for S3 requests including object disk connections, previously S3 had no per-request timeout and `create_remote` could hang forever in `CopyObject` / `UploadPartCopy` when S3 accepted the request and never answered, a timed out request is retried on a new connection; `timeout` already present in configs was silently ignored before, it accepts a duration (`30m`) or a number of seconds (`3000`), fix [#1645](https://github.com/Altinity/clickhouse-backup/issues/1645)
- `download` of a regular (not embedded) backup no longer fails with `Chown backup disk: lstat .../<backup>: no such file or directory` when running as root with `use_embedded_backup_restore: true` and `clickhouse.embedded_backup_disk` configured, fix [#1653](https://github.com/Altinity/clickhouse-backup/issues/1653)
- fix `--link-dest` quoting in the rsync upload example (`test/integration/rsync/upload.sh`), rsync reported `--link-dest arg does not exist` and copied every file instead of hardlinking unchanged parts, rsync calls in upload / download examples use `--protect-args`

# v2.8.2
NEW FEATURES
- add `clickhouse.skip_restore_non_sharded_replicated_tables` (env `CLICKHOUSE_SKIP_RESTORE_NON_SHARDED_REPLICATED_TABLES`, default `false`), `clickhouse.skip_check_non_sharded_replicated_tables_cluster` (env `CLICKHOUSE_SKIP_CHECK_NON_SHARDED_REPLICATED_TABLES_CLUSTER`, default `{cluster}`) and `clickhouse.always_sharded_macros` (env `CLICKHOUSE_ALWAYS_SHARDED_MACROS`, default `["shard"]`), when true `restore`, `restore_remote` and `restore --dry-run` restore the data of non-sharded replicated tables (ZooKeeper path in the backup DDL resolves to the same value on every shard, macro values are read with `cluster(..., system.macros)`, `{database}`, `{table}`, `{uuid}` are the same for the table everywhere) only on the first replica of the first shard of the cluster from `system.clusters`, every other node restores only their schema and gets the data through replication, so the same config works on every node, a macro listed as sharded with the same value on all shards is reported with a warning, such tables are never rebound to `default_replica_path`, not supported with `use_embedded_backup_restore` and `restore_cloud`, fix [#1181](https://github.com/Altinity/clickhouse-backup/issues/1181)
- `use_embedded_backup_restore_cluster` now orchestrates the whole cluster instead of only adding `ON CLUSTER` to the BACKUP / RESTORE SQL: `create`, `create_remote`, `restore`, `restore_remote` on the initiator node send the same command with the new `--embedded-on-cluster-worker` flag to every other node of the cluster through its `system.backup_actions` table (`clickhouse-backup server` with `api.create_integration_tables: true` is required on every node) and wait for them, a worker skips the BACKUP / RESTORE SQL and only describes, uploads, downloads and fixes its own `shards/N/replicas/M/` part of the shared destination, per table `metadata/<db>/<table>.json` moved under `shards/N/replicas/M/` next to the `.sql` of each node (such backups are tagged `embedded,cluster=<name>`, older backups without the tag keep the flat layout), `.backup`, `metadata.json`, rbac, configs and named collections stay on the initiator, `delete local` is propagated to the other nodes as `delete local --embedded-on-cluster-worker`, so `delete` accepts the flag too, a single node cluster behaves as before, fix [#928](https://github.com/Altinity/clickhouse-backup/issues/928)
- add `azblob.chunk_size` (env `AZBLOB_CHUNK_SIZE`, default `0`), a fixed upload block size used when `ceil(file size / chunk_size) <= max_parts_count`, clamped to [2MiB, 4000MiB], `0` keeps the automatic `file size / max_parts_count` clamped to [2MiB, 10MiB], brings back the explicit size removed together with `AZBLOB_BUFFER_SIZE` in v2.6.6, fix [#1142](https://github.com/Altinity/clickhouse-backup/issues/1142)
- back up and restore Kafka offsets of Kafka engine tables with `kafka_keeper_path` / `kafka_replica_name` (StorageKafka2, ClickHouse 24.8+), previously only the schema was backed up and the restored table re-read from the consumer group offset (lost rows) or from `earliest` (duplicates); `create` detaches such tables before FREEZE so the offsets match the frozen data of the MV target (`DETACH PERMANENTLY` in `ENGINE=Replicated` databases), attaches them back after FREEZE (also on error and cancel) and stores the Keeper subtree without ephemeral nodes in `kafka_keeper` field of `metadata/<db>/<table>.json`; `restore` writes the offsets to Keeper right before `CREATE` (after the `--rm` DROP), when the path already exists without active replicas the offsets are overwritten with a warning, when it has active replicas they are left untouched with a warning; `--restore-database-mapping` / `--restore-table-mapping` rewrite `kafka_keeper_path`, a mapped restore with the same `kafka_group_name` next to a live source on ClickHouse < 25.6 fails before any Keeper write, because consumer group rebalance would steal the partitions of the source; between `restore --schema` and `restore --data` (Altinity ACM restore sequence) consumption is held by persistent partition lock nodes, which the data phase removes, add `--skip-kafka-keeper-hold` to `restore` / `restore_remote` (REST `skip_kafka_keeper_hold`) to disable it, embedded backups only log a warning, fix [#1120](https://github.com/Altinity/clickhouse-backup/issues/1120)
- `list remote` and `restore_remote` auto-detect native ClickHouse Cloud backups (`BACKUP ... TO S3 / AzureBlobStorage` with `<name>/.backup` and without `metadata.json`) under `s3.path` / `azblob.path`, such backups are listed with `data_format: cloud` and size instead of `broken (can't stat metadata.json)`, `clean_remote_broken` and `backups_to_keep_remote` retention no longer delete them, `restore_remote <name>` (CLI and `POST /backup/restore_remote/{name}`) switches to `restore_cloud` with `--tables`, `--partitions`, `--skip-empty-tables`, `--rm`, `--dry-run` and `restore_schema_on_cluster` support, options which `restore_cloud` can't apply and `download` fail explicitly; the base backup chain of incremental cloud backups is resolved from `<base_backup>` of each `.backup` (verified by `base_backup_uuid`) and passed to `RESTORE` with the configured credentials instead of the ones embedded in the manifest, a base in the same bucket and path is shown as `+<base>` in `list remote` and protected by the `delete remote` guard, fix [#1574](https://github.com/Altinity/clickhouse-backup/issues/1574)
- add `general.rbac_restore_always`, `general.config_restore_always`, `general.named_collections_restore_always` (env `RBAC_RESTORE_ALWAYS`, `CONFIG_RESTORE_ALWAYS`, `NAMED_COLLECTIONS_RESTORE_ALWAYS`, default `false`), restore-side counterparts of `*_backup_always`, act as `--rbac` / `--configs` / `--named-collections` for `restore` and `restore_remote` (including `--streaming`), disabled by default because these restores overwrite existing objects and run `restart_command`
- add `general.download_transfer_concurrency` (env `DOWNLOAD_TRANSFER_CONCURRENCY`, default `0` = `download_concurrency^2`, negative keeps the legacy per-table limit), one transfer budget per `download` shared by every part, archive and required part of all tables, so a single big table can use all the connections at the tail of a download, for FTP the budget is capped by `2*ftp.concurrency`; add `general.download_table_order` (env `DOWNLOAD_TABLE_ORDER`, `largest_first` (default) or `metadata`), only the download dispatch order changes, restore order is not affected, fix [#1591](https://github.com/Altinity/clickhouse-backup/issues/1591)
- add `general.file_transfer_concurrency` (env `FILE_TRANSFER_CONCURRENCY`, default `1`), with `compression_format: none` files of one data part are transferred by several streams which only take slots of the shared `download_transfer_concurrency` (download) / `upload_concurrency^2` (upload) budget left idle by other parts, so the total number of transfers never grows above the budget, fix [#1454](https://github.com/Altinity/clickhouse-backup/issues/1454)
- add `gcs.ranged_download_concurrency` (env `GCS_RANGED_DOWNLOAD_CONCURRENCY`, default `0` = disabled), `gcs.ranged_download_min_size` (default 64MiB), `gcs.ranged_download_chunk_size` (default 32MiB) and `gcs.ranged_download_max_buffers` (default `64`), archives larger than `ranged_download_min_size` are read by concurrent byte range requests and fed to decompression in order, without a temporary file, memory is capped process-wide by `ranged_download_max_buffers * ranged_download_chunk_size`, works with `download_max_bytes_per_second`, thanks @minguyen9988, fix [#1592](https://github.com/Altinity/clickhouse-backup/issues/1592)

IMPROVEMENTS
- GCS: all pooled clients share one cached OAuth2 token, previously each client fetched its own token, so a cold `delete remote` with `gcs.delete_concurrency: 50` opened about 50 parallel TLS handshakes to `oauth2.googleapis.com` and could fail with `auth: cannot fetch token: ... TLS handshake timeout`, and every retry after a delete error repeated it
- `download` with `clickhouse.force_rebalance` spreads parts round-robin across local JBOD disks whose free space differs by less than 1% of total space (typically several disks on the same filesystem), previously `least_used` picked the disk with the largest free space from statvfs noise and all parts of a download could land on a single disk
- Docker image: base image changed from `alpine:3.23` to `alpine:latest` and pre-installed packages are upgraded with `apk upgrade`, the `alpine:3.23` base shipped `libcrypto3` / `libssl3` 3.5.7-r0 with CVE-2026-63073 and CVE-2026-75803, thanks @dfdemar, fix [#1588](https://github.com/Altinity/clickhouse-backup/issues/1588)
- update go dependencies: aws-sdk-go-v2, azure-sdk-for-go, cloud.google.com/go/storage 1.69.0, clickhouse-go/v2 2.49.0, urfave/cli/v3 3.14.0, golang.org/x/crypto 0.58.0, klauspost/compress 1.20.3 and others

BUG FIXES
- the SQL query log no longer prints passwords embedded in URLs: `pass=` / `password=` query string parameters and `user:password@` are written as `[MASKED]`, with `api.create_integration_tables: true` and `api.password` set every `server` start logged the DDL of `system.backup_actions`, `system.backup_list` and `system.backup_version` with the API password in plain text inside the `URL()` engine argument, at `info` level with the default `clickhouse.log_sql_queries: true`, the query sent to ClickHouse is unchanged, fix [#1630](https://github.com/Altinity/clickhouse-backup/issues/1630)
- `s3.chunk_size` is now also used when `ceil(file size / chunk_size)` is exactly `s3.max_parts_count`, previously it fell back to `file size / max_parts_count`, ReadMe.md now shows the real default `5242880` and the semantics of `s3.chunk_size`, raise it to upload big files as fewer bigger parts instead of `max_parts_count=1` workaround, each multipart upload allocates about `(s3.concurrency + 2) * chunk_size` bytes, `s3.chunk_size` and `azblob.chunk_size` also apply to uploads into object disks during restore, fix [#1142](https://github.com/Altinity/clickhouse-backup/issues/1142)
- `watch --env=KEY=VALUE` and `server --env=KEY=VALUE` no longer lose the `--env` overrides, config reload on every `watch` iteration (also inside `server --watch` and `POST /backup/watch`) read only the config file and the real environment, so e.g. `--env=REMOTE_STORAGE=ftp` turned back into the config file value and backups went to the wrong remote storage, and `server` never applied its `--env` to its own config at all (startup, `POST /restart`, `SIGHUP` and every API handler reload); `--env` is now applied to the process environment once at startup and kept for the whole process lifetime, so `/backup/actions` commands and operations resumed after restart (`api.complete_resumable_after_restart`) inherit the `server --env` too, `--env` passed inside a `/backup/actions` command still wins and is restored after the command; a duplicated `--env` key keeps the last value; `server` now exits on an invalid config (including a bad `--env` value) instead of retrying every 5 seconds forever, only the ClickHouse connection is still awaited; `general.disable_environment_override: true` still ignores `--env`
- `--resume` (and `use_resumable_state: true`) now starts from scratch when the config which defines where the resumable state keys point to changed since the interrupted run: `remote_storage`, the active storage location (`s3` endpoint/bucket/path, `gcs` endpoint/bucket/path, `azblob` endpoint_suffix/account_name/container/path, `cos` url/path, `ftp` address/path, `sftp` address/port/path; `path` is not used by `create`), `object_disk_path`, the customer-provided encryption key (`s3.sse_customer_key`, `gcs.encryption_key`, `azblob.sse_key`, only its digest is stored), `compression_format` for `upload` / `create_remote`, and `restore_database_mapping` / `restore_table_mapping` for `restore` / `restore_remote --streaming`; the state keys are relative to the storage path, so `upload --resume` after changing `s3.path` used to skip every file already uploaded to the old path; tuning concurrency, retries, credentials or `log_level` still keeps the resume; the discarded state is logged as a warning with the changed parameters only; `ResumeOperationsAfterRestart` now passes `--restore-database-mapping` / `--restore-table-mapping` back to the resumed `restore` / `restore_remote --streaming`. **Upgrade note**: resumable states written by previous versions have no config fingerprint and are discarded on the first `--resume` after upgrading, so an interrupted operation restarts from scratch once, fix [#1010](https://github.com/Altinity/clickhouse-backup/issues/1010)
- `watch` no longer treats a failed `backups_to_keep_remote` / `backups_to_keep_local` retention or `--delete-source` after a completely uploaded backup as a failed upload: the new backup becomes the base of the next increment (previously the next increment was diffed from a stale base) and the failure is not counted towards `too many errors ... abort watching`, so a permanently failing post-upload step no longer stops `watch`, it is reported only by the error log, `/backup/status`, `system.backup_actions` and the callback, with `api.enable_metrics` the `failed_create_remotes` counter keeps growing and `last_create_remote_status` stays `0` while new backups are uploaded; all post-upload steps now run even when a previous one failed and their errors are reported together; with `--schedule` the `full_type: rebase` and `delete_previous_cycle` steps also proceed, a failed rebase is reported together with the post-upload error and the backup is not used as the base; `use_embedded_backup_restore_cluster` initiator waits for the worker nodes before the backup is used as the base, a post-upload failure on a worker node is still counted as a failed upload; `create_remote --streaming` no longer reports such a complete backup as partial; one-shot `create_remote` and `upload` still exit with a non-zero code, fix [#1535](https://github.com/Altinity/clickhouse-backup/issues/1535)
- `restore --schema --rm` without `restore_schema_on_cluster` on a replica of `ENGINE=Replicated` database, when the database schema was already restored from another replica (ACM restore sequence and `How to back up / restore a sharded cluster` in Examples.md), no longer fails with `code: 529 ... Cannot enqueue query on this replica, because it has replication lag`, `code: 36 ... It's not allowed to specify explicit zookeeper_path and replica_name` or `Table ... already exists`: local `DROP DATABASE` of a Replicated database is skipped (it removed only the current replica, which then recovered from the database DDL log concurrently with the following DROP/CREATE TABLE, tables are still dropped and their DROP TABLE is replicated), `SYSTEM SYNC DATABASE REPLICA` is executed before and after dropping tables (ClickHouse 22.5+), and `{uuid}` macro of `Replicated*MergeTree` path is no longer replaced with the backup table UUID and the replication path is no longer rebound to `default_replica_path` inside a Replicated database, fix [#1611](https://github.com/Altinity/clickhouse-backup/issues/1611)
- backup and restore of parts on Azure object disks (`azure_blob_storage`) now accept every disk configuration which clickhouse-server accepts, any Azure disk in the config which didn't match `<storage_account_url>` + `<account_name>` + `<account_key>` failed every backup with parts on any object disk: a disk without `<account_key>` (`<use_workload_identity>true</use_workload_identity>` or a managed identity) is accessed with `DefaultAzureCredential`, the same way as `azblob.use_managed_identity: true`, `<connection_string>` (account key, SAS, `BlobEndpoint` or `EndpointSuffix`), `<endpoint>` with `<endpoint_contains_account_name>` and `<endpoint_subpath>`, `<container>` and `<account_name>` taken from the URL are supported, fix [#1604](https://github.com/Altinity/clickhouse-backup/issues/1604)
- `delete local|remote` and `backups_to_keep_remote` retention of backups created with `use_embedded_backup_restore: true` and `embedded_backup_disk` on an object disk (`s3`, `azure_blob_storage`) now delete the native BACKUP objects once both the local and the remote copy are gone: `delete remote` never detected the backup as embedded (the cleanup ran over `object_disk_path` and removed nothing), files of the native backup named `*.json` (e.g. `serialization.json`) were skipped, `tar`/`gzip` data archives, `access`, `configs` and `named_collections` were parsed as object pointers and failed the cleanup; note `delete remote` now removes the objects even when another host still keeps a downloaded local copy of the same backup, the same way `delete local` already did, contributed by @cryptoque, fix [#1590](https://github.com/Altinity/clickhouse-backup/pull/1590)
- `list` and `tables` text output is now written to stdout as a single write, so a log line on stderr can no longer land in the middle of a backup row when both streams are merged (`docker exec`, `2>&1`), the same fix `json` / `yaml` / `csv` / `tsv` formats got in v2.8.1
- `restore` / `restore_remote` with `--restore-database-mapping` / `--restore-table-mapping` of tables on object disks (`s3`, `azure_blob_storage`, including `cache` and `encrypted` wrappers) no longer leaves the restored copy sharing object storage keys with the source table, so `DROP TABLE|DATABASE ... SYNC` of the copy no longer deletes the objects of the source (`Code: 499 ... The specified key does not exist (S3_ERROR)` on the source afterwards): the key rewrite was skipped when the disk endpoint key prefix contained the backup name (e.g. backup `regression` on the disk `https://s3/bucket/regression-test/live/`), and the metadata files were linked into `detached` / the table directory before the keys were rewritten, so an interrupted restore left the copy pointing to the source keys; the rewritten key now also carries a hash of the destination table (`<dir>_<backup_name>_<crc32(db.table)>/<object>`), so several copies of one backup restored next to each other never share objects, the source key of the copy is always derived from the backup, so the same local backup can be restored several times, and metadata files are written via temp file + rename, so a repeated restore never modifies the parts of an already restored table through their shared hardlink, fix [#1568](https://github.com/Altinity/clickhouse-backup/issues/1568)
- `upload --resume` no longer writes an incomplete `manifest.bolt.gz`: files of parts, archives and table metadata which the resumable state marks as already processed were skipped without being recorded in the manifest, so the manifest of a resumed upload listed only the files of the last attempt, overwrote the fuller one and `download` / `restore_remote` fell back to a `Walk` (ListObjectsV2) per skipped part. Skipped files are now recorded from the local backup without any extra remote listing; with `--delete-source` (`create_remote`) the local part files are already removed, so parts skipped on resume stay out of the manifest and still use the `Walk` fallback, fix [#1569](https://github.com/Altinity/clickhouse-backup/issues/1569)
- SFTP `upload` of compressed archives (`compression_format` other than `none`) now keeps `sftp.concurrency` writes in flight per file, previously the archive stream from the compressor has no known size, so every 32KiB write waited for the previous one (about 8MB/s per file at 4ms RTT), fix [#1607](https://github.com/Altinity/clickhouse-backup/issues/1607)
- SFTP `download` with `download_max_bytes_per_second` now keeps concurrent reads per file, the rate limiter wrapper hid `WriteTo` of the SFTP file, so every 32KiB read waited for the previous one and the download stayed at about 75% of the limit, fix [#1607](https://github.com/Altinity/clickhouse-backup/issues/1607)
- GCS ranged download (`gcs.ranged_download_concurrency`) with `download_max_bytes_per_second` now reaches the limit instead of about 80% of it, the limit is applied to each range request on the wire instead of the in-order consumer, which waited idle until the first chunks arrived and never made up the lost time, fix [#1607](https://github.com/Altinity/clickhouse-backup/issues/1607)
- change default `gcs.ranged_download_min_size` from 256MiB to 64MiB, with `gcs.ranged_download_concurrency` enabled archives of 64-256MiB, typical for big parts, were downloaded by a single stream and stayed the tail of the download, fix [#1607](https://github.com/Altinity/clickhouse-backup/issues/1607)
- GCS with `force_http: true` or `disable_http2: true` no longer opens a new TCP connection for most requests, the HTTP/1.1 transport kept only 1 (64 with `disable_http2`) idle connection, so a download with many concurrent transfers left closed connections in TIME_WAIT, exhausted the ephemeral port range and failed with `connect: cannot assign requested address`, fix [#1607](https://github.com/Altinity/clickhouse-backup/issues/1607)
- security: `download` / `restore_remote` extraction of compressed archives rejects entries whose path escapes the target directory (`../`, tar-slip, CWE-22) and non-regular entries (symlinks, hardlinks), previously an archive planted in remote storage could write arbitrary files on the ClickHouse host, thanks @tpq2030
- S3 `NoSuchUpload` is no longer classified as a permanently missing object, so the upload retries with a new multipart upload instead of aborting, `NoSuchKey` and `allow_missing_files_on_download` behave as before, thanks @sanasol, fix [#1579](https://github.com/Altinity/clickhouse-backup/issues/1579)
- `create_remote` and `upload --delete-source` on CIFS/SMB mounts (Azure Files) no longer fail with `directory not empty` when local retention (`backups_to_keep_local: -1`) removes the just uploaded backup, the resumable `<command>.state2` file is now closed before retention, previously it was still open and CIFS deferred its deletion, `GetLocalBackups` also closes the `backup` directory handle when `Readdirnames` fails, fix [#1599](https://github.com/Altinity/clickhouse-backup/issues/1599)
- ClickHouse connection retries no longer leak connection pools, the pool whose `Ping` failed (wrong password, failed native handshake) is closed before the next retry or before returning the error, previously every retry left its drain goroutine and ticker running, thanks @assimelha
- GCS with `gcs.encryption_key` falls back to reading not encrypted objects again, GCS returns the reason `resourceNotEncryptedWithCustomerEncryptionKey` in lowerCamelCase and the check compared it case-sensitively with the UpperCamelCase spelling, so these requests failed
- `clean --all` keeps `shadow/increment.txt`, previously it was removed with the rest of `shadow/` and concurrent FREEZE queries which recreate it could leave it empty, after that every FREEZE failed with `code: 32, message: File /var/lib/clickhouse/shadow/increment.txt is empty`
- cleanup of shadow directories recorded in `freezes.tmp` uses `ALTER TABLE ... UNFREEZE WITH NAME` when the table is known and `SYSTEM UNFREEZE WITH NAME` only for dropped tables, previously `SYSTEM UNFREEZE` was always used on 22.6+ and failed with `code: 344, message: Support for SYSTEM UNFREEZE query is disabled` when the `enable_system_unfreeze` server setting is not enabled
- `create` interrupted by SIGINT / SIGTERM removes its partial local backup again, the cleanup used the already canceled context and failed with `context canceled`, leaving the backup directory behind

# v2.8.1
NEW FEATURES
- add `clickhouse.drop_replica_if_exists` (env `CLICKHOUSE_DROP_REPLICA_IF_EXISTS`, CLI `--drop-replica-if-exists` for `restore`/`restore_remote`, also accepted as the `drop_replica_if_exists` query argument by `POST /backup/restore` and `POST /backup/restore_remote`) — when the replica entry `<replica_path>/replicas/<replica_name>` of a restored `Replicated*MergeTree` still exists in ZooKeeper but no local table uses that path, execute `SYSTEM DROP REPLICA '<replica_name>' FROM ZKPATH '<replica_path>'` and restore the table with the ORIGINAL replication path from the backup, instead of the default behavior which silently rebinds the table to `clickhouse.default_replica_path` / `clickhouse.default_replica_name`; requires ClickHouse 20.4+, the restore fails when the drop is impossible (older server, or a local table still occupies the path), the statement is executed without `ON CLUSTER` because the path and replica name are resolved with the macros of the current node; MUST stay `false` during a concurrent multi-replica restore, fix [#1162](https://github.com/Altinity/clickhouse-backup/issues/1162)
- add `--streaming` flag to `create_remote`, `restore_remote` and `watch`, `--watch-streaming` flag to `server` and the `streaming` query argument to `POST /backup/create_remote`, `POST /backup/restore_remote` and `POST /backup/watch` — process the backup table by table: `create_remote --streaming` runs freeze -> upload -> remove local copy per table, `restore_remote --streaming` runs download -> attach -> remove local copy per table, so only the tables in flight occupy local disk space and backups bigger than the free local space can be uploaded or restored; the local backup is not kept afterwards; interrupted runs are continued with `--resume` via the dedicated `create_upload_streaming.state2` / `download_restore_streaming.state2` state files (add these command names to `api.complete_resumable_after_restart_commands` to resume them after an API server restart); not available with `use_embedded_backup_restore: true` or `remote_storage: custom`, fix [#780](https://github.com/Altinity/clickhouse-backup/issues/780)
- add `restore_cloud` command and `POST /backup/restore_cloud` REST API endpoint — restore a ClickHouse Cloud native S3 backup (created via external backup / Bring Your Own Backup) onto self-managed ClickHouse: reads the `.backup` manifest directly from S3 (including `data_file_name_generator: Checksum` blob layout), rewrites `ENGINE = Shared` databases to `Atomic` and `Shared*MergeTree` tables to the matching `Replicated*MergeTree` (adding `--replicated-zk-path`/`--replicated-replica` arguments when Cloud DDL has none), applies the DDL and runs `RESTORE TABLE ... FROM S3(...)` / `AzureBlobStorage(...)` with `allow_different_database_def=1, allow_different_table_def=1`; source storage is S3-compatible (AWS, GCS over `s3->endpoint: https://storage.googleapis.com` with HMAC keys, MinIO) or AzureBlobStorage (when `--container` / `--azblob-restore-url` is passed or `general->remote_storage: azblob`); supports `--tables` filter, `--base-prefix` for incremental backups, `--s3-restore-url` / `--azblob-restore-url` overrides, `--skip-empty-tables`, `--continue-on-error`, `--drop`, `--parallel` and `--dry-run`; note: backups containing `Packed` parts (`data.packed`) require ClickHouse 26.8+ on the target server, fix [#1508](https://github.com/Altinity/clickhouse-backup/issues/1508)
- add `--dry-run` flag to `create`, `create_remote`, `upload`, `download`, `restore`, `restore_remote`, `delete` commands and the `dry-run` (`dry_run`) query argument to the matching REST API endpoints — instead of performing the operation, report the number of tables, parts and the data size (split into local-disk and object-disk bytes, human readable in the log) which would be processed, honoring `--tables`, `--partitions`, `--diff-from`/`--diff-from-remote`, `--schema` and the other filters; `create --dry-run` additionally forecasts the disk space the backup hardlinks will occupy over time (bytes held in parts younger than 1/7/30 days approximate what background merges will rewrite within that horizon, up to the full local data size in the worst case) and `delete --dry-run` reports the dependent incremental backups; API dry-run requests execute synchronously, are allowed even when another operation is in progress regardless of `api.allow_parallel`, and return the report as JSON in the response body; every dry-run also fills the new `result` field of its status row, so the report is visible via `GET /backup/status`, `GET /backup/actions` and the `system.backup_actions` table (which gained a `result String` column, manually created tables need it added or `input_format_skip_unknown_fields=1`); estimation limits: `create` doesn't subtract `--diff-from-remote` increments, `create_remote`/`upload` can't know the compressed size before compression, parts of backups made by versions older than 2.7.0 have no per-part sizes and are counted in `unknown_size_parts`, fix [#1012](https://github.com/Altinity/clickhouse-backup/issues/1012)
- add `general.callback_url` (env `CALLBACK_URL`) and `general.callback_timeout` (env `CALLBACK_TIMEOUT`, default `5s`) — HTTP POST completion notification for API, one-shot CLI commands, and each `watch` iteration; API `?callback=` overrides the global URL when non-empty; the payload keeps the existing `status`/`error`/`operation_id` fields and adds `command` and `duration`; `status` is now also `cancel` when the operation was killed via `/backup/kill`; callbacks are sent asynchronously, failures are logged and never change the backup result; one-shot CLI commands and `watch` iterations are now registered in `/backup/status` like API operations, fix [#1481](https://github.com/Altinity/clickhouse-backup/issues/1481)
- add `general.status_history_size` (env `STATUS_HISTORY_SIZE`, default `1000`) — upper bound on how many finished operations are kept in the in-memory status list exposed by `/backup/status` and `system.backup_actions`; needed because `watch` now records one operation per iteration, so the history would otherwise grow for as long as the process lives; operations still running are never dropped, whatever their age
- `delete local|remote <backup_name>` and `POST /backup/delete/{where}/{name}` now refuse to delete a backup which other backups require via `required_backup` and report the dependent backup names, instead of silently breaking the incremental backups chain (the breakage surfaced only later, when a descendant was downloaded or restored, and for object disks the descendant `required` parts blobs were deleted together with the parent); pass `--force` (`force=1` for the API) to get the old behavior, or set `general.rebase_during_delete: true` (env `REBASE_DURING_DELETE`, default `false`) to rebase every dependent increment first (same as the `rebase` command) so the chain stays restorable — rebase copies the deleted backup parts into its dependents, so deletion time grows with the copied data size and a rebase failure aborts the delete. `backups_to_keep_local`/`backups_to_keep_remote` retention is not affected, fix [#1493](https://github.com/Altinity/clickhouse-backup/issues/1493)
- `restore --rbac` now converts RBAC objects between `local_directory` and `replicated` user directories, when the target server has only one of the two shapes: a Keeper dump from the backup is written as `<access_control_path>/<uuid>.sql` files when the target has no `replicated` user directory, and backup `*.sql` files are written to Keeper (`<zookeeper_path>/uuid/<uuid>` plus the `<zookeeper_path>/<type char>/<name>` index znode) when the target has no `local_directory` user directory; previously the half which had no matching storage was silently lost while the restore still reported success; restoring a backup with RBAC objects onto a server which has neither user directory now fails explicitly, fix [#881](https://github.com/Altinity/clickhouse-backup/issues/881)

IMPROVEMENTS
- support tables which declare their storage inline in the DDL via `SETTINGS disk = disk(...)` instead of a `storage_policy` (ClickHouse 23.2+, tested from 24.8), including nested `cache` and `encrypted` wrappers over an object storage disk; such disks are registered by ClickHouse under a generated `__tmp_internal_<hash>` name (or under `name = '...'`) and are absent from `preprocessed_configs/config.xml`, so `create`/`upload`/`download`/`restore` used to fail with `__tmp_internal_... is not present in object_disk.DisksCredentials`; object storage credentials are now taken from the table DDL and the target disk is resolved again after the schema is restored, so the generated name may differ between the source and the target server. Note that the DDL stored in the backup metadata contains the `secret_access_key` in plain text, same as for `S3`/`MySQL` engine tables ([#640](https://github.com/Altinity/clickhouse-backup/issues/640)), and that `clickhouse-backup` needs to run on the ClickHouse host (to read `/var/lib/clickhouse/metadata/<db>/<table>.sql`) or the server needs `display_secrets_in_show_and_select=1`, because `SHOW CREATE TABLE` masks `disk(...)` arguments as `'[HIDDEN]'`, fix [#943](https://github.com/Altinity/clickhouse-backup/issues/943)
- fail fast instead of burning the whole `retries_on_failure` x `retries_duration` backoff budget per file when a remote object is permanently missing (S3 `NoSuchKey`/404, GCS 404, Azure `BlobNotFound`, FTP/SFTP not-found) during `download`, `restore_remote` and other retried remote operations; add `general.allow_missing_files_on_download` (env `ALLOW_MISSING_FILES_ON_DOWNLOAD`, default `false`), `--allow-missing-files` CLI flag for `download`/`restore_remote` and the `allow_missing_files` query argument for `POST /backup/download` and `POST /backup/restore_remote` — salvage mode which skips data parts missing on remote storage with an `error`-level log and a final summary, drops them from local table metadata and lets the intact tables/parts of a partially corrupted backup be restored, metadata files are never skipped, fix [#1456](https://github.com/Altinity/clickhouse-backup/issues/1456)
- add `s3.delete_batch_fallback_to_single` (env `S3_DELETE_BATCH_FALLBACK_TO_SINGLE`, default `true`) and `s3.delete_batch_min_size` (env `S3_DELETE_BATCH_MIN_SIZE`, default `0`) — when a whole `DeleteObjects` batch fails (some S3-compatible gateways such as DigitalOcean Spaces / Ceph RGW reset the response stream when the batch contains large objects, so retrying the same batch never succeeds and blocks retention and the `watch` loop), the batch is split in halves down to `delete_batch_min_size` and finally its objects are deleted one by one with `DeleteObject`, `s3.delete_concurrency` in parallel; `general.delete_batch_size` is now validated (1..1000 for `s3`), fix [#1532](https://github.com/Altinity/clickhouse-backup/issues/1532)
- `download --hardlink-exists-files` no longer does per-part filesystem and ClickHouse lookups, which dominated the download time on servers holding many local backups or many parts. Two changes: the shadow directories of the local backups are now indexed once per `download` run from their table metadata, so finding a hardlink candidate for a backup carrying legacy CRC64 `checksums` costs one map lookup plus one `stat` instead of a `filepath.Glob` over `<disk>/backup/*/shadow/...` (which ran twice per part, once for the free space check and once for the download itself); and the `hash_of_all_files` lookup in `system.parts` is now read once per table in chunks of 1000 hashes instead of one `SELECT` per part. Both paths keep their previous results: an indexed candidate is still verified by the CRC64 of its `checksums.txt` before being hardlinked, a local backup which can't be indexed (broken backup, unreadable metadata) marks the index incomplete and restores the old glob, and a `system.parts` candidate which a merge removed after the snapshot was taken is detected before hardlinking and re-resolved by a single live query for that part, fix [#1457](https://github.com/Altinity/clickhouse-backup/issues/1457)

BUG FIXES
- FTP: `MkdirAll` now treats an already existing directory as success and remembers it in its directory cache, instead of logging `MkdirAll MakeDir(...) return error: 550 "...: File exists"` and re-issuing `MKD` for the same directories for every single uploaded object (hundreds of serialized round-trips per `create`/`upload` of an object disk backup); a `MakeDir` failure for any other reason is no longer swallowed, it now fails the upload with the real error instead of letting `STOR` fail later with a confusing `550 ... No such file or directory`. A failed `STOR` also drops the cached directories of its path and is no longer classified as a permanently missing object, so it is retried (re-reading the source object) instead of aborting the whole backup on the first transient FTP error, fix the `TestFTP` CI failure of [#1559](https://github.com/Altinity/clickhouse-backup/pull/1559)
- `download` / `restore_remote` of an incremental backup no longer fail with `<part> not found on <required_backup> and all required backups sequence` when the local copy of an intermediate backup of the chain lists only a subset of its parts; the local `backup/<name>/metadata/<db>/<table>.json` of a required backup could have been narrowed by an earlier `download --partitions=...`, by `allow_missing_files_on_download` or by disk rebalancing, but it was trusted as the description of which backup of the chain physically holds a part, so the resolution stopped at that backup instead of recursing to its own required backup; the required backup table metadata is now always read unfiltered from remote storage and the local file is neither read nor overwritten, fix [#1045](https://github.com/Altinity/clickhouse-backup/issues/1045)
- `download` of an incremental backup no longer fails with `filepath.Walk: Link in walk: link ...: file exists` when a local backup already holds a copy of a required part from an earlier download: the required backup that copy was hardlinked from can be removed by the partial-required-backup cleanup and downloaded again later, which leaves the local copy pointing at the old inode; the freshly downloaded copy is now hardlinked over the leftover instead of aborting the download. A resumed download which already recorded that part in `download.state2` still skips the re-download and keeps the leftover as it is, fix [#1045](https://github.com/Altinity/clickhouse-backup/issues/1045)
- `restore --rbac` / `restore --rbac-only` no longer fails with `zk: node already exists` or `zk: version conflict` when several replicas which share a `replicated` user directory restore the same backup at the same time (typical when `restore_remote --rbac` is fired via the REST API on every node of a cluster) — the Keeper writer used a non-atomic get-then-create/set and treated a concurrent writer of a byte identical znode as an error, znodes are now written with an unconditional set-or-create and `dropExistsRBAC` tolerates znodes already removed by another replica, so every replica exits successfully and the final RBAC state is the same everywhere; `rbac_conflict_resolution: fail` still fails on the second replica by design, and for replicated-only clusters set `clickhouse: restart_command: "sql:SYSTEM RELOAD USERS"` so the concurrent restores don't restart every replica at once, fix [#1048](https://github.com/Altinity/clickhouse-backup/issues/1048)
- `create` no longer leaves `shadow/<uuid>` orphans forever when the process is killed (OOM, SIGKILL, pod eviction) between `FREEZE` and `UNFREEZE`: every `FREEZE ... WITH NAME <uuid>` is now recorded in `<backup_name>/freezes.tmp` (bbolt) until the table is unfrozen, and `clean`, `delete local`, `clean_local_broken` and the local retention unfreeze the recorded shadow of backups which are not processed by a live `clickhouse-backup` process (pid file or `freezes.tmp` lock) via `SYSTEM UNFREEZE WITH NAME` (22.6+), `ALTER TABLE ... UNFREEZE WITH NAME` (21.4+) or direct removal; `clean` is safe by default now and no longer wipes the whole `shadow/` (which destroyed the data of a concurrent `create` and manual `FREEZE`), `clean --older-than=24h` additionally removes unrecorded `shadow/*` directories not modified for that long (orphans of previous versions), `clean --all` keeps the old wipe-everything behavior, `clean --dry-run` only logs; the cleanup waits until the `FREEZE` queries of the interrupted command left `system.processes` and re-checks that `shadow/<uuid>` stays removed, otherwise the server recreated it right after the removal; `POST /backup/clean` accepts `older_than`, `all` and `dry_run` query parameters and `clean --older-than=24h --all --dry-run` works via `POST /backup/actions`, fix [#1563](https://github.com/Altinity/clickhouse-backup/issues/1563)
- `server` no longer subscribes `SIGINT` to the `SIGHUP` reload channel, so Ctrl+C stops the server directly instead of sometimes reloading the config and canceling all commands twice before stopping
- `SIGINT`/`SIGTERM` now also stop a command waiting in the infinite ClickHouse reconnect loop (added for [#857](https://github.com/Altinity/clickhouse-backup/issues/857)): the reconnect gives up as soon as the process is asked to terminate instead of retrying every 5 seconds forever, so `kill` and `timeout` no longer hang on an unreachable or incompatible server
- one-shot CLI commands handle `SIGINT`/`SIGTERM`: the first signal cancels the running command so `create` unfreezes its shadow and unwinds, the second one exits immediately; previously only `server` and `watch` handled signals and a `kill -TERM clickhouse-backup create` left `shadow/<uuid>` behind, fix [#1563](https://github.com/Altinity/clickhouse-backup/issues/1563)
- `restore` no longer hardlinks `default` disk parts into an object disk metadata tree (`ATTACH PART` then failed with `code: 27 ... Cannot parse input: expected '\n' before: 'checksums format version: 4'`) when clickhouse-server is started with a relative `<path>./</path>` (ClickHouse 25.x and older report relative paths in `system.disks.path` and `system.tables.data_paths`, 26.8 canonicalizes them). Such relative disk paths are now resolved against `clickhouse.disk_mapping["default"]`, which is the clickhouse-server working directory, and `system.tables.data_paths` get exactly the same substitution, so a data path always matches its own disk; when the paths can't be resolved because `disk_mapping` is not set, `create`/`upload`/`download`/`restore` fail up-front with a message naming the relative disks instead of silently corrupting the restore. The same root now also resolves the relative `system.databases.data_path` / `system.tables.metadata_path` (previously a leading `/` was forced onto them, so `preprocessed_configs`, the RBAC access directory and `flags/force_drop_table` were looked up at the filesystem root and `create` failed with `can't parse config.xml from /preprocessed_configs/config.xml`) and a relative `access_control_path`. Additionally a table data path which matches no disk path at all no longer overwrites the `default` disk entry of a data path which really matched it, and a relative `clickhouse.disk_mapping` value is now rejected at config validation instead of silently disabling the resolution, fix [#1121](https://github.com/Altinity/clickhouse-backup/issues/1121)
- `restore` no longer merges data into a leftover `detached/<part>` directory: parts are now hardlinked into a `clickhouse_backup_tmp_<part>` directory and renamed into place, so ClickHouse never observes a half-built part, and a same-named `detached/<part>` left by a previous failed restore or a manual `ALTER TABLE ... DETACH PARTITION` is renamed to `detached/ignored_<part>` (logged at `warn`) on every local disk of the destination table before the restore, because `ATTACH PART` takes the first disk of the storage policy which has such a directory and a stale copy on another disk shadowed the freshly restored one (it failed with `No columns.txt in part` or silently attached stale data); the renamed directory keeps a manually detached part visible in `system.detached_parts` and re-attachable, while `ATTACH PARTITION` skips it; parts on `plain`/`plain_rewritable` object disks are restored on the bucket level and are not covered; `download` of an incremental backup no longer aborts with ``non empty `files` can't find disk`` when the rebalanced disk carries only `required` parts (they are uploaded with the base backup, so they legitimately have no `files` entry in the increment); the error raised when the destination table storage policy does not contain a disk the backup needs now names the table, the part and the disk and points at `SELECT * FROM system.storage_policies` instead of dumping a Go map, fix [#1034](https://github.com/Altinity/clickhouse-backup/issues/1034)
- `upload` / `create_remote` no longer keep the relative paths of every file of a table in memory for the whole upload — `splitFilesByName` walked all parts of the table up front and the resulting list (which also retained the full `.../shadow/<db>/<table>/<disk>/` prefix of every path via `strings.TrimPrefix`) lived until the last part was uploaded, so tables with 1000+ columns and thousands of `Wide` parts (millions of files) drove `clickhouse-backup server` to 4 GB of live heap and 10 GB RSS; with `upload_by_part: true` (default) the files of a part are now listed inside its upload goroutine right before it is archived, so at most `upload_concurrency` part file lists are alive, and parts already recorded in the resumable state skip the directory walk; `upload_by_part: false` still lists all files (it has to split by `max_file_size`) but detaches the relative path from the full path (~3x less memory per file), fix [#1550](https://github.com/Altinity/clickhouse-backup/issues/1550)
- a zero-byte "folder placeholder" object whose key equals the remote `path` with a trailing slash (created by cloud consoles "Create folder", `aws s3api put-object --key <prefix>/` and similar external tools, never by `clickhouse-backup` itself) was listed as a broken backup with an empty name, and `backups_to_keep_remote` retention (also `clean_remote_broken`) deleted that entry with `path.Join("", ...)` collapsing to the remote path root, wiping every remote backup; `list remote` now skips such nameless entries with a warning and remote deletion refuses an empty backup name, fix [#1524](https://github.com/Altinity/clickhouse-backup/issues/1524)
- `create` on a `plain_rewritable` disk no longer fails with `NoSuchKey` when a `__meta/<token>/prefix.path` object is deleted between the `__meta/` listing and its read (a background merge or a concurrent `DROP` removes directories on the live disk); the vanished token is skipped the same way ClickHouse itself would not see the directory when building its path map at startup, any other read error still fails the backup
- flags placed after positional arguments are no longer silently ignored — `download my_backup --tables db.huge_table` downloaded the whole backup because urfave/cli v1 stops flag parsing at the first positional argument, and the same applied to every command flag after a backup name (`upload x --delete-source`, `restore x --rm`, ...); the CLI migrated from urfave/cli v1 to v3, which parses flags at any position, and global flags (`--config`/`-c`, `--env`) now also work both before and after the command name; v1 behavior is preserved where it matters: comma-containing values of `--partitions`, `--schedule`, `--env` are not split into multiple values (v3 default splitting is disabled), flag names, aliases, defaults and `CLICKHOUSE_BACKUP_CONFIG` stay unchanged, and each in-process API re-entry builds a fresh command tree so parallel API commands can't leak flag values into each other; visible differences: `--help` output renders typed placeholders (`--tables string` instead of `--tables value`), moves global flags into a per-command `GLOBAL OPTIONS:` section, and an explicit `--rebind-replica-path-if-exists=false` no longer overrides `rebind_replica_path_if_exists: true` from the config file, fix [#1459](https://github.com/Altinity/clickhouse-backup/issues/1459)
- `create --schema` and `--rbac-only` / `--configs-only` / `--named-collections-only` backups no longer require remote storage when tables live on an object disk — the remote backup destination was created and connected even though no data is copied, so a local metadata-only backup failed with `storage type 'none' is not supported` when `remote_storage: none`, fix [#1517](https://github.com/Altinity/clickhouse-backup/issues/1517)
- `GET /backup/kill` and `kill` in `POST /backup/actions` now actually cancel commands which were started through `POST /backup/actions` — such commands re-enter the CLI app in process with `--command-id` passed *before* the command name, so the value lands in the application flag set, but every command action read it with `c.Int("command-id")`, which in urfave/cli v1 only looks at the command's own flag set (each command re-declares the application flags via `Flags: append(cliapp.Flags, ...)`, so it saw the `-1` default). The command therefore ran with a fresh background context instead of the one owned by its status row and ignored cancellation; broken since [0a26ee69](https://github.com/Altinity/clickhouse-backup/commit/0a26ee69) (v2.1.0), which moved `command-id` from the commands to the application but kept the `c.Int` lookups
- drop a stale `upload.state2` when `upload --resume` runs for a backup which doesn't exist on remote storage anymore — the resumable state survives a successful upload and is removed only together with the local backup, so `create_remote --resume` + `delete remote` + `upload --resume` skipped every data file and uploaded a backup containing `metadata.json` only, which looked valid in `list remote`; an interrupted upload still leaves the backup folder on remote, so a real resume is not affected, fix [#1492](https://github.com/Altinity/clickhouse-backup/issues/1492)
- `keeper.Connect` (used to back up and restore `user_directories.replicated` RBAC objects and `named_collections_storage` of a `keeper*` type) failed with `/zookeeper/node not exists in .../preprocessed_configs/config.xml` when the `<zookeeper>` section spells its endpoints with any element name other than exactly `node`. ClickHouse itself accepts every child whose name starts with `node` (`<nodes>`, `<node1>`, ...), and the ClickHouse Kubernetes operator renders its `zookeeper: nodes: [...]` YAML config as repeated `<nodes>` elements, so on such clusters `create` with the default `rbac_backup_always: true` / `named_collections_backup_always: true` died via `log.Fatal` on every run and `server --watch` with `watch_is_main_process: true` restarted forever without producing a single backup; the parser now mirrors the server rule and the error messages name the element which was actually found. Keeper digest auth is now also taken from `<zookeeper><identity>`, the element ClickHouse itself reads, in addition to the `<digest>` element this tool looked for before, and the new `clickhouse.keeper_identity` (env `CLICKHOUSE_KEEPER_IDENTITY`) setting supplies it when the server config hides the value from `preprocessed_configs` (`hide_in_preprocessed`, `from_env`, which the ClickHouse Kubernetes operator does) — without it the connection succeeded and every read failed with `zk: not authenticated`

# v2.8.0
NEW FEATURES
- add `rebase` command and `POST /backup/rebase/{name}` API endpoint — copy `required` parts from the `required_backup` chain into a remote incremental backup via server-side `CopyObject` (with streaming fallback) and remove the `required_backup` dependency, so the incremental backup becomes a full one without re-uploading data from the ClickHouse host; per-table parallelism is controlled by `general.rebase_concurrency` (env `REBASE_CONCURRENCY`, default = `download_concurrency`); requires backups made with `upload_by_part: true` and the same `compression_format` across the chain, fix [#1344](https://github.com/Altinity/clickhouse-backup/issues/1344), [#1444](https://github.com/Altinity/clickhouse-backup/issues/1444)
- add `general.rebase_before_remove_old_remote` (env `REBASE_BEFORE_REMOVE_OLD_REMOTE`, default `false`) — makes `backups_to_keep_remote` a strict limit: when deletion of old remote backups is blocked by `required_backup` links from kept backups, the oldest kept increment is rebased first (same as the `rebase` command) so the whole out-of-window chain becomes deletable; rebase failure is not fatal and falls back to the legacy keep-required behavior
- add `--schedule` to `watch` command, `general.watch_schedules` config section (env `WATCH_SCHEDULES`, `;`-separated) and the `schedule` query argument to `POST /backup/watch` — named cron-driven backup chains in `name=<name>,full=<cron>[,increment=<cron>][,full_type=create|rebase][,delete_previous_cycle=true|false]` format (standard 5-field cron, optional leading seconds field, `@every`/`@daily` descriptors), can be specified multiple times, mutually exclusive with `--watch-interval`/`--full-interval`; `name` is added as a prefix to `watch_backup_name_template` to isolate backup chains, `full_type=rebase` creates the scheduled full backup as increment + `rebase` (server-side copy of the previous chain instead of a full re-upload), `delete_previous_cycle=true` deletes all older backups of the chain after a successful full backup, fix [#1354](https://github.com/Altinity/clickhouse-backup/issues/1354)
- add `--list-parts` and `--partitions` (`--list-partitions`) flags to `tables` command — additionally list every physical part (name, `partition_id`, size) or the distinct partitions (`partition_id`, `partition`, parts count, size) for each table; against the live server the data comes from `system.parts`, against `--local-backup`/`--remote-backup` part names come from backup metadata (`partition_id` derived from the part name), fix [#959](https://github.com/Altinity/clickhouse-backup/issues/959), [#1333](https://github.com/Altinity/clickhouse-backup/issues/1333)
- add `--rbac`, `--configs`, `--named-collections` flags to `server --watch` — the server command never passed them through, so watch mode backed up only data even though the standalone `watch` command and the REST API endpoints already supported them, fix [#955](https://github.com/Altinity/clickhouse-backup/issues/955)
- add `rebalance` command and `POST /backup/rebalance/{name}` API endpoint (with `--tables` and `--dry-run` support) — move data parts inside a local backup between disks: hardlink from the live part when `system.parts` shows it on another disk; parts absent from `system.parts` are copied to the storage-policy disk of the same type with the most free space (`unreserved_space - keep_free_space` from `system.disks`), parts on a disk which is absent or left the policy always move; parts on object disks are skipped, fix [#1024](https://github.com/Altinity/clickhouse-backup/issues/1024)
- add `gcs.allow_multipart_upload` (env `GCS_ALLOW_MULTIPART_UPLOAD`, default `false`, experimental) with `gcs.upload_concurrency` and `gcs.multipart_upload_min_size` (default 1GB) — files bigger than `multipart_upload_min_size` upload to GCS as multiple parallel parts (part size is `chunk_size`) via gRPC client and compose into the final object; not compatible with `endpoint`, `force_http`, `encryption_key`, fix [#1028](https://github.com/Altinity/clickhouse-backup/issues/1028)
- add `gcs.allow_multipart_download` (env `GCS_ALLOW_MULTIPART_DOWNLOAD`, default `false`) with `gcs.download_concurrency` — download each file as parallel range reads (part size is `chunk_size`) into a temporary file, mirrors `s3.allow_multipart_download`, fix [#1028](https://github.com/Altinity/clickhouse-backup/issues/1028)
- add `general.disable_environment_override` (settable ONLY in the config file, no environment variable name on purpose, default `false`) — when `true`, config values come only from the config file: all environment variables and the `--env` CLI flag are ignored during config loading; protects against accidental overrides such as Kubernetes service-discovery variables, fix [#1079](https://github.com/Altinity/clickhouse-backup/issues/1079)

IMPROVEMENTS
- write a gzip-compressed bbolt file manifest `manifest.bolt.gz` during `upload` and read it during `download`/`restore` to eliminate the per-part `Walk` (`ListObjectsV2` and analogs) calls to remote storage that dominated restore time on backups with many parts; memory stays bounded even with millions of files (batched writes on upload, mmap-backed prefix seek on read), with graceful fallback to `Walk` when the manifest is missing or unreadable, and manifest failures are non-fatal for the backup, fix [#1375](https://github.com/Altinity/clickhouse-backup/issues/1375), [#1380](https://github.com/Altinity/clickhouse-backup/issues/1380)
- store per-part `size` in table metadata during `create` and check the required free disk space right after table metadata download, before downloading any data — the check respects `--tables`/`--partitions`, resolves sizes of `required` parts through the required-backup chain, and when `--hardlink-exists-files` is used doesn't count parts which can be hardlinked from existing local parts (matched by `hash_of_all_files` via `system.parts` or by CRC64 of `checksums.txt`), fix [#1268](https://github.com/Altinity/clickhouse-backup/issues/1268)
- fail fast on canceled context in the retrier — SIGTERM / `POST /backup/kill` no longer trigger a useless extra retry attempt with a misleading `Will wait and retry` warning per goroutine; during API server shutdown log which in-flight command and `cancel_operation_timeout` the server is waiting for instead of blocking silently

BUG FIXES
- fix silent truncation of compressed backup uploads to S3 when `s3.check_sum_algorithm: CRC32` (Object Lock buckets): the multipart upload stopped at the declared size (sum of raw file sizes), dropping the tar headers/padding/trailer tail of the archive; the stream is now consumed until EOF, fix [#1471](https://github.com/Altinity/clickhouse-backup/issues/1471)
- fix `rbac_conflict_resolution: ignore` during `restore --rbac` — RBAC objects from the backup that already exist on the server are now really ignored: their `access/*.sql` files are not copied over the live ones and the correlated replicated `uuid` znodes and name-to-uuid mappings are not restored into Keeper, fix [#1013](https://github.com/Altinity/clickhouse-backup/issues/1013)

# v2.7.4

NEW FEATURES
- add `clickhouse.parts_columns_max_bytes_before_external_group_by` (env `CLICKHOUSE_PARTS_COLUMNS_MAX_BYTES_BEFORE_EXTERNAL_GROUP_BY`, default `100000000`) and `clickhouse.parts_columns_max_memory_usage` (env `CLICKHOUSE_PARTS_COLUMNS_MAX_MEMORY_USAGE`, default `200000000`) — make the memory caps injected into the `system.parts_columns` check query configurable instead of hardcoded, `0` means don't inject the corresponding setting (pre-2.7.2 behavior), fix [#1420](https://github.com/Altinity/clickhouse-backup/issues/1420)

BUG FIXES
- fix `--restore-database-mapping`/`--restore-table-mapping` losing unrelated comma-separated `--tables` pattern items, or applying the mapping to the wrong item when the same source database/table name was repeated across items — each comma-separated pattern item is now matched and substituted independently, fix [#1421](https://github.com/Altinity/clickhouse-backup/issues/1421)

# v2.7.3

NEW FEATURES
- add `general.max_broken_part_ratio` (env `MAX_BROKEN_PART_RATIO`, default `0`) — when >0, `create`/`create_remote` skips broken data parts instead of aborting the whole backup as long as the broken/total part ratio stays at or below the configured fraction; skipped parts are logged as warnings and the backup is marked successful but partial; `0` preserves the legacy any-broken-part-fails behavior, fix [#1418](https://github.com/Altinity/clickhouse-backup/issues/1418)
- add `clickhouse.rebind_replica_path_if_exists` (env `CLICKHOUSE_REBIND_REPLICA_PATH_IF_EXISTS`, CLI `--rebind-replica-path-if-exists`, also accepted by the REST API `POST /backup/restore` endpoint) — opt-in rebind of the replicated table ZK path to `default_replica_path` during `restore` when the resolved path already has leftover children but no local table uses it (async-stale state after DROP); MUST stay `false` during a concurrent multi-replica restore to avoid split-brain, fix [#849](https://github.com/Altinity/clickhouse-backup/issues/849)
- add `gcs.disable_http2` (env `GCS_DISABLE_HTTP2`) — force HTTP/1.1 for the GCS client to avoid single-TCP-connection HTTP/2 multiplexing becoming the bottleneck for high-throughput parallel downloads, fix [#1437](https://github.com/Altinity/clickhouse-backup/pull/1437)

IMPROVEMENTS
- switch the S3 client retry mode from `aws.RetryModeStandard` to `aws.RetryModeAdaptive`, so upload/download retries back off with a client-side rate limiter under throttling (`SlowDown`/503) instead of a fixed token bucket
- support tables with `ENGINE=Alias` during `restore` — strip the explicit column list (Alias inherits columns from the target table) and add `allow_experimental_alias_table_engine=1` for ClickHouse 25.11+, fix [#1426](https://github.com/Altinity/clickhouse-backup/issues/1426)
- skip tables from databases with engine `DataLakeCatalog` (read-only external catalogs) during backup, in addition to `MySQL`/`PostgreSQL`/`MaterializedPostgreSQL`, fix [#1417](https://github.com/Altinity/clickhouse-backup/issues/1417)
- speed up `create` on servers with many tables: batch the in-progress `system.mutations` lookup instead of issuing one query per table (O(N^2) -> O(N)), fix [#1431](https://github.com/Altinity/clickhouse-backup/pull/1431)
- speed up `restore`/`download` table list resolution: eliminate the O(N^2) linear duplicate scan in `getTableListByPatternLocal`/`getTableListByPatternRemote` via a shared O(1) dedup keyed on `metadata.TableTitle`, fix [#1430](https://github.com/Altinity/clickhouse-backup/pull/1430)
- extend TestFlows FIPS 140-3 test coverage: dedicated test steps, stronger `--fips-info`/version-output and TLS-handshake assertions, updated requirements documentation, fix [#1443](https://github.com/Altinity/clickhouse-backup/pull/1443)

BUG FIXES
- restore the default `general.compression_use_multi_thread` to `true`: [#1378](https://github.com/Altinity/clickhouse-backup/issues/1378) defaulted it to `false`, which silently dropped gzip/zstd compression from multi-threaded (pre-1378 gzip always used `pgzip`) to single-threaded and caused ~30% slower upload throughput for backups dominated by one large table (where `upload_concurrency` provides no per-stream parallelism); the option is now silently ignored instead of failing config validation for formats other than gzip/zstd
- fix v2.7.1 regression where `restore --schema` on a second replica rebound the ZK replica path even while the first replica was active and healthy — a foreign/renamed local table occupying the resolved ZK path is still detected automatically via `system.replicas` and rebound to `default_replica_path`, but a non-empty ZK path without a local table now defaults to the HA-safe join and requires the new opt-in `rebind_replica_path_if_exists`, fix [#1428](https://github.com/Altinity/clickhouse-backup/issues/1428)
- fix inconsistent `--rbac` behavior: `restore --rbac` no longer returns an error when the backup contains no RBAC `access` directory, matching the `download --rbac` behavior, fix [#1432](https://github.com/Altinity/clickhouse-backup/issues/1432)
- inject `ON CLUSTER` for `LIVE VIEW` and `WINDOW VIEW` restored with explicit column lists when `restore_schema_on_cluster` is set — `enrichQueryWithOnCluster` missed these statements and the views were created only on the local replica, fix [#1433](https://github.com/Altinity/clickhouse-backup/pull/1433)
- mask sensitive values (passwords, storage credentials, encryption keys) when logging `--env` config overrides, and in the API server action logs and `/backup/status` output, fix [#1441](https://github.com/Altinity/clickhouse-backup/pull/1441)

# v2.7.2

IMPROVEMENTS
- include the data part file path and source object key (`fPath`, `srcKey`) in `object_disk` `CopyObject`/`CopyObjectStreaming` error messages during `create` and `restore`, so broken `object_disk` data (keys missing on remote storage) points to the exact failing file instead of just the shadow/table name
- document GCS Workload Identity authentication for the `gcs` remote storage in `Examples.md`

BUG FIXES
- fix `clickhouse.skip_table_engines` (env `CLICKHOUSE_SKIP_TABLE_ENGINES`) silently keeping some matching tables: the in-place slice removal advanced the cursor past the next element, so adjacent tables sharing a skipped engine were not all skipped; iterate in reverse so every match is dropped, fix [#1416](https://github.com/Altinity/clickhouse-backup/issues/1416)
- ensure `/backup/kill` (and context cancellation in general) promptly aborts an in-flight `download`/`restore` even when a read is stalled on a slow/half-open network or disk backpressure — the source reader is now force-closed on cancellation so blocked `Read` calls in `DownloadCompressedStream`/`DownloadPath`, the Azure `CopyObject` poll backoff, and `object_disk.CopyObjectStreaming` return instead of running to completion, and the resumable `.pid` file is removed, fix [#1365](https://github.com/Altinity/clickhouse-backup/issues/1365)

# v2.7.1

NEW FEATURES
- add `--fips-info` app-level flag — prints binary name, version, git commit, build date, Go version, and the FIPS module build/runtime state (`GOFIPS140` build setting, `GODEBUG fips140` default/runtime) then exits, without requiring a Go toolchain, fix [#1402](https://github.com/Altinity/clickhouse-backup/issues/1402)
- add Azure AD Workload Identity support for `azblob` — when `AZBLOB_USE_MANAGED_IDENTITY=true` and the `AZURE_TENANT_ID`/`AZURE_CLIENT_ID`/`AZURE_FEDERATED_TOKEN_FILE` env vars are injected (e.g. by the AAD Workload Identity webhook), the federated token is used to authenticate; see `Examples.md` for deployment, fix [#1124](https://github.com/Altinity/clickhouse-backup/issues/1124)

IMPROVEMENTS
- add `general.compression_use_multi_thread` (env `COMPRESSION_USE_MULTI_THREAD`, default `false`), `general.compression_threads` (env `COMPRESSION_THREADS`, default `0` = auto/GOMAXPROCS) and `general.compression_buffer_size` (env `COMPRESSION_BUFFER_SIZE`, default `0`) config options to tune per-stream zstd/gzip threading and the compression buffer (zstd encoder window / gzip DEFLATE window / pgzip block size); per-stream compression is now single-threaded by default to avoid CPU over-subscription, since `upload_concurrency`/`download_concurrency` already parallelize across tables, fix [#1378](https://github.com/Altinity/clickhouse-backup/issues/1378)
- migrate compression from the archived, frozen `github.com/mholt/archiver/v4 v4.0.0-alpha.8` to its maintained successor `github.com/mholt/archives v0.1.5`, removing the `replace` directive pinned in [archiver#428](https://github.com/mholt/archiver/issues/428)
- migrate S3 storage from the deprecated `github.com/aws/aws-sdk-go-v2/feature/s3/manager` to `github.com/aws/aws-sdk-go-v2/feature/s3/transfermanager`; the forced CRC32 `aws-chunked` trailer that broke non-AWS S3-compatible providers is now disabled via `RequestChecksumCalculation=WhenRequired`, and the obsolete `s3.buffer_size` / `S3_BUFFER_SIZE` option was removed, fix [#1409](https://github.com/Altinity/clickhouse-backup/pull/1409)
- add buffer-size and HTTP-transport tuning for high-bandwidth (10Gbps+) S3/GCS transfers: `general.pipe_buffer_size` (env `PIPE_BUFFER_SIZE`, default 128KB), `general.download_copy_buffer_size` (env `DOWNLOAD_COPY_BUFFER_SIZE`), `gcs.upload_buffer_size` (env `GCS_UPLOAD_BUFFER_SIZE`), `s3.http_write_buffer_size` (env `S3_HTTP_WRITE_BUFFER_SIZE`) and `s3.http_read_buffer_size` (env `S3_HTTP_READ_BUFFER_SIZE`), fix [#1376](https://github.com/Altinity/clickhouse-backup/issues/1376)
- replace post-hoc sleep-based bandwidth throttling with a token-bucket rate limiter wrapped around the storage `Reader`/`Writer` interfaces, so the configured limit is enforced continuously during transfer instead of after each chunk, fix [#934](https://github.com/Altinity/clickhouse-backup/issues/934), [#1377](https://github.com/Altinity/clickhouse-backup/issues/1377)
- parallelize `ALTER TABLE ... UNFREEZE` after `backup create` instead of running it inline inside each table goroutine, so an UNFREEZE no longer holds an `upload_concurrency` slot and blocks the next table, fix [#1381](https://github.com/Altinity/clickhouse-backup/issues/1381)
- add `clickhouse.parts_columns_batch_size` (env `CLICKHOUSE_PARTS_COLUMNS_BATCH_SIZE`, default `25`) to batch the `system.parts` lookups when computing `hash_of_all_files`, avoiding `Max query size exceeded` failures on tables with very many parts, fix [#1408](https://github.com/Altinity/clickhouse-backup/issues/1408)
- resolve `required` data parts during `restore` the same way as during `download` — hardlink from the required backup on local disk when present, otherwise download the part from remote storage, fix [#1023](https://github.com/Altinity/clickhouse-backup/issues/1023)
- `ResumeOperationsAfterRestart` now ignores `create.state2`/`restore.state2` files instead of failing the API server startup with `unknown command`; only `upload` and `download` are auto-resumed after a server restart, fix [#1083](https://github.com/Altinity/clickhouse-backup/issues/1083)
- fail fast with a clear error instead of retrying for ~35s when a remote table metadata `.json` is missing during `download` (covers S3 `NoSuchKey`, GCS 404, Azure `BlobNotFound`, FTP/SFTP not-found) — a missing table file is a permanent broken-backup condition, not a transient one, fix [#1379](https://github.com/Altinity/clickhouse-backup/issues/1379)
- emit a clear error on `--resume download` when the local backup exists but `download.state2` is missing (so it is unknown which parts are complete), instead of crashing or silently resuming on top of partial data, fix [#1383](https://github.com/Altinity/clickhouse-backup/issues/1383)
- harden FIPS 140-3 verification: native Go `GOFIPS140=v1.0.0` checks, ACVP reproducibility tests, outbound S3 TLS rejection checks and container cleanup in CI/CD, fix [#1399](https://github.com/Altinity/clickhouse-backup/pull/1399), [#1401](https://github.com/Altinity/clickhouse-backup/pull/1401), [#1404](https://github.com/Altinity/clickhouse-backup/pull/1404)

BUG FIXES
- don't kill `clickhouse-backup server` with `Fatal`/`os.Exit` when the resumable state DB can't be written or read (e.g. `no space left on device`); the error now propagates so the server stays alive and returns it to the API client, while the CLI exits with a non-zero code, fix [#1172](https://github.com/Altinity/clickhouse-backup/issues/1172)
- fix `backup create` failing with `part "<name>" not found in system.parts ... after FREEZE` when a ClickHouse cache disk (e.g. `s3_cache`) wraps an underlying S3 object disk — prefer the underlying disk name over the cache wrapper in `getDisksFromSystemDisks`, fix [#1396](https://github.com/Altinity/clickhouse-backup/issues/1396)
- fix `--hardlink-exists-files` to also match parts whose `hash_of_all_files` is identical but that now live under a renamed table, fix [#1398](https://github.com/Altinity/clickhouse-backup/issues/1398)
- fix `--table` combined with `--resume` on incremental backups: recursively downloading a required backup closed the parent `b.dst` connection and wiped the resumable state; the connection is now saved/restored, fix [#1384](https://github.com/Altinity/clickhouse-backup/issues/1384)
- improve detection when `clickhouse-backup` runs on a host whose disks differ from `clickhouse-server`, instead of silently warning `doesn't contain tables for restore`, fix [#1037](https://github.com/Altinity/clickhouse-backup/issues/1037)

# v2.7.0

NEW FEATURES
- add `clean_broken_retention` CLI command — walks top-level of remote `path` and `object_disks_path` and batch-deletes (with retry) every entry that is not present in the live backup list and not matched by any `--exclude=<glob>` (and optionally scoped by `--include=<glob>`). Dry-run by default; pass `--commit` to actually delete. Useful for cleaning up orphans left by failed retention runs, fix [#1371](https://github.com/Altinity/clickhouse-backup/pull/1371)
- add `info` CLI command for per-table backup size breakdown — shows per-table size, part count, and disk breakdown for local and remote backups, supports `--tables=<db>.<table>` glob filter and `--format=text|json|yaml|csv|tsv`, accepts `all|local|remote` scope, fix [#1388](https://github.com/Altinity/clickhouse-backup/issues/1388)
- add `force_rebalance` config option (`clickhouse.force_rebalance`, env `CLICKHOUSE_FORCE_REBALANCE`) — distribute restored data across multiple JBOD disks under the same storage policy even when the source disk name (e.g. `default`) exists on the target machine, fix [#1350](https://github.com/Altinity/clickhouse-backup/issues/1350)
- switch FIPS variant from FIPS 140-2 boringssl to native Go 1.24+ FIPS 140-3 (`GODEBUG=fips140=on`); embed an ACVP wrapper into the shipped `clickhouse-backup-fips` binary with dual entry points (`clickhouse-backup-acvp` argv0 dispatch and `clickhouse-backup acvp` subcommand) and ship a tracked public-scope ACVP reproducibility flow, fix [#1341](https://github.com/Altinity/clickhouse-backup/issues/1341), [#1364](https://github.com/Altinity/clickhouse-backup/pull/1364), [#1391](https://github.com/Altinity/clickhouse-backup/pull/1391), [#1395](https://github.com/Altinity/clickhouse-backup/pull/1395)
- add safety check to `restore`/`restore_remote`: fail without `--rm`/`--drop` when target tables already exist and contain rows (checked via `clusterAllReplicas('{cluster}')` when `restore_schema_on_cluster` is set) to avoid dangerous accidental `DROP TABLE`, fix [#1325](https://github.com/Altinity/clickhouse-backup/issues/1325)
- add checksum verification during `upload --diff-from` / `--diff-from-remote` when part name matches, to avoid uploading mismatched data and to detect silent corruption, fix [#1307](https://github.com/Altinity/clickhouse-backup/issues/1307)

IMPROVEMENTS
- speed up `restore_remote` from S3 incremental chains: cache backup list and avoid redundant `ListObjects` calls per table (previously 8h on 280GB / 3500 tables shrinks to minutes), fix [#1362](https://github.com/Altinity/clickhouse-backup/issues/1362), [#1361](https://github.com/Altinity/clickhouse-backup/pull/1361)
- reduce backup memory footprint for databases with thousands of tables (regression introduced in v2.6.42), fix [#1360](https://github.com/Altinity/clickhouse-backup/issues/1360)
- wrap S3 credentials with `aws.NewCredentialsCache()` to avoid resolving credentials on every API call (IMDS/STS), reducing latency and throttling in IRSA + AssumeRole flows, fix [#1335](https://github.com/Altinity/clickhouse-backup/pull/1335)
- simplify `hash_of_all_files` computation via a single post-FREEZE `SELECT` from `system.parts` instead of per-file hashing — also enables `--hardlinks-exists-files` to consult `system.parts` checksums during download, fix [#1338](https://github.com/Altinity/clickhouse-backup/issues/1338)
- isolate FREEZE shadow directory per backup as `/var/lib/clickhouse/shadow/backup-{uuid}` so concurrent backups and cleanup-after-failure don't clobber each other's shadow data, fix [#1345](https://github.com/Altinity/clickhouse-backup/issues/1345)
- add option to skip persisting `list` calls into the API server `actions` state — prevents unbounded growth of actions state when `/backup/list` is used as a monitoring endpoint during long-running backups, fix [#1359](https://github.com/Altinity/clickhouse-backup/issues/1359)
- improve `kill` command to ensure all in-flight operations really finish and to remove leftover `.pid` files, fix [#1365](https://github.com/Altinity/clickhouse-backup/issues/1365)
- document missing/incorrect concurrency defaults in `ReadMe.md` (`download_concurrency`, `s3.concurrency`, `cos.concurrency`, `sftp.concurrency`, `ftp.concurrency`), fix [#1346](https://github.com/Altinity/clickhouse-backup/issues/1346)
- migrate integration tests to testcontainers-go for better parallelism and isolation, fix [#1336](https://github.com/Altinity/clickhouse-backup/pull/1336)
- fix the `list_duration` log field formatting in `pkg/storage/general.go` (was emitting raw nanoseconds), fix [#1337](https://github.com/Altinity/clickhouse-backup/issues/1337)

BUG FIXES
- fix `restore_remote` for tables using sparse-column serialization: accept empty sparse metadata files instead of treating `StorageObjectCount=0` as corruption, affects ClickHouse 23.8+, fix [#1372](https://github.com/Altinity/clickhouse-backup/issues/1372)
- fix `restore_remote` aborting the entire restore when an incremental backup contains a table absent from the required full backup; the missing table is now skipped with a warning, fix [#1373](https://github.com/Altinity/clickhouse-backup/issues/1373)
- fix `object_disk` backup on S3 sources with SSE-C: handle 404 from server-side `CopyObject` by falling back to streaming and stop issuing `HeadObject` (returns 400) on SSE-C source objects before `GetObject`, fix [#1374](https://github.com/Altinity/clickhouse-backup/issues/1374)
- fix `--rbac-only` backup failing with "is empty backup" when the database contains RBAC objects but no tables and `allow_empty_backups=false`, fix [#1355](https://github.com/Altinity/clickhouse-backup/issues/1355)
- fix nested `ssh` consuming stdin from the `while read` loop in the rsync helper (use `ssh -n`) so all backup metadata files are processed instead of only the first, fix [#1368](https://github.com/Altinity/clickhouse-backup/pull/1368)
- fix backup retention logic in the rsync helper: correct line counting, numeric comparison and arithmetic handling so old backups are properly cleaned up, fix [#1369](https://github.com/Altinity/clickhouse-backup/pull/1369)

# v2.6.44 (hotfix released only docker image)

BUG FIXES
- fix [1356](https://github.com/Altinity/clickhouse-backup/issues/1356), retry batch deletion in `cleanBackupObjectDisks` so transient errors (e.g. GCS 503) during retention no longer leave orphaned objects in `object_disks_path`

# v2.6.43

NEW FEATURES
- add `S3_REQUEST_CONTENT_MD5` option for S3-compatible storage backends that require `Content-MD5` header on uploads (e.g. Huawei S3), fix [1324](https://github.com/Altinity/clickhouse-backup/issues/1324), fix [1329](https://github.com/Altinity/clickhouse-backup/issues/1329)

IMPROVEMENTS
- add ClickHouse 26.1, 26.2 to test matrix
- refactor integration tests: split monolithic test file and reorganize configs for better maintainability

BUG FIXES
- fix GCS upload performance regression by letting SDK manage transport instead of custom HTTP client
- fix restore `--partitions` option error related to Embedded backup
- fix [1328](https://github.com/Altinity/clickhouse-backup/issues/1328), `restore --data --partitions` now correctly uses `DROP PARTITION ID '<id>'` for partition IDs and `DROP PARTITION (<tuple>)` for tuple-format partitions instead of always using `DROP PARTITION`, also fix the same issue for Embedded backup/restore

# v2.6.42

NEW FEATURES
- apply object disk key rewriting for remapped tables during restore to prevent data corruption when using `--restore-database-mapping` or `--restore-table-mapping` with object disks (S3/GCS/Azure), fix [1278](https://github.com/Altinity/clickhouse-backup/issues/1278)
- add GCS customer-supplied encryption key (CSEK) support for client-side encryption where the encryption key is controlled by the user, not Google. Use `GCS_ENCRYPTION_KEY` environment variable or `gcs.encryption_key` config option with base64-encoded 256-bit key, fix [1316](https://github.com/Altinity/clickhouse-backup/pull/1316)
- add TLS support for Keeper connections, allows secure connections to ClickHouse Keeper with SSL/TLS certificates, fix [1312](https://github.com/Altinity/clickhouse-backup/pull/1312)
- add `--skip-empty-tables` option to `restore` and `restore_remote` commands to skip tables with no data during restore, available in CLI, API handlers, and server mode, fix [1265](https://github.com/Altinity/clickhouse-backup/issues/1265)

IMPROVEMENTS
- implements batching keys deletions to improve speed of delete old backups during backup retention, fix [1066](https://github.com/Altinity/clickhouse-backup/issues/1066)
- add ClickHouse 25.12 to test matrix
- add example for minimal grants for backup user in Examples.md
- improve GCS connection handling: properly close readers on error to prevent goroutine leaks, change retry logging from Debug to Warn level
- use partitionId directly instead of INSERT INTO temp table for ClickHouse 21.8+, improves partition handling performance, fix [1315](https://github.com/Altinity/clickhouse-backup/issues/1315)
- refactor table column type checking to use single query before freeze operation instead of per-table queries fix [1194](https://github.com/Altinity/clickhouse-backup/issues/1194)
- add KEEPER_TLS_ENABLES=1 by default in integration tests
- improve TestKeeperTLS, TestReplicatedCopyToDetached, and TestRestoreDistributedCluster test stability
- update GitHub Actions workflows and GOROOT configuration
- explain S3_FORCE_PATH_STYLE configuration option in documentation

BUG FIXES
- fix S3 multipart operations (upload, download, copy) to respect `S3_MAX_PARTS_COUNT` instead of hardcoded 10000 value, allows S3-compatible backends with stricter limits
- fix GCS credential conflicts when multiple authentication options are provided, refactor GCS Connect to avoid conflicting client options
- fix COS upload for large files, fix [1318](https://github.com/Altinity/clickhouse-backup/issues/1318)
- fix list status update in server mode, fix [1317](https://github.com/Altinity/clickhouse-backup/discussions/1317)
- fix TestServerAPI and TestReplicatedCopyToDetached test failures in CI/CD
- fix OpenSSL/client config parsing for Keeper TLS connections, add comprehensive integration tests
- fix partition filtering when using `--restore-database-mapping`, `--restore-table-mapping` together with `--partitions` option
- security: update dependencies to fix CVE-2025-61729, CVE-2025-61727

# v2.6.41
BUG FIXES
- improve restore long RBAC which have length more 64k, fix [1305](https://github.com/Altinity/clickhouse-backup/issues/1305) 

# v2.6.40
IMPROVEMENTS
- add ClickHouse 25.10 and 25.11 support to CI/CD test matrix

BUG FIXES
- properly handle `operationId` in `create_remote` and `restore_remote` HTTP handlers, fix [1272](https://github.com/Altinity/clickhouse-backup/issues/1272)
- improve `--tables` parameter to automatically adjust according to `--restore-table-mapping` logic, fix [1278](https://github.com/Altinity/clickhouse-backup/issues/1278), fix [1302](https://github.com/Altinity/clickhouse-backup/issues/1302)
- fix Download and Upload command proper close resumable state to avoid infinite bolt lock in server mode when upload or download command failed, fix [1304](https://github.com/Altinity/clickhouse-backup/issues/1304)
- fix ApplyMacros behavior for Embedded backup/restore
- fix config race conditions in server mode
- fix GCS transient errors causing corruption, fix [1292](https://github.com/Altinity/clickhouse-backup/issues/1292)
- change GCS default chunk size to 16Mb, fix [1292](https://github.com/Altinity/clickhouse-backup/issues/1292)
- fix support for `object_disk.VersionFullObjectKey=5` in ClickHouse 25.10+, fix [1290](https://github.com/Altinity/clickhouse-backup/issues/1290)
- fix restore refreshable materialized view, fix [1271](https://github.com/Altinity/clickhouse-backup/issues/1271)

# v2.6.39
BUG FIXES
- final improvements for check `system.clusters` during restore `engine=Distributed` and is not exists and if not macros use `RESTORE_SCHEMA_ON_CLUSTER` or `CLICKHOUSE_RESTORE_DISTRIBUTED_CLUSTER` config parameter as cluster value, fix [1252](https://github.com/Altinity/clickhouse-backup/issues/1252)

# v2.6.38
BUG FIXES
- check `system.clusters` during restore `engine=Distributed` and is not exists and if not macros use `CLICKHOUSE_RESTORE_DISTRIBUTED_CLUSTER` config parameter as cluster value, fix [1252](https://github.com/Altinity/clickhouse-backup/issues/1252)

# v2.6.37
BUG FIXES
- fix slowdown and corner cases, for incremental backup creation, affected 2.6.30+, fix https://github.com/Altinity/clickhouse-backup/issues/1249

# v2.6.36
IMPROVEMENTS
- add `GCS_SA_EMAIL` option to support service account authorization, fix [1173](https://github.com/Altinity/clickhouse-backup/issues/1173) thanks @kamushadenes
- improve `--hardlink-exists-files` behavior, will look to exists local backups for the same part to avoid download unnecessary, fix [1244](https://github.com/Altinity/clickhouse-backup/issues/1244)
- add `S3_CHUNK_SIZE` option to allow more flexible workload for S3-compatible remote storage, fix [1248](https://github.com/Altinity/clickhouse-backup/pull/1248) thanks @KimDoKy

# v2.6.35
BUG FIXES
- fix corner case for restoring REFRESHABLE MATERIALIZED VIEWs, fix [1232](https://github.com/Altinity/clickhouse-backup/issues/1232)
- fix errors during restore RBAC objects stored in old format, affected 2.6.34 fix [1238](https://github.com/Altinity/clickhouse-backup/issues/1238)

# v2.6.34
IMPROVEMENTS
- add full support for backup and restore of `named collections`, which can be stored in `keeper` or on the `local` filesystem. fix [961](https://github.com/Altinity/clickhouse-backup/issues/961) 
- add `--named-collections`, `--named-collections-only` flag to `create_remote` and `restore_remote` commands.
- add `named_collections_backup_always` option to the `general` config section.
- add named collection size to the backup list output and API.
- add support for named collections parameters in API handlers.
- switch to Go 1.25.
- update default ClickHouse version to 25.8 and add it to the test matrix.

BUG FIXES
- fix restore schema on cluster for VIEW, fix [1199](https://github.com/Altinity/clickhouse-backup/issues/1199).
- disable free space check when using `--hardlink-exists-files`, fix [1198](https://github.com/Altinity/clickhouse-backup/issues/1198)
- add chmod 0640 for `--hardlink-exists-files` during `download` and `restore_remote`, fix [1164](https://github.com/Altinity/clickhouse-backup/issues/1164)

# v2.6.33
BUG FIXES
- add creation integration tables for `POST /restart` and `kill -SIGHUP` reaction, fix [1195](https://github.com/Altinity/clickhouse-backup/issues/1195)

# v2.6.32
IMPROVEMENTS
- add `--format` for `list` command which support json, yaml, csv, tsv, fix [1192](https://github.com/Altinity/clickhouse-backup/issues/1192), thanks @minguyen9988

# v2.6.31
IMPROVEMENTS
- implements IRSA inherit when we provide different serviceAccount and `assume_role_arn` in `s3` config section, fix [1191](https://github.com/Altinity/clickhouse-backup/issues/1191)
- add object labels configs to e2e integration tests
- add publish docker images into `ghcr.io/altinity/clickhouse-backup`, fix [389](https://github.com/Altinity/clickhouse-backup/issues/389)

# v2.6.30
IMPROVEMENTS
- add in REST API `operation_id` to result for all asynchronous commands (`create`,`upload`,`download`,`restore`) which allow poll /backup/status more precise, fix [1189](https://github.com/Altinity/clickhouse-backup/pull/1189), thanks @lepetitops
- add `POST /backup/create_remote` and `POST /backup/restore_remote` to API
- add `--hardlink-exists-files` to `download` and `restore_remote`, works only with backups created with 2.6.30 plus clickhouse-backup version, fix [1164](https://github.com/Altinity/clickhouse-backup/issues/1164)
- add `hardlink_exists_files` to API for `POST /backup/download` and `POST /backup/restore_remote`, works only with backups created with 2.6.30 plus clickhouse-backup version, fix [1164](https://github.com/Altinity/clickhouse-backup/issues/1164)

# v2.6.29
BUG FIXES
- respect local timezone when show backup time in list, fix [1185](https://github.com/Altinity/clickhouse-backup/issues/1185)

# v2.6.28
BUG FIXES
- time layout for watch backup name shall respect TZ environment variable, fix [1184](https://github.com/Altinity/clickhouse-backup/issues/1184)

# v2.6.27
IMPROVEMENTS
- add config option `configuration_backup_always` (default false), fix [1180](https://github.com/Altinity/clickhouse-backup/issues/1180)
- add `clean_local_broken` CLI command and `POST /backup/clean/local_broken` REST API, fix [1178](https://github.com/Altinity/clickhouse-backup/issues/1178)
- create pid file in `/var/lib/clickhouse/backup/backup_name/clickchouse-backup.pid` to avoid parallel work for the same backup even when `allow_parallel: true`, fix [966](https://github.com/Altinity/clickhouse-backup/issues/966)

BUG FIXES
- fix race condition for `server --watch` command, fix [1177](https://github.com/Altinity/clickhouse-backup/issues/1177)

# v2.6.26
BUG FIXES
- `object_disk.CopyObjectStreaming` can't copy files with size more 5Gb to S3, cause pass localSize 0 into PutFileAbsolute, fix [1176](https://github.com/Altinity/clickhouse-backup/issues/1176)

# v2.6.25
IMPROVEMENTS
- change retries from constant to exponential backoff and add RETRIES_JITTER configuration option, to avoid same time retries from parallel operation

# v2.6.24
IMPROVEMENTS
- add logs for retries, to allow figure out with blackbaze2 s3 compatible provider, rate limit errors

# v2.6.23
BUG FIXES
- `watch` command stop works with panic, fix [1166](https://github.com/Altinity/clickhouse-backup/issues/1166), affected versions 2.6.19-2.6.22 after [1152](https://github.com/Altinity/clickhouse-backup/issues/1152)

# v2.6.22
BUG FIXES
- fix corner cases when `server --watch` aborts watch process when `backups_to_keep_local: -1` and `--watch-delete-source=false`, fix [1157](https://github.com/Altinity/clickhouse-backup/issues/1157), fix [1156](https://github.com/Altinity/clickhouse-backup/issues/1156), thanks @elliott-logrocket 

# v2.6.21
BUG FIXES
- final changes to fix backup for azblob disk behavior when `storage_account_url` contains container as first part in hostname, fix [1153](https://github.com/Altinity/clickhouse-backup/issues/1153)

# v2.6.20
BUG FIXES
- fix backup for azblob disk behavior when `storage_account_url` contains container as first part in hostname, fix [1153](https://github.com/Altinity/clickhouse-backup/issues/1153)

# v2.6.19
BUG FIXES
- fix `clickhouse_backup_number_backups_remote` and `last_backup_size_remote` metrics behavior in `watch` command, fix [1152](https://github.com/Altinity/clickhouse-backup/issues/1152)
- fix empty `path` and non-empty `object_disk_path` config parameters, allows unexpected deletion backup object disk data, fix [859](https://github.com/Altinity/clickhouse-backup/issues/859) 
- reproduce behavior `<metadata_path>` parameter in clickhouse `<storage_configuration>` don't contain trailing slash, restore make hardlinks to wrong directory, look details in https://github.com/Altinity/clickhouse-backup/issues/859#issuecomment-2896880448, https://github.com/ClickHouse/ClickHouse/issues/80647 
- fix backup for azblob disk behavior when `storage_account_url` contains container as first part in hostname, fix [1153](https://github.com/Altinity/clickhouse-backup/issues/1153)
- fix wrong unescape special characters in table create query, fix [1151](https://github.com/Altinity/clickhouse-backup/issues/1151), affected aversions from 2.6.6 to 2.6.18, backups which created in these versions which contains `\` in create table definition, requires manual replacing  `\` to `\\` for properly restore.

# v2.6.18
IMPROVEMENTS
- add support multipart upload and multipart download for COS storage, add COS_ALLOW_MULTIPART_DOWNLOAD and COS_CONCURRENCY to config, fix [1074](https://github.com/Altinity/clickhouse-backup/issues/1074) 

BUG FIXES
- fix one more corner cases for --restore-database-mapping, fix [1146](https://github.com/Altinity/clickhouse-backup/issues/1146#issuecomment-2886456288)

# v2.6.17
BUG FIXES
- respect original database engine during `restore --restore-database-mapping`, fix [1146](https://github.com/Altinity/clickhouse-backup/issues/1146)
- fix wrong metadata size and object disk size fields values in CLI list command output

# v2.6.16
BUG FIXES
- fix database errors related to database with `engine=Replicated` fix [1127](https://github.com/Altinity/clickhouse-backup/issues/1127)
- avoid to replace {cluster} in engine=Distributed fix [574](https://github.com/Altinity/clickhouse-backup/issues/574)
- make some resumable state methods private and properly restore parameter from `*.state2` files after restart API server
- some logging cleanup

# v2.6.15
BUG FIXES
- fix wrong cleanup *.state2 file in ResumeOperationsAfterRestart, after 2.6.12 [1126](https://github.com/Altinity/clickhouse-backup/issues/1126), fix [1133](https://github.com/Altinity/clickhouse-backup/issues/1133)
- fix virtual host bucket URL style in s3 access disk

# v2.6.14
BUG FIXES
- fix restore RBAC, fix [1130](https://github.com/Altinity/clickhouse-backup/pull/1130), thanks @yudhiesh

# v2.6.13
BUG FIXES
- fix corner case for `--restore-database-mapping`, fix [820](https://github.com/Altinity/clickhouse-backup/issues/820#issuecomment-2773501803)

# v2.6.12
BUG FIXES
- fix corner case for wrong path for state file during `ResumeOperationsAfterRestart` fix [1126](https://github.com/Altinity/clickhouse-backup/issues/1126)

# v2.6.11
BUG FIXES
- fix another corner cases for check free space size before download, fix [878](https://github.com/Altinity/clickhouse-backup/issues/878)

# v2.6.10
BUG FIXES
- fix corner cases for `restore_schema_on_cluster: true` and `<user_defined_zookeeper_path>`, fix [1123](https://github.com/Altinity/clickhouse-backup/issues/1123)
- fix corner cases for check free space size before download, fix [878](https://github.com/Altinity/clickhouse-backup/issues/878)

# v2.6.9
IMPROVEMENTS
- add support for <object_storage_type> in <storage_configuration>, fix [1112](https://github.com/Altinity/clickhouse-backup/issues/1112)

BUG FIXES
- fix corner cases during restore for embedded backup and empty ReplicatedMergeTree() engine definition, fix [1115](https://github.com/Altinity/clickhouse-backup/issues/1115#issuecomment-2735531504)

# v2.6.8

BUG FIXES
- fix create --rbac works as create --rbac-only - fix [1111](https://github.com/Altinity/clickhouse-backup/issues/1111)

# v2.6.7

BUG FIXES
- improve workaround for `metdata_path` field change behavior in 25.1+, look details in https://github.com/ClickHouse/ClickHouse/issues/76546, fix [1093](https://github.com/Altinity/clickhouse-backup/issues/1093)

# v2.6.6

IMPROVEMENTS
- Add `--replicated-copy-to-detached` option to restore command, it allows faster restore on multiple replicas, second and follow replicas will handle ATTACH_PART restore events, fix [1104](https://github.com/Altinity/clickhouse-backup/issues/1104)
- Add `CLICKHOUSE_SKIP_DISKS` config option, to allow skip backup some disk like object disks, fix [908](https://github.com/Altinity/clickhouse-backup/issues/908)
- Add simple check free size before disk download, to avoid 100% disk space usage, fix [878](https://github.com/Altinity/clickhouse-backup/issues/878)
- Add `--restore-schema-as-attach` CLI parameter and `POST /backup/restore/{name}`, fix [868](https://github.com/Altinity/clickhouse-backup/issues/868)
- Add `S3_RETRY_MODE` with `standard` and `adaptive`, fix [1097](https://github.com/Altinity/clickhouse-backup/issues/1097)
- Add `server_side_encryption_kms_bucket_key_enabled` support for backup/restore s3 object disks, fix [1092](https://github.com/Altinity/clickhouse-backup/issues/1092)
- Add `AZBLOB_ASSUME_CONTAINER_EXISTS` config option, fix [1094](https://github.com/Altinity/clickhouse-backup/pull/1094), thanks @atykhyy
- Improve Azure authentication mechanism, fix [1047](https://github.com/Altinity/clickhouse-backup/issues/1047), thanks @dnovvak
- Add option `--skip-projections` to `create`, `upload`, `restore` commands, with table pattern to allow make backup
  without projection, restore supported only in `clickhouse-server` 24.3+, fix [861](https://github.com/Altinity/clickhouse-backup/issues/861)
- Remove `S3_PART_SIZE` and `AZBLOB_BUFFER_SIZE` parameter from configuration and significant decrease memory usage
  during upload and download, fix [854](https://github.com/Altinity/clickhouse-backup/issues/854)
- Add `--configs-only` and `--rbac-only` options to `upload` and `download` command, fix [1042](https://github.com/Altinity/clickhouse-backup/issues/1042)
- Add support `\` and `/` special characters in table name and database name, fix [1091](https://github.com/Altinity/clickhouse-backup/issues/1091)
- switch to golang-1.24

BUG FIXES

- `backblaze` s3 provider support only STANDARD storage class, fix [1086](https://github.com/Altinity/clickhouse-backup/issues/1086)
- fix `--restore-database-mapping` with special characters in source table, fix
  reopened [820](https://github.com/Altinity/clickhouse-backup/issues/820#issuecomment-2675628282),
  thanks @IvaskevychYuriy
- add workaround for `metdata_path` field change behavior in 25.1+, look details in https://github.com/ClickHouse/ClickHouse/issues/76546, fix [1093](https://github.com/Altinity/clickhouse-backup/issues/1093)
- add e2e tests for `AZBLOB_SAS`, fix [1060](https://github.com/Altinity/clickhouse-backup/issues/1060),  fix [313](https://github.com/Altinity/clickhouse-backup/issues/313)
- add alibaba/oss/aliyuncs worked config, fix [877](https://github.com/Altinity/clickhouse-backup/issues/877#issuecomment-2589164718),  fix [505](https://github.com/Altinity/clickhouse-backup/issues/505#issuecomment-2589163706)
- add test for COS, fix [1053](https://github.com/Altinity/clickhouse-backup/issues/1053)
- fix `AS WITH x AS` corner case for `restore_schema_on_cluster` option, fix [1075](https://github.com/Altinity/clickhouse-backup/issues/1075)

# v2.6.5

BUG FIXES

- properly decode varint in *.state2 files during check already processed files to avoid too large numbers in logs
- add support `s3://` in parsing endpoint in fix [1035](https://github.com/Altinity/clickhouse-backup/issues/1035)

# v2.6.4

BUG FIXES

- fix possible wrong merging after ATTACH PART for Collapsing and Replacing engines without version,
  look https://github.com/ClickHouse/ClickHouse/issues/71009 for details
- add `log_queries` properly during connection initialization
- fix backup / restore keeper stored RBAC objects for non-empty `/zookeeper/root` in `clickhouse-server` configuration
  fix [1058](https://github.com/Altinity/clickhouse-backup/issues/1058)

# v2.6.3
IMPROVEMENTS
- implement new format for *.state2 files boltdb key value (please, check memory RSS usage)
- clean resumable state if backup parameters changed, fix [840](https://github.com/Altinity/clickhouse-backup/issues/840)
- switch to golang 1.23
- add `clickhouse_backup_local_data_size` metric as alias for `TotalBytesOfMergeTreeTablesm` from `system.asychnrous_metrics`, fix [573](https://github.com/Altinity/clickhouse-backup/issues/573)
- API refactoring, query options with snake case, also allow with dash case.
- add `--resume` parameter to `create` and `restore` command to avoid unnecessary copy object disk data fix [828](https://github.com/Altinity/clickhouse-backup/issues/828) 


BUG FIXES
- after drop table, before create table, will check if replica path already exists, and will try to change `replication_patch`, it helpful for restoring Replicated tables which not contains macros in replication parameters fix [849](https://github.com/Altinity/clickhouse-backup/issues/849)
- fix `TestLongListRemote` for properly time measurement
- fix log_pointer handle from system.replicas during restore, fix [967](https://github.com/Altinity/clickhouse-backup/issues/967)
- fix `use_embedded_backup_restore: true` behavior for azblob, fix [1031](https://github.com/Altinity/clickhouse-backup/issues/1031)
- fix `Nullable(Enum())` types corner case for `check_parts_columns: true`, fix [1033](https://github.com/Altinity/clickhouse-backup/issues/1033)
- fix deletions for versioned s3 buckets, multiple object versions created during internal retry

# v2.6.2
BUG FIXES
- fix rare corner case, for system.disks query behavior fix [1007](https://github.com/Altinity/clickhouse-backup/issues/1007)
- fix --partitions and --restore-database-mapping, --restore-table-mapping works together, fix [1018](https://github.com/Altinity/clickhouse-backup/issues/1018)
- fix wrong slices initialization for `shardFuncByName` (rare used function for backup different tables from different shards), fix [1019](https://github.com/Altinity/clickhouse-backup/pull/1019), thanks @cuishuang

# v2.6.1 
BUG FIXES
- fix unnecessary warnings in `allow_object_disk_streaming: true` behavior during restore
- fix stuck with `gcs.clientPool.BorrowObject error: Timeout waiting for idle object` cause `OBJECT_DISK_SERVER_SIDE_COPY_CONCURRENCY` has default value 32, but it much more than calculated default pool

# v2.6.0
IMPROVEMENTS
- add `rbac-only` and `configs-only` parameters to `POST /backup/create` and `POST /backup/restore` API calls
- add `allow_object_disk_streaming` config option which will make object disk backup when CopyObject failed or when Object Storage have incompatible types, fix [979](https://github.com/Altinity/clickhouse-backup/issues/979)
- add `operation_id` to callback, fix [995](https://github.com/Altinity/clickhouse-backup/issues/995) thanks @manasmulay 

# v2.5.29
BUG FIXES
- fix corner case for backup/restore RBAC object with trailing slash, warn /clickhouse/access//uuid have no children, skip Dump

# v2.5.28
BUG FIXES
- fix corner cases for wrong *_last* metrics calculation after restart, fix [980](https://github.com/Altinity/clickhouse-backup/issues/980)

# v2.5.27
IMPROVEMENTS
- update Dockerfile and Makefile to speedup cross-platform building

BUG FIXES
- update clickhouse-go/v2, try fix [970](https://github.com/Altinity/clickhouse-backup/issues/970)

# v2.5.26
BUG FIXES
- fix corner cases when /var/lib/clickhouse/access already broken, fix [977](https://github.com/Altinity/clickhouse-backup/issues/977)
- finish migrate from `apex/log` to `rs/zerolog`, fix [624](https://github.com/Altinity/clickhouse-backup/issues/624), thanks @rdmrcv  

# v2.5.25
BUG FIXES
- fix corner cases for wrong parsing RBAC name, during resolve conflict for complex multi line RBAC objects, fix [976](https://github.com/Altinity/clickhouse-backup/issues/976)

# v2.5.24
BUG FIXES
- fix corner cases object disk parse endpoint for S3, to avoid wrong `.amazonaws.amazonaws.com` suffix
 
# v2.5.23
BUG FIXES
- fix corner case for LOG_LEVEL + --env, fix [972](https://github.com/Altinity/clickhouse-backup/issues/972)

# v2.5.22
IMPROVEMENTS
- redirect logs into stderr instead of stdout, fix [969](https://github.com/Altinity/clickhouse-backup/issues/969)
- migrate from `apex/log` to `rs/zerolog`, fix RaceConditions, fix [624](https://github.com/Altinity/clickhouse-backup/issues/624),see details https://github.com/apex/log/issues/103

# v2.5.21
IMPROVEMENTS
- switch from `docker-compose` (python) to `docker compose` (golang)
- add parallel integration test execution fix [888](https://github.com/Altinity/clickhouse-backup/issues/888)
 
BUG FIXES
- properly handle log_pointer=1 corner case for `check_replica_before_attach: true`, fix [967](https://github.com/Altinity/clickhouse-backup/issues/967)
- properly handle empty output for `list` command when `remote_storage: custom`, fix [963](https://github.com/Altinity/clickhouse-backup/issues/963), thanks @straysh
- fix corner cases when connect to S3 provider with self-signed TLS certificates, check `S3_DISABLE_CERT_VALIDATION=true` in tests fix [960](https://github.com/Altinity/clickhouse-backup/issues/960)

# v2.5.20
IMPROVEMENTS
- add `--restore-table-mapping` CLI and API parameter to `restore` and `restore_remote` command, fix [937](https://github.com/Altinity/clickhouse-backup/issues/937), thanks @nithin-vunet and @raspreet-vunet

BUG FIXES
- remove trailing `/` from `object_disk_path` to properly `create` and `restore`, fix [946](https://github.com/Altinity/clickhouse-backup/issues/946)

# v2.5.19
BUG FIXES
- fix `restore --rbac` behavior when RBAC objects contains `-`, `.` or any special characters new fixes for [930](https://github.com/Altinity/clickhouse-backup/issues/930)

# v2.5.18
BUG FIXES
- add `clean` command to `POST /backup/actions` API handler, fix [945](https://github.com/Altinity/clickhouse-backup/issues/945)

# v2.5.17
BUG FIXES
- Fix wrong restoration of Materialized views with view name starting with digits for `--restore-table-mapping`, fix [942](https://github.com/Altinity/clickhouse-backup/pull/942), thanks @praveenthuwat

# v2.5.16
BUG FIXES
- allow backup/restore tables and databases which contains additional special characters set, fix [938](https://github.com/Altinity/clickhouse-backup/issues/938)
- properly restore environment variables to avoid failures in config.ValidateConfig in REST API mode, fix [940](https://github.com/Altinity/clickhouse-backup/issues/940)

# v2.5.15
IMPROVEMENTS
- increase `s3_request_timeout_ms` (23.7+) and turn off `s3_use_adaptive_timeouts` (23.11+) when `use_embedded_backup_restore: true`

BUG FIXES
- fix hangs `create` and `restore` when CLICKHOUSE_MAX_CONNECTIONS=0, fix [933](https://github.com/Altinity/clickhouse-backup/issues/933)
- remove obsolete `CLICKHOUSE_EMBEDDED_BACKUP_THREADS`, `CLICKHOUSE_EMBEDDED_BACKUP_THREADS` these settings could configure only via server level, not profile and query settings after 23.3

# v2.5.14
IMPROVEMENTS
- add http_send_timeout=300, http_receive_timeout=300 to embedded backup/restore operations
- explicitly set `allow_s3_native_copy` and `allow_azure_native_copy` settings when `use_embedding_backup_restore: true`

BUG FIXES
- remove too aggressive logs for object disk upload and download operations during create and restore commands execution

# v2.5.13
IMPROVEMENTS
- return error instead of warning when replication in progress during restore operation 

BUG FIXES
- fixed wrong persistent behavior override for `--env` parameter when use it with API server, all 2.5.x versions was affected
- fixed errors during drop exists RBAC objects which contains special character, fix [930](https://github.com/Altinity/clickhouse-backup/issues/930)

# v2.5.12
IMPROVEMENTS
- added "object_disk_size" to upload and download command logs

BUG FIXES
- fixed corner case  in `API server` hang when `watch` background command failures, fix [929](https://github.com/Altinity/clickhouse-backup/pull/929) thanks @tadus21
- removed requirement `compression: none` for `use_embedded_backup_restore: true`
- refactored to fix corner case for backup size calculation for Object disks and Embedded backup, set consistent algorithm for CLI and API `list` command behavior

# v2.5.11
BUG FIXES
- fixed another corner case for `restore --data=1 --env=CLICKHOUSE_SKIP_TABLE_ENGINES=liveview,WindowView`

# v2.5.10
BUG FIXES
- fixed corner case when `use_resumable_state: true` and trying download already present local backup don't return error backup already exists [926](https://github.com/Altinity/clickhouse-backup/issues/926)
- fixed another corner case for `restore --data=1 --env=CLICKHOUSE_SKIP_TABLE_ENGINES=dictionary,view`


# v2.5.9
IMPROVEMENTS
- added to `--partitions` CLI and API parameter additional format `tablesPattern:partition1,partitionX` or `tablesPattern:(partition1),(partitionX)` fix https://github.com/Altinity/clickhouse-backup/issues/916
- added system.backup_version and version into logs fix [917](https://github.com/Altinity/clickhouse-backup/issues/917) 
- added progress=X/Y to logs fix [918](https://github.com/Altinity/clickhouse-backup/issues/918)

BUG FIXES
- allow stopping api server when watch command is stopped, fix [922](https://github.com/Altinity/clickhouse-backup/pull/922), thanks @tadus21
- fixed corner case for --env=CLICKHOUSE_SKIP_TABLE_ENGINES=dictionary,view 

# v2.5.8
IMPROVEMENTS
- added OCI compliant labels to containers, thanks https://github.com/denisok
- increased default clickhouse queries timeout from `5m` to `30m` for allow freeze very large tables with object disks

BUG FIXES
- fix corner cases for `ResumeOperationsAfterRestart` and `keep_backup_local: -1` behavior 
- fix wrong file extension recognition during download for `access` and `configs` , fix https://github.com/Altinity/clickhouse-backup/issues/921   

# v2.5.7
BUG FIXES
- wrong skip tables by engine when empty variables value `CLICKHOUSE_SKIP_TABLE_ENGINES=engine,` instead of `CLICKHOUSE_SKIP_TABLE_ENGINES=engine` fix [915](https://github.com/Altinity/clickhouse-backup/issues/915)
- restore stop works, if RBAC objects present in backup but user which used for connect to clickhouse don't have RBAC GRANTS or `access_management`, 2.5.0+ affected, fix [914](https://github.com/Altinity/clickhouse-backup/issues/914)

# v2.5.6
BUG FIXES
- skip `ValidateObjectDiskConfig` for `--diff-from-remote` when object disk doesn't contain data fix [910](https://github.com/Altinity/clickhouse-backup/issues/910)

# v2.5.5
IMPROVEMENTS
- added `object_disk_server_side_copy_concurrency` with default value `32`, to avoid slow `create` or `restore` backup process which was restricted by `upload_concurrency` or `download_concurrency` options, fix [903](https://github.com/Altinity/clickhouse-backup/issues/903)

BUG FIXES
- fixed `create --rbac` behavior when /var/lib/clickhouse/access not exists but present only `replicated` system.user_directories, fix [904](https://github.com/Altinity/clickhouse-backup/issues/904)

# v2.5.4
IMPROVEMENTS
- add `info` logging for `uploadObjectDiskParts` and `downloadObjectDiskParts` operation

# v2.5.3
BUG FIXES
- fixed `Unknown setting base_backup` for `use_embedded_backup_restore: true` and `create --diff-from-remote`, affected 2.5.0+ versions, fix [735](https://github.com/Altinity/clickhouse-backup/issues/735)

# v2.5.2
BUG FIXES
- fixed issue after [865](https://github.com/Altinity/clickhouse-backup/pull/865) we can't use `create_remote --diff-from-remote` for `remote_storage: custom`, affected versions 2.5.0, 2.5.1, fix [900](https://github.com/Altinity/clickhouse-backup/issue/900)

# v2.5.1
BUG FIXES
- fixed issue when set both `AWS_ROLE_ARN` and `S3_ASSUME_ROLE_ARN` then `S3_ASSUME_ROLE_ARN` shall have more priority than `AWS_ROLE_ARN` fix [898](https://github.com/Altinity/clickhouse-backup/issues/898)

# v2.5.0
IMPROVEMENTS
- complete removed support for legacy backups, created with version prior v1.0 
- removed `disable_progress_bar` config option and related progress bar code
- added `--delete-source` parameter for `upload` and `create_remote` commands to explicitly delete local backup during upload, fix [777](https://github.com/Altinity/clickhouse-backup/issues/777)
- added support for `--env ENV_NAME=value` cli parameter for allow dynamically overriding any config parameter, fix [821](https://github.com/Altinity/clickhouse-backup/issues/821)
- added support for `use_embedded_backup_restore: true` with empty `embedded_backup_disk` value, tested on S3/GCS over S3/AzureBlobStorage, fix [695](https://github.com/Altinity/clickhouse-backup/issues/695)
- `--rbac, --rbac-only, --configs, --configs-only` now works with `use_embedded_backup_restore: true`
- `--data` for `restore` with `use_embedded_backup_restore: true` will use `allow_non_empty_tables=true`, fix [756](https://github.com/Altinity/clickhouse-backup/issues/756)
- added `--diff-from-remote` parameter for `create` command, will copy only new data parts object disk data, also allows downloading properly object disk data from required backup during `restore`, fix [865](https://github.com/Altinity/clickhouse-backup/issues/865)
- added support of native Clickhouse incremental backup for `use_embedded_backup_restore: true` fix [735](https://github.com/Altinity/clickhouse-backup/issues/735)
- added `GCS_CHUNK_SIZE` config parameter, try to speed up GCS upload fix [874](https://github.com/Altinity/clickhouse-backup/pull/874), thanks @dermasmid
- added `--remote-backup` cli parameter to `tables` command and `GET /backup/table`, fix [778](https://github.com/Altinity/clickhouse-backup/issues/778)
- added `rbac_always_backup: true` option to default config, will create backup for RBAC objects automatically, restore still require `--rbac` to avoid destructive actions, fix [793](https://github.com/Altinity/clickhouse-backup/issues/793)
- added `rbac_conflict_resolution: recreate` option for RBAC object name conflicts during restore, fix [851](https://github.com/Altinity/clickhouse-backup/issues/851)
- added `upload_max_bytes_per_seconds` and `download_max_bytes_per_seconds` config options to allow throttling without CAP_SYS_NICE, fix [817](https://github.com/Altinity/clickhouse-backup/issues/817)
- added `clickhouse_backup_in_progress_commands` metric, fix [836](https://github.com/Altinity/clickhouse-backup/issues/836)
- switched to golang 1.22
- updated all third-party SDK to latest versions
- added `clickhouse/clickhouse-server:24.3` to CI/CD

BUG FIXES
- continue `S3_MAX_PARTS_COUNT` default value from `2000` to `4000` to continue decrease memory usage for S3 
- changed minimal part size for multipart upload in CopyObject from `5Mb` to `10Mb`
- restore SQL UDF functions after restore tables
- execute `ALTER TABLE ... DROP PARTITION` instead of `DROP TABLE` for `restore` and `restore_remote` with parameters `--data --partitions=...`, fix [756](https://github.com/Altinity/clickhouse-backup/issues/756) 
- fix wrong behavior for `freeze_by_part` + `freeze_by_part_where`, fix [855](https://github.com/Altinity/clickhouse-backup/issues/855)
- apply `CLICKHOUSE_SKIP_TABLES_ENGINES` during `create` command
- fixed behavior for upload / download when .inner. table missing for `MATERIALIZED VIEW` by table pattern, fix [765](https://github.com/Altinity/clickhouse-backup/issues/765)
- fixed `ObjectDisks` + `CLICKHOUSE_USE_EMBEDDED_BACKUP_RESTORE: true` - shall skip upload object disk content, fix [799](https://github.com/Altinity/clickhouse-backup/issues/799)
- fixed connection to clickhouse-server behavior when long clickhouse-server startup time and `docker-entrypoint.d` processing, will infinitely reconnect each 5 seconds, until success, fix [857](https://github.com/Altinity/clickhouse-backup/issues/857)
- fixed `USE_EMBEDDED_BACKUP_RESTORE=true` behavior to allow using backup disk with type `local`, fix [882](https://github.com/Altinity/clickhouse-backup/issues/882)
- fixed wrong list command behavior, it shall scann all `system.disks` path not only default disk to find partially created backups, fix [873](https://github.com/Altinity/clickhouse-backup/issues/873)
- fixed create `--rbac` behavior, don't create access folder if no RBAC objects are present
- fixed behavior when `system.disks` contains disk which not present in any `storage_policies`, fix [845](https://github.com/Altinity/clickhouse-backup/issues/845)

# v2.4.35
IMPROVEMENTS
- set part size for `s3:CopyObject` minimum 128Mb, look details https://repost.aws/questions/QUtW2_XaALTK63wv9XLSywiQ/s3-sync-command-is-slow-to-start-on-some-data

# v2.4.34
BUG FIXES
- fixed wrong behavior for CLICKHOUSE_SKIP_TABLES_ENGINES for engine=EngineName without parameters

# v2.4.33
BUG FIXES
- fixed wrong anonymous authorization for serviceAccount in GCS, added `GCS_SKIP_CREDENTIALS` fix [848](https://github.com/Altinity/clickhouse-backup/issues/848), fix [847](https://github.com/Altinity/clickhouse-backup/pull/847), thanks @sanadhis

# v2.4.32
IMPROVEMENTS
- added ability to make custom endpoint for `GCS`, fix [837](https://github.com/Altinity/clickhouse-backup/pull/837), thanks @sanadhis 

BUG FIXES
- fixed wrong config validation for `object_disk_path` even when no object disk present in backup during `restore`, fix [842](https://github.com/Altinity/clickhouse-backup/issues/842)

# v2.4.31
IMPROVEMENTS
- added `check_sum_algorithm` parameter for `s3` config section with "" default value, to avoid useless CPU usage during upload to `S3` storage, additional fix [829](https://github.com/Altinity/clickhouse-backup/issues/829) 
- `upload` will delete local backup if upload successful, fix [834](https://github.com/Altinity/clickhouse-backup/issues/834) 

BUG FIXES
- fixed miss checksum for CopyObject in `s3`, fix [835](https://github.com/Altinity/clickhouse-backup/issues/835), affected 2.4.30
- fixed wrong behavior for `restore --rbac-only` and `restore --rbac` for backups which not contains any schema, fix [832](https://github.com/Altinity/clickhouse-backup/issues/832)

# v2.4.30
BUG FIXES
- fixed `download` command corner cases for increment backup for tables with projections, fix [830](https://github.com/Altinity/clickhouse-backup/issues/830)
- added more informative error during try to `restore` not exists local backup
- fixed `upload` command for S3 when object lock policy turned on, fix [829](https://github.com/Altinity/clickhouse-backup/issues/829)

# v2.4.29
IMPROVEMENTS
- added `AZBLOB_DEBUG` environment and `debug` config parameter in `azblob` section

BUG FIXES
- force set `RefCount` to 0 during `restore` for parts in S3/GCS over S3/Azure disks, for properly works DROP TABLE / DROP DATABASE
- use `os.Link` instead `os.Rename` for ClickHouse 21.4+, to properly create backup object disks
- ignore `frozen_metadata` during, create, upload, download and restore commands, fix [826](https://github.com/Altinity/clickhouse-backup/issues/826)
- `allow_parallel: true` doesn't work after execute list command, fix [827](https://github.com/Altinity/clickhouse-backup/issues/827)
- fixed corner cases, when disk has encrypted type and underlying disk is object storage 

# v2.4.28
IMPROVEMENT
- refactoring `watch` command, after https://github.com/Altinity/clickhouse-backup/pull/804
BUG FIXES
- fixed deletion for `object_disk_path` and `embedded` backups, after `upload` to properly respect `backups_to_keep_remote`

# v2.4.27
BUG FIXES
- fixed deletion for `object_disk_path` (all backups with S3, GCS over S3, AZBLOB disks from 2.4.0 to2.4.25 didn't properly delete their data from backup bucket)

# v2.4.26
IMPROVEMENTS
- improved re-balance disk during download if disk does not exist in `system.disks`. Use least used for `local` disks and `random` for object disks, fix [561](https://github.com/Altinity/clickhouse-backup/issues/561)

BUG FIXES
- fixed regression `check_parts_columns` for Enum types (2.4.24+), fix [823](https://github.com/Altinity/clickhouse-backup/issues/823)
- properly applying marcos to `object_disk_path` during `delete`

# v2.4.25
BUG FIXES
- fixed `--restore-table-mapping` corner cases for when a destination database contains special characters, fix [820](https://github.com/Altinity/clickhouse-backup/issues/820)

# v2.4.24
BUG FIXES
- fixed `check_parts_columns` corner cases for `AggregateFunction` and `SimpleAggregateFunction` versioning, fix [819](https://github.com/Altinity/clickhouse-backup/issues/819)

# v2.4.23
IMPROVEMENTS
- refactored of `restore` command to allow parallel execution of `ALTER TABLE ... ATTACH PART` and improve parallelization of CopyObject during restore.

# v2.4.22
BUG FIXES
- changed `S3_MAX_PARTS_COUNT` default value from `256` to `2000` to fix memory usage for s3 which increased for 2.4.16+

# v2.4.21
BUG FIXES
- refactored execution UpdateBackupMetrics, to avoid context canceled error, fix [814](https://github.com/Altinity/clickhouse-backup/issues/814)

# v2.4.20
IMPROVEMENTS
- refactored of `create` command to allow parallel execution of `FREEZE` and `UNFREEZE` and table level parallelization `object_disk.CopyObject`
- added `CLICKHOUSE_MAX_CONNECTIONS` config parameter to allow parallel execution `FREEZE` / `UNFREEZE`
- change `go.mod` to allow `GO111MODULE=on go install github.com/Altinity/clickhouse-backup/v2/cmd/clickhouse-backup@latest`

# v2.4.19
BUG FIXES
- use single `s3:CopyObject` call instead `s3:CreateMultipartUpload+s3:UploadCopyPart+s3:CompleteMultipartUpload` for files with size less 5Gb

# v2.4.18
BUG FIXES
- removed `HeadObject` request to calculate source key size in `CopyObject`, to allow cross region S3 disks backup, fix [813](https://github.com/Altinity/clickhouse-backup/issues/813)
- make optional `/backup/kill` query parameter `command` and optional arguments for `kill` command handled via `/backup/actions`, if omitted then will kill first command in "In progress" status, fix [808](https://github.com/Altinity/clickhouse-backup/issues/808) 

# v2.4.17
BUG FIXES
- skip `CopyObject` execution for keys which have zero sizes, to allow properly backup `S3`, `GCS over S3` and `Azure` disks

# v2.4.16
BUG FIXES
- increased `AZBLOB_TIMEOUT` to 4h, instead 15m to allow downloading long size data parts 
- changed `S3_MAX_PARTS_COUNT` default from `5000` to `256` and minimal `S3_PART_SIZE` from 5Mb to 25Mb from by default to improve speedup S3 uploading / downloading 
 
# v2.4.15
BUG FIXES
- fixed `create` and `restore` command for ReplicatedMergeTree tables with `frozen_metadata.txt` parsing

# v2.4.14
IMPROVEMENTS
- refactored `semaphore.NewWeighted()` to `errgroup.SetLimit()`
- added parallelization to `create` and `restore` command during call `CopyObject` 

# v2.4.13
BUG FIXES
- fixed `object_disk.CopyObject` during restore to allow use properly S3 endpoint
- fixed AWS IRSA environments handler, fix [798](https://github.com/Altinity/clickhouse-backup/issues/798)

# v2.4.12
BUG FIXES
- fixed `object_disk.CopyObject` to use simple `CopyObject` call, instead of multipart for zero object size, for backup S3 disks

# v2.4.11
BUG FIXES
- fixed `CopyObject` multipart upload complete Parts must be ordered by part number, for backup S3 disks

# v2.4.10
IMPROVEMENTS
- updated go modules to latest versions
- added `S3_REQUEST_PAYER` config parameter, look https://docs.aws.amazon.com/AmazonS3/latest/userguide/RequesterPaysBuckets.html for details, fix [795](https://github.com/Altinity/clickhouse-backup/issues/795)

# v2.4.9
BUG FIXES
- fixed list remote command date parsing for all `remote_storage: custom` integration examples
- `clickhouse-backup` should not fail when `--rbac` used but rbac object is not present in backup, but it should log warnings/errors, partial fix [793](https://github.com/Altinity/clickhouse-backup/issues/793)

# v2.4.8
BUG FIXES
- fixed Object Disks path parsing from config, remove unnecessary "/"
- if `S3_ACL` is empty then will not use ACL in PutObject, fix [785](https://github.com/Altinity/clickhouse-backup/issues/785) 

# v2.4.7
BUG FIXES
- `--partitions=(v1,'v2')` could calculate wrong partition expression if `system.columns` will return fields in different order than they described in PARTITION BY clause, fix [791](https://github.com/Altinity/clickhouse-backup/issues/791)

# v2.4.6
IMPROVEMENTS
- make 'kopia' custom scripts really increment fix [781](https://github.com/Altinity/clickhouse-backup/issues/781) 
- added `force_http` and improve retries in GCS upload [784](https://github.com/Altinity/clickhouse-backup/pull/784), thanks @minguyen9988

BUG FIXES
- added `Array(Tuple())` to exclude list for `check_parts_columns:true`, fix [789](https://github.com/Altinity/clickhouse-backup/issues/789)
- fixed `delete remote` command for s3 buckets with enabled versioning, fix [782](https://github.com/Altinity/clickhouse-backup/issues/782)
- fixed panic during create integration tables when `API_LISTEN` doesn't contain ":" character, fix [790](https://github.com/Altinity/clickhouse-backup/issues/790)

# v2.4.5
BUG FIXES
- added aws.LogResponse for `S3_DEBUG`  (affected 2.4.4+ versions)

# v2.4.4
BUG FIXES
- removed `aws.LogResponseWithBody` for `S3_DEBUG` to avoid too many logs (affected 2.4.0+ versions)

# v2.4.3
IMPROVEMENTS
- added `list` command to API /backup/actions, fix [772](https://github.com/Altinity/clickhouse-backup/issues/772)

BUG FIXES
- fixed behavior for `restore_as_attach: true` for non-replicated MergeTree, fix [773](https://github.com/Altinity/clickhouse-backup/issues/773)
- tables with `ENGINE=Dictionary` shall create after all `dictionaries` to avoid retry, fix [771](https://github.com/Altinity/clickhouse-backup/issues/771)

# v2.4.2
IMPROVEMENTS
- added `cpu_nice_priority` and `io_nice_priority` to config, which allow us to throttle CPU and IO usage for the whole `clickhouse-backup` process, fix [757](https://github.com/Altinity/clickhouse-backup/issues/757)

BUG FIXES
- fixed restore for object disk frozen_metadata.txt, fix [752](https://github.com/Altinity/clickhouse-backup/issues/752)
- fixed more corner cases for `check_parts_columns: true`, fix [747](https://github.com/Altinity/clickhouse-backup/issues/747)
- fixed applying macros to s3 endpoint in object disk during restoring embedded backups, fix [750](https://github.com/Altinity/clickhouse-backup/issues/750)
- rewrote `GCS` clients pool, set default `GCS_CLIENT_POOL_SIZE` as `max(upload_concurrency, download_concurrency) * 3` to avoid stuck, fix [753](https://github.com/Altinity/clickhouse-backup/pull/753), thanks @minguyen-jumptrading

# v2.4.1
IMPROVEMENTS
- switched to go-1.21
- added clickhouse-server:23.8 for integration and testflows tests
- added `FTP_SKIP_TLS_VERIFY` config option fix [742](https://github.com/Altinity/clickhouse-backup/issues/742)

BUG FIXES
- fixed calculation part size for `S3` and buffer size for `Azure` to avoid errors for upload big files, fix [739](https://github.com/Altinity/clickhouse-backup/issues/739) thanks @rodrigargar
- fixed GetFileReader for SSE encryption in `S3`, again fix [709](https://github.com/Altinity/clickhouse-backup/issues/709)

# v2.4.0
IMPROVEMENTS
- first implementation for properly backup S3/GCS/Azure disks, support server-side copy to back up bucket during `clickhouse-backup` create and during `clickhouse-backup restore`, requires add `object_disk_path` to `s3`,`gcs`,`azblob` section, fix [447](https://github.com/Altinity/clickhouse-backup/issues/447)
- implementation blocklist for table engines during backup / download / upload / restore [537](https://github.com/Altinity/clickhouse-backup/issues/537)
- restore RBAC / configs, refactoring restart clickhouse-server via `sql:SYSTEM SHUTDOWN` or `exec:systemctl restart clickhouse-server`, add `--rbac-only` and `--configs-only` options to `create`, `upload`, `download`, `restore` command. fix [706]https://github.com/Altinity/clickhouse-backup/issues/706
- Backup/Restore RBAC related objects from Zookeeper via direct connection to zookeeper/keeper, fix [604](https://github.com/Altinity/clickhouse-backup/issues/604)
- added `SHARDED_OPERATION_MODE` option, to easily create backup for sharded cluster, available values `none` (no sharding), `table` (table granularity), `database` (database granularity), `first-replica` (on the lexicographically sorted first active replica), thanks @mskwon, fix [639](https://github.com/Altinity/clickhouse-backup/issues/639), fix [648](https://github.com/Altinity/clickhouse-backup/pull/648)
- added support for `compression_format: none` for upload and download backups created with `--rbac` / `--rbac-only` or `--configs` / `--configs-only` options, fix [713](https://github.com/Altinity/clickhouse-backup/issues/713)
- added support for s3 `GLACIER` storage class, when GET return error, then, it requires 5 minutes per key and restore could be slow. Use `GLACIER_IR`, it looks more robust, fix [614](https://github.com/Altinity/clickhouse-backup/issues/614)
- restore functions via `CREATE OR REPLACE` for more atomic behavior
- prepared to make `./tests/integration/` test parallel execution fix [721](https://github.com/Altinity/clickhouse-backup/issues/721)
- touch `/var/lib/clickhouse/flags/force_drop_table` before every DROP TABLE execution, fix [683](https://github.com/Altinity/clickhouse-backup/issues/683)
- added support connection pool for Google Cloud Storage, `GCS_CLIENT_POOL_SIZE`, fix [724](https://github.com/Altinity/clickhouse-backup/issues/724)

BUG FIXES
- fixed possible create backup failures during UNFREEZE not exists tables, affected 2.2.7+ version, fix [704](https://github.com/Altinity/clickhouse-backup/issues/704)
- fixed too strict `system.parts_columns` check when backup creates, exclude `Enum` and `Tuple (JSON)` and `Nullable(Type)` vs `Type` corner cases, fix [685](https://github.com/Altinity/clickhouse-backup/issues/685), fix [699](https://github.com/Altinity/clickhouse-backup/issues/699)  
- fixed `--rbac` behavior when /var/lib/clickhouse/access not exists
- fixed `skip_database_engines` behavior
- fixed `skip_databases` behavior during restore for corner case `db.prefix*` and corner cases when conflict with `--tables="*pattern.*"`, fix [663](https://github.com/Altinity/clickhouse-backup/issues/663) 
- fixed S3 head object Server Side Encryption parameters, fix [709](https://github.com/Altinity/clickhouse-backup/issues/709) 

# v2.3.2
BUG FIXES
- fix error when `backups_to_keep_local: -1`, fix [698](https://github.com/Altinity/clickhouse-backup/issues/698)
- minimal value for `download_concurrency` and `upload_concurrency` 1, fix [688](https://github.com/Altinity/clickhouse-backup/issues/688)
- do not create UDF when use --data flag, fix [697](https://github.com/Altinity/clickhouse-backup/issues/697)

# v2.3.1
IMPROVEMENTS
- add support `use_environment_credentials` option inside `clickhouse-server` backup object disk definition, fix [691](https://github.com/Altinity/clickhouse-backup/issues/691)
- add but skip tests for `azure_blob_storage` backup disk for `use_embbeded_backup_restore: true`, it works, but slow, look https://github.com/ClickHouse/ClickHouse/issues/52088 for details

BUG FIXES
- fix static build for FIPS compatible mode fix [693](https://github.com/Altinity/clickhouse-backup/issues/693)
- complete success/failure server callback notification even when the main context canceled, fix [680](https://github.com/Altinity/clickhouse-backup/pull/680)
- `clean` command will not return error when shadow directory not exists, fix [686](https://github.com/Altinity/clickhouse-backup/issues/686)

# v2.3.0
IMPROVEMENTS
- add FIPS compatible builds and examples, fix [656](https://github.com/Altinity/clickhouse-backup/issues/656), fix [674](https://github.com/Altinity/clickhouse-backup/issues/674)
- improve support for `use_embedded_backup_restore: true`, applied ugly workaround in test to avoid https://github.com/ClickHouse/ClickHouse/issues/43971, and applied restore workaround to resolve https://github.com/ClickHouse/ClickHouse/issues/42709
- migrate to `clickhouse-go/v2`, fix [540](https://github.com/Altinity/clickhouse-backup/issues/540), close [562](https://github.com/Altinity/clickhouse-backup/pull/562)
- add documentation for `AWS_ARN_ROLE` and `AWS_WEB_IDENTITY_TOKEN_FILE`, fix [563](https://github.com/Altinity/clickhouse-backup/issues/563)

BUG FIXES
- hotfix wrong empty files when disk_mapping contains don't exist during creation, affected 2.2.7 version, look details [676](https://github.com/Altinity/clickhouse-backup/issues/676#issue-1771732489) 
- add `FTP_ADDRESS` and `SFTP_PORT` in Default config Readme.md section fix [668](https://github.com/Altinity/clickhouse-backup/issues/668)
- when use `--tables=db.materialized_view` pattern, then create/restore backup also for `.inner.materialized_view` or `.inner_id.uuid`, fix [613](https://github.com/Altinity/clickhouse-backup/issues/613)

# v2.2.8
BUG FIXES
- hotfix wrong empty files when disk_mapping contains don't exist during creation, affected 2.2.7 version, look details [676](https://github.com/Altinity/clickhouse-backup/issues/676#issue-1771732489)

# v2.2.7
IMPROVEMENTS
- Auto-tuning concurrency and buffer size related parameters depending on the remote storage type, fix [658](https://github.com/Altinity/clickhouse-backup/issues/658)
- add `CLICKHOUSE_BACKUP_MUTATIONS` and `CLICKHOUSE_RESTORE_AS_ATTACH` config options to allow backup and properly restore table with `system.mutations` where is_done=0 status. fix [529](https://github.com/Altinity/clickhouse-backup/issues/529)
- add `CLICKHOUSE_CHECK_PARTS_COLUMNS` config option and `--skip-check-parts-column` CLI parameter to `watch`, `create` and `create_remote` commands to disallow backup with inconsistent column data types fix [529](https://github.com/Altinity/clickhouse-backup/issues/529)
- add test coverage reports for unit, testflows and integration tests, fix [644](https://github.com/Altinity/clickhouse-backup/issues/644)
- use UNFREEZE TABLE in ClickHouse after backup finished to allow s3 and other object storage disks to unlock and delete remote keys during merge, fix [423](https://github.com/Altinity/clickhouse-backup/issues/423)

BUG FIXES
- apply `SETTINGS check_table_dependencies=0` to `DROP DATABASE` statement, when pass `--ignore-dependencies` together with `--rm` in `restore` command, fix [651](https://github.com/Altinity/clickhouse-backup/issues/651)
- add support for masked secrets for ClickHouse 23.3+, fix [640](https://github.com/Altinity/clickhouse-backup/issues/640)

# v2.2.6
BUG FIXES
- fix panic for resume upload after restart API server for boolean parameters, fix [653](https://github.com/Altinity/clickhouse-backup/issues/653)
- apply `SETTINGS check_table_dependencies=0` to `DROP DATABASE` statement, when pass `--ignore-dependencies` together with `--rm` in `restore` command, fix [651](https://github.com/Altinity/clickhouse-backup/issues/651) 

# v2.2.5
BUG FIXES
- fix error after restart API server for boolean parameters, fix [646](https://github.com/Altinity/clickhouse-backup/issues/646)
- fix corner cases when `restore_schema_on_cluster: cluster`, fix [642](https://github.com/Altinity/clickhouse-backup/issues/642), error happens from 2.2.0 to 2.2.4
- fix `Makefile` targets `build-docker` and `build-race-docker` for old clickhouse-server version
- fix typo `retries_pause` config definition in a `general` config section

# v2.2.4
BUG FIXES
- fix wrong deletion on S3 for versioned buckets, use s3.HeadObject instead of s3.GetObjectAttributes, fix [643](https://github.com/Altinity/clickhouse-backup/pull/643)

# v2.2.3
BUG FIXES
- fix wrong parameters parsing from *.state file for resumable upload \ download after restart, fix [641](https://github.com/Altinity/clickhouse-backup/issues/641)

# v2.2.2
IMPROVEMENTS
- add `callback` parameter to upload, download, create, restore API endpoints, fix [636](https://github.com/Altinity/clickhouse-backup/pull/636)

BUG FIXES
- add `system.macros` could be applied to `path` config section to ReadMe.md, fix [638](https://github.com/Altinity/clickhouse-backup/issues/638)
- fix connection leaks for S3 versioned buckets during execution upload and delete command, fix [637](https://github.com/Altinity/clickhouse-backup/pull/637)

# v2.2.1
IMPROVEMENTS
- add additional server-side encryption parameters to s3 config section, fix [619](https://github.com/Altinity/clickhouse-backup/issues/619)
- `restore_remote` will not return error when backup already exists in local storage during download check, fix [625](https://github.com/Altinity/clickhouse-backup/issues/625)

BUG FIXES
- fix error after restart API server when .state file present in backup folder, fix [623](https://github.com/Altinity/clickhouse-backup/issues/623)
- fix upload / download files from projections multiple times, cause  backup create wrong create *.proj as separate data part, fix [622](https://github.com/Altinity/clickhouse-backup/issues/622)

# v2.2.0
IMPROVEMENTS
- switch to go 1.20
- after API server startup, if `/var/lib/clickhouse/backup/*/(upload|download).state` present, then operation will continue in background, fix [608](https://github.com/Altinity/clickhouse-backup/issues/608)
- make `use_resumable_state: true` behavior for `upload` and `download`, fix [608](https://github.com/Altinity/clickhouse-backup/issues/608) 
- improved behavior `--partitions` parameter, for cases when PARTITION BY clause return hashed value instead of numeric prefix for `partition_id` in `system.parts`, fix [602](https://github.com/Altinity/clickhouse-backup/issues/602) 
- apply `system.macros` values when use `restore_schema_on_cluster` and replace cluster name in engine=Distributed tables, fix [574](https://github.com/Altinity/clickhouse-backup/issues/574) 
- switch S3 storage backend to https://github.com/aws/aws-sdk-go-v2/, fix [534](https://github.com/Altinity/clickhouse-backup/issues/534)
- added `S3_OBJECT_LABLES` and `GCS_OBJECT_LABELS` to allow setting each backup object metadata during upload fix [588](https://github.com/Altinity/clickhouse-backup/issues/588)
- added `clickhouse-keeper` as zookeeper replacement for integration test during reproducing [416](https://github.com/Altinity/clickhouse-backup/issues/416)
- decrease memory buffers for S3 and GCS, change default value for `upload_concurrency` and `download_concurrency` to `round(sqrt(MAX_CPU / 2))`, fix [539](https://github.com/Altinity/clickhouse-backup/issues/539)
- added ability to set up custom storage class for GCS and S3 depends on backupName pattern, fix [584](https://github.com/Altinity/clickhouse-backup/issues/584)

BUG FIXES
- fix ssh connection leak for SFTP remote storage, fix [578](https://github.com/Altinity/clickhouse-backup/issues/578)
- fix wrong Content-Type header, fix [605](https://github.com/Altinity/clickhouse-backup/issues/605)
- fix wrong behavior for `download` with `--partitions` fix [606](https://github.com/Altinity/clickhouse-backup/issues/606) 
- fix wrong size of backup in list command if upload or download was break and resume, fix [526](https://github.com/Altinity/clickhouse-backup/issues/526)
- fix `_successful_` and `_failed_` issue related to metrics counter, happens after 2.1.0, fix [589](https://github.com/Altinity/clickhouse-backup/issues/589)
- fix wrong calculation date of last remote backup during startup
- fix wrong duration, status for metrics after 2.1.0 refactoring, fix [599](https://github.com/Altinity/clickhouse-backup/issues/599)
- fix panic on `LIVE VIEW` tables with option `--restore-database-mapping db:db_new` enabled, thanks @php53unit

# v2.1.3
IMPROVEMENTS
- during upload sort tables descending by `total_bytes` if this field present 
- improve ReadMe.md add description for all CLI commands and parameters
- add `use_resumable_state` to config to allow default resumable behavior in `create_remote`, `upload`, `restore_remote` and `download` commands, fix [576](https://github.com/Altinity/clickhouse-backup/issues/576)

BUG FIXES
- fix `--watch-backup-name-template` command line parsing, overridden after config reload, fix [548](https://github.com/Altinity/clickhouse-backup/issues/548)
- fix wrong regexp, when `restore_schema_on_cluster: cluster_name`, fix [552](https://github.com/Altinity/clickhouse-backup/issues/552)
- fix wrong `clean` command and API behavior, fix [533](https://github.com/Altinity/clickhouse-backup/issues/533)
- fix getMacro usage in Examples for backup / restore sharded cluster.
- fix deletion files from S3 versioned bucket, fix [555](https://github.com/Altinity/clickhouse-backup/issues/555)
- fix `--restore-database-mapping` behavior for `ReplicatedMergeTree` (replace database name in a replication path) and `Distributed` (replace database name in underlying table) tables, fix [547](https://github.com/Altinity/clickhouse-backup/issues/547)
- `MaterializedPostgreSQL` doesn't support FREEZE, fix [550](https://github.com/Altinity/clickhouse-backup/issues/550), see also https://github.com/ClickHouse/ClickHouse/issues/32902, https://github.com/ClickHouse/ClickHouse/issues/44252
- `create` and `restore` commands will respect `skip_tables` config options and `--table` cli parameter, to avoid creating unnecessary empty databases, fix [583](https://github.com/Altinity/clickhouse-backup/issues/583)
- fix `watch` unexpected connection closed behavior, fix [568](https://github.com/Altinity/clickhouse-backup/issues/568)
- fix `watch` validation parameters corner cases, close [569](https://github.com/Altinity/clickhouse-backup/pull/569)
- fix `--restore-database-mapping` behavior for `ATTACH MATERIALIZED VIEW`, `CREATE VIEW` and `restore --data` corner cases, fix [559](https://github.com/Altinity/clickhouse-backup/issues/559)

# v2.1.2
IMPROVEMENTS
- add `watch` description to Examples.md

BUG FIXES
- fix panic when use `--restore-database-mapping=db1:db2`, fix [545](https://github.com/Altinity/clickhouse-backup/issues/545)
- fix panic when use `--partitions=XXX`, fix [544](https://github.com/Altinity/clickhouse-backup/issues/545)

# v2.1.1
BUG FIXES
- return `bash` and `clickhouse` user group to `Dockerfile` image short, fix [542](https://github.com/Altinity/clickhouse-backup/issues/542)

# v2.1.0
IMPROVEMENTS
- complex refactoring to use contexts, `AWS` and `SFTP` storage are not fully supported
- complex refactoring for logging to avoid race condition when change log level during config reload
- improve kubernetes example for adjust incremental backup, fix [523](https://github.com/Altinity/clickhouse-backup/issues/523)
- add storage independent retries policy, fix [397](https://github.com/Altinity/clickhouse-backup/issues/397)
- add `clickhouse-backup-full` docker image with integrated `kopia`, `rsync`, `restic` and `clickhouse-local`, fix [507](https://github.com/Altinity/clickhouse-backup/issues/507)
- implement `GET /backup/kill?command=XXX` API to allow kill, fix [516](https://github.com/Altinity/clickhouse-backup/issues/516)  
- implement `kill "full command"` in `POST /backup/actions` handler, fix [516](https://github.com/Altinity/clickhouse-backup/issues/516)
- implement `watch` in `POST /backup/actions` handler API and CLI command, fix [430](https://github.com/Altinity/clickhouse-backup/issues/430)
- implement `clickhouse-backup server --watch` to allow server start watch after start, fix [430](https://github.com/Altinity/clickhouse-backup/issues/430)
- update metric `last_{create|create_remote|upload}_finish` metrics values during API server startup, fix [515](https://github.com/Altinity/clickhouse-backup/issues/515)
- implement `clean_remote_broken` command and `POST /backup/clean/remote_broken` API request, fix [520](https://github.com/Altinity/clickhouse-backup/issues/520)
- add metric `number_backups_remote_broken` to calculate broken remote backups, fix [530](https://github.com/Altinity/clickhouse-backup/issues/530)

BUG FIXES
- fix `keep_backups_remote` behavior for recursive incremental sequences, fix [525](https://github.com/Altinity/clickhouse-backup/issues/525)
- for `restore` command call `DROP DATABASE IF EXISTS db SYNC` when pass `--schema` and `--drop` together, fix [514](https://github.com/Altinity/clickhouse-backup/issues/514)
- close persistent connections for remote backup storage after command execution, fix [535](https://github.com/Altinity/clickhouse-backup/issues/535)
- lot of typos fixes
- fix all commands was always return `200` status (expect errors) and ignore status which passed from application code in API server 

# v2.0.0
IMPROVEMENTS
- implements `remote_storage: custom`, which allow us to adopt any external backup system like `restic`, `kopia`, `rsync`, rclone etc. fix [383](https://github.com/Altinity/clickhouse-backup/issues/383)
- add example workflow how to make backup / restore on sharded cluster, fix [469](https://github.com/Altinity/clickhouse-backup/discussions/469)
- add `use_embedded_backup_restore` to allow `BACKUP` and `RESTORE` SQL commands usage, fix [323](https://github.com/Altinity/clickhouse-backup/issues/323), need 22.7+ and resolve https://github.com/ClickHouse/ClickHouse/issues/39416
- add `timeout` to `azure` config `AZBLOB_TIMEOUT` to allow download with bad network quality, fix [467](https://github.com/Altinity/clickhouse-backup/issues/467)
- switch to go 1.19
- refactoring to remove legacy `storage` package
- add `table` parameter to `tables` cli command and `/backup/tables` API handler, fix [367](https://github.com/Altinity/clickhouse-backup/issues/367)
- add `--resumable` parameter to `create_remote`, `upload`, `restore_remote`, `donwload` commands to allow resuming upload or download after break. Ignored for `remote_storage: custom`, fix [207](https://github.com/Altinity/clickhouse-backup/issues/207)
- add `--ignore-dependencies` parameter to `restore` and `restore_remote`, to allow drop object during restore schema on server where schema objects already exist and contain dependencies which not present in backup, fix [455](https://github.com/Altinity/clickhouse-backup/issues/455)
- add `restore --restore-database-mapping=<originDB>:<targetDB>[,<...>]`, fix [269](https://github.com/Altinity/clickhouse-backup/issues/269), thanks @mojerro

BUG FIXES
- fix wrong upload / download behavior for `compression_format: none` and `remote_storage: ftp`

# v1.6.2
IMPROVEMENTS
- add Azure to every CI/CD run, testing with `Azurite`

BUG FIXES
- fix azblob.Walk with recursive=True, for properly delete remote backups

# v1.6.1
BUG FIXES
- fix system.macros detect query

# v1.6.0
IMPROVEMENTS
- add `storage_class` (GCS_STORAGE_CLASS) support for `remote_storage: gcs` fix [502](https://github.com/Altinity/clickhouse-backup/issues/502)
- upgrade aws golang sdk and gcp golang sdk to latest versions

# v1.5.2
IMPROVEMENTS
- switch to go 1.19
- refactoring to remove legacy `storage` package

# v1.5.1
BUG FIXES
- properly execute `CREATE DATABASE IF NOT EXISTS ... ON CLUSTER` when setup `restore_schema_on_cluster`, fix [486](https://github.com/Altinity/clickhouse-backup/issues/486)

# v1.5.0
IMPROVEMENTS 
- try to improve implementation `check_replicas_before_attach` configuration to avoid concurrently ATTACH PART execution during `restore` command on multi-shard cluster, fix [474](https://github.com/Altinity/clickhouse-backup/issues/474)
- add `timeout` to `azure` config `AZBLOB_TIMEOUT` to allow download with bad network quality, fix [467](https://github.com/Altinity/clickhouse-backup/issues/467)

# v1.4.9
BUG FIXES
- fix `download` behavior for parts which contains special characters in name, fix [462](https://github.com/Altinity/clickhouse-backup/issues/462)

# v1.4.8
IMPROVEMENTS
- add `check_replicas_before_attach` configuration to avoid concurrent ATTACH PART execution during `restore` command on multi-shard cluster, fix [474](https://github.com/Altinity/clickhouse-backup/issues/474)
- allow a backup list when clickhouse server offline, fix [476](https://github.com/Altinity/clickhouse-backup/issues/476)
- add `use_custom_storage_class` (`S3_USE_CUSTOM_STORAGE_CLASS`) option to `s3` section, thanks @realwhite

BUG FIXES
- resolve `{uuid}` marcos during restore for `ReplicatedMergeTree` table and ClickHouse server 22.5+, fix [466](https://github.com/Altinity/clickhouse-backup/issues/466)

# v1.4.7
IMPROVEMENTS
- PROPERLY restore to default disk if disks are not found on destination clickhouse server, fix [457](https://github.com/Altinity/clickhouse-backup/issues/457)

# v1.4.6
BUG FIXES
- fix infinite loop `error can't acquire semaphore during Download: context canceled`, and `error can't acquire semaphore during Upload: context canceled` all 1.4.x users recommend upgrade to 1.4.6

# v1.4.5
IMPROVEMENTS
- add `CLICKHOUSE_FREEZE_BY_PART_WHERE` option which allow freezes by part with WHERE condition, thanks @vahid-sohrabloo 

# v1.4.4
IMPROVEMENTS
- download and restore to default disk if disks are not found on destination clickhouse server, fix [457](https://github.com/Altinity/clickhouse-backup/issues/457)

# v1.4.3
IMPROVEMENTS
- add `API_INTEGRATION_TABLES_HOST` option to allow using DNS name in integration tables system.backup_list, system.backup_actions

BUG FIXES
- fix `upload_by_part: false` max file size calculation, fix [454](https://github.com/Altinity/clickhouse-backup/issues/454)

# v1.4.2
BUG FIXES
- fix `--partitions` parameter parsing, fix [425](https://github.com/Altinity/clickhouse-backup/issues/425)

# v1.4.1
BUG FIXES
- fix upload data go routines waiting, expect the same upload speed as 1.3.2

# v1.4.0
IMPROVEMENTS
- add `S3_ALLOW_MULTIPART_DOWNLOAD` to config, to improve download speed, fix [431](https://github.com/Altinity/clickhouse-backup/issues/431)
- add support backup/restore [user defined functions](https://clickhouse.com/docs/en/sql-reference/statements/create/function), fix [420](https://github.com/Altinity/clickhouse-backup/issues/420)
- add `clickhouse_backup_number_backups_remote`, `clickhouse_backup_number_backups_local`, `clickhouse_backup_number_backups_remote_expected`,`clickhouse_backup_number_backups_local_expected` prometheus metric, fix [437](https://github.com/Altinity/clickhouse-backup/issues/437)
- add ability to apply `system.macros` values to `path` field in all types of `remote_storage`, fix [438](https://github.com/Altinity/clickhouse-backup/issues/438) 
- use all disks for upload and download for multi-disk volumes in parallel when `upload_by_part: true` fix [#400](https://github.com/Altinity/clickhouse-backup/issues/400) 

BUG FIXES
- fix wrong warning for .gz, .bz2, .br archive extensions during download, fix [441](https://github.com/Altinity/clickhouse-backup/issues/441)

# v1.3.2
IMPROVEMENTS
- add TLS certificates and TLS CA support for clickhouse connections, fix [410](https://github.com/Altinity/clickhouse-backup/issues/410)
- switch to go 1.18
- add clickhouse version 22.3 to integration tests
- add `S3_MAX_PARTS_COUNT` and `AZBLOB_MAX_PARTS_COUNT` for properly calculate buffer sizes during upload and download for custom S3 implementation like Swift
- add multithreading GZIP implementation

BUG FIXES
- fix [406](https://github.com/Altinity/clickhouse-backup/issues/406), properly handle `path` for S3, GCS for cases when it begins from "/"
- fix [409](https://github.com/Altinity/clickhouse-backup/issues/409), avoid delete partially uploaded backups via `backups_keep_remote` option
- fix [422](https://github.com/Altinity/clickhouse-backup/issues/422), avoid cache broken (partially uploaded) remote backup metadata.
- fix [404](https://github.com/Altinity/clickhouse-backup/issues/404), properly calculate S3_PART_SIZE to avoid freeze after 10000 multi parts uploading, properly handle error when upload and download go-routine failed to avoid pipe stuck 

# v1.3.1

IMPROVEMENTS
- fix [387](https://github.com/Altinity/clickhouse-backup/issues/387#issuecomment-1034648447), improve documentation related to memory and CPU usage

BUG FIXES
- fix [392](https://github.com/Altinity/clickhouse-backup/issues/392), correct download for a recursive sequence of diff backups when `DOWNLOAD_BY_PART` true
- fix [390](https://github.com/Altinity/clickhouse-backup/issues/390), respect skip_tables patterns during restore and skip all INFORMATION_SCHEMA related tables even skip_tables don't contain INFORMATION_SCHEMA pattern
- fix [388](https://github.com/Altinity/clickhouse-backup/issues/388), improve restore ON CLUSTER for VIEW with TO clause
- fix [385](https://github.com/Altinity/clickhouse-backup/issues/385), properly handle multiple incremental backup sequences + `BACKUPS_TO_KEEP_REMOTE`

# v1.3.0

IMPROVEMENTS
- Add `API_ALLOW_PARALLEL` to support multiple parallel execution calls for, WARNING, control command names don't try to execute multiple same commands and be careful, it could allocate much memory
  during upload / download, fix [#332](https://github.com/Altinity/clickhouse-backup/issues/332)
- Add support for `--partitions` on create, upload, download, restore CLI commands and API endpoint fix [#378](https://github.com/Altinity/clickhouse-backup/issues/378) properly implementation
  of [#356](https://github.com/Altinity/clickhouse-backup/pull/356)
- Add implementation `--diff-from-remote` for `upload` command and properly handle `required` on download command, fix [#289](https://github.com/Altinity/clickhouse-backup/issues/289)
- Add `print-config` cli command fix [#366](https://github.com/Altinity/clickhouse-backup/issues/366)
- Add `UPLOAD_BY_PART` (default: true) option for improve upload/download concurrency fix [#324](https://github.com/Altinity/clickhouse-backup/issues/324)
- Add a support ARM platform for Docker images and pre-compiled binary files, fix [#312](https://github.com/Altinity/clickhouse-backup/issues/312)
- KeepRemoteBackups should respect differential backups, fix [#111](https://github.com/Altinity/clickhouse-backup/issues/111)
- Add `SFTP_DEBUG` option, fix [#335](https://github.com/Altinity/clickhouse-backup/issues/335)
- Add the ability to restore schema `ON CLUSTER`, fix [#145](https://github.com/Altinity/clickhouse-backup/issues/145)
- Add support for encrypted disk (include s3 encrypted disks), fix [#260](https://github.com/Altinity/clickhouse-backup/issues/260)
- API Server optimization for speed of `last_backup_size_remote` metric calculation to make it async during REST API startup and after download/upload,
  fix [#309](https://github.com/Altinity/clickhouse-backup/issues/309)
- Improve `list remote` speed via local metadata cache in `$TEMP/.clickhouse-backup.$REMOTE_STORAGE`, fix [#318](https://github.com/Altinity/clickhouse-backup/issues/318)
- Add `CLICKHOUSE_IGNORE_NOT_EXISTS_ERROR_DURING_FREEZE` option, fix [#319](https://github.com/Altinity/clickhouse-backup/issues/319)
- Add support for PROJECTION, fix [#320](https://github.com/Altinity/clickhouse-backup/issues/320)
- Return `clean` cli command and API `POST /backup/clean` endpoint, fix [#379](https://github.com/Altinity/clickhouse-backup/issues/379)

BUG FIXES
- fix [#300](https://github.com/Altinity/clickhouse-backup/issues/300), allow GCP properly work with empty `GCP_PATH`
  value
- fix [#340](https://github.com/Altinity/clickhouse-backup/issues/340), properly handle errors on S3 during Walk() and
  delete old backup
- fix [#331](https://github.com/Altinity/clickhouse-backup/issues/331), properly restore tables where have table name
  with the same name as database name
- fix [#311](https://github.com/Altinity/clickhouse-backup/issues/311), properly run clickhouse-backup inside docker
  container via entrypoint
- fix [#317](https://github.com/Altinity/clickhouse-backup/issues/317), properly upload large files to Azure Blob
  Storage
- fix [#220](https://github.com/Altinity/clickhouse-backup/issues/220), properly handle total_bytes for `uint64` type
- fix [#304](https://github.com/Altinity/clickhouse-backup/issues/304), properly handle an archive extension during download instead of use config settings
- fix [#375](https://github.com/Altinity/clickhouse-backup/issues/375), properly `REMOTE_STORAGE=none` error handle
- fix [#379](https://github.com/Altinity/clickhouse-backup/issues/379), will try to clean `shadow` if `create` fail during `moveShadow`
- more precise calculation backup size during `upload`, for backups created with `--partitions`, fix bug after [#356](https://github.com/Altinity/clickhouse-backup/pull/356)
- fix `restore --rm` behavior for 20.12+ for tables which have dependent objects (like dictionary)
- fix concurrency by `FTP` creation directories during upload, reduce connection pool usage
- properly handle `--schema` parameter for show local backup size after `download`
- fix restore bug for WINDOW VIEW, thanks @zvonand

EXPERIMENTAL
- Try to add experimental support for backup `MaterializedMySQL` and `MaterializedPostgeSQL` tables, restore MySQL tables not impossible now without replace `table_name.json` to `Engine=MergeTree`,
  PostgresSQL not supported now, see https://github.com/ClickHouse/ClickHouse/issues/32902

# v1.2.4

HOT FIXES
- fix [409](https://github.com/Altinity/clickhouse-backup/issues/409), avoid delete partially uploaded backups via `backups_keep_remote` option

# v1.2.3

HOT FIXES
- fix [390](https://github.com/Altinity/clickhouse-backup/issues/390), respect skip_tables patterns during restore and skip all INFORMATION_SCHEMA related tables even skip_tables don't contain INFORMATION_SCHEMA pattern

# v1.2.2

IMPROVEMENTS
- Add REST API `POST /backup/tables/all`, fix `POST /backup/tables` to respect `CLICKHOUSE_SKIP_TABLES`

BUG FIXES
- fix [#297](https://github.com/Altinity/clickhouse-backup/issues/297), properly restore tables where have fields with the same name as table name
- fix [#298](https://github.com/Altinity/clickhouse-backup/issues/298), properly create `system.backup_actions` and `system.backup_list` integration tables for ClickHouse before 21.1
- fix [#303](https://github.com/Altinity/clickhouse-backup/issues/303), ignore leading and trailing spaces in `skip_tables` and `--tables` parameters
- fix [#292](https://github.com/Altinity/clickhouse-backup/issues/292), lock clickhouse connection pool to single connection

# v1.2.1

IMPROVEMENTS
- Add REST API integration tests

BUG FIXES
- fix [#290](https://github.com/Altinity/clickhouse-backup/issues/290)
- fix [#291](https://github.com/Altinity/clickhouse-backup/issues/291)
- fix `CLICKHOUSE_DEBUG` settings behavior (now we can see debug log from clickhouse-go)

# v1.2.0

INCOMPATIBLE CHANGES
- REST API `/backup/status` now return only the latest executed command with a status and error message

IMPROVEMENTS
- Added REST API `/backup/list/local` and `/backup/list/remote` to allow listing backup types separately
- Decreased background backup creation time via REST API `/backup/create`, during avoiding listing remote backups for update metrics value 
- Decreased backup creation time, during avoid scan whole `system.tables` when set `table` query string parameter or `--tables` cli parameter     
- Added `last` and `filter` query string parameters to REST API `/backup/actions`, to avoid pass to client long JSON documents
- Improved `FTP` remote storage parallel upload / download
- Added `FTP_CONCURRENCY` to allow, by default MAX_CPU / 2 
- Added `FTP_DEBUG` setting, to allow debug FTP commands
- Added `FTP` to CI/CD on any commit
- Added race condition check to CI/CD

BUG FIXES
- environment variable `LOG_LEVEL` now apply to `clickhouse-backup server` properly
- fix [#280](https://github.com/Altinity/clickhouse-backup/issues/280), incorrect prometheus metrics measurement for `/backup/create`, `/backup/upload`, `/backup/download`
- fix [#273](https://github.com/Altinity/clickhouse-backup/issues/273), return `S3_PART_SIZE` back, but calculates it smartly
- fix [#252](https://github.com/Altinity/clickhouse-backup/issues/252), now you can pass `last` and `filter` query string parameters
- fix [#246](https://github.com/Altinity/clickhouse-backup/issues/246), incorrect error messages when use `REMOTE_STORAGE=none`
- fix [#283](https://github.com/Altinity/clickhouse-backup/issues/283), properly handle error message from `FTP` server
- fix [#268](https://github.com/Altinity/clickhouse-backup/issues/268), properly restore legacy backup for schema without a database name

# v1.1.1

BUG FIXES
- fix broken `system.backup_list` integration table after add `required field` in https://github.com/Altinity/clickhouse-backup/pull/263
- fix [#274](https://github.com/Altinity/clickhouse-backup/issues/274) invalid `SFTP_PASSWORD` environment usage 

# v1.1.0

IMPROVEMENTS
- Added concurrency settings for upload and download, which allow loading table data in parallel for each table and each disk for multi-disk storages
- Up golang version to 1.17
- Updated go libraries dependencies to actual version (exclude azure)
- Add Clickhouse 21.8 to test matrix
- Now `S3_PART_SIZE` not restrict upload size, partSize calculate depends on `MAX_FILE_SIZE`
- improve logging for delete operation
- Added `S3_DEBUG` option to allow debug S3 connection
- Decrease the number of SQL queries to `system.*` during backup commands
- Added options for RBAC and CONFIG backup, look to `clickhouse-backup help create` and `clickhouse-backup help restore` for details
- Add `S3_CONCURRENCY` option to speedup backup upload to `S3`
- Add `SFTP_CONCURRENCY` option to speedup backup upload to `SFTP`
- Add `AZBLOB_USE_MANAGED_IDENTITY` support for ManagedIdentity for azure remote storage, thanks https://github.com/roman-vynar
- Add clickhouse-operator kubernetes manifest which run `clickhouse-backup` in `server` mode on each clickhouse pod in kubernetes cluster
- Add detailed description and restrictions for incremental backups.
- Add `GCS_DEBUG` option
- Add `CLICKHOUSE_DEBUG` option to allow low-level debug for `clickhouse-go`

BUG FIXES
- fix [#266](https://github.com/Altinity/clickhouse-backup/discussions/266) properly restore a legacy backup format
- fix [#244](https://github.com/Altinity/clickhouse-backup/issues/244) add `read_timeout`, `write_timeout` to client-side timeout for `clickhouse-go` 
- fix [#255](https://github.com/Altinity/clickhouse-backup/issues/255) restrict connection pooling to 1 in `clickhouse-go` 
- fix [#256](https://github.com/Altinity/clickhouse-backup/issues/256) `remote_storage: none`, was broke compression
- fix [#266](https://github.com/Altinity/clickhouse-backup/discussions/266) legacy backups from version prior 1.0 can't restore without `allow_empty_backup: true`
- fix [#223](https://github.com/Altinity/clickhouse-backup/issues/223) backup only database metadata for proxy integrated database engines like MySQL, PostgresSQL
- fix `GCS` global buffer wrong usage during UPLOAD_CONCURRENCY > 1
- Remove unused `SKIP_SYNC_REPLICA_TIMEOUTS` option

# v1.0.0

BUG FIXES
- Fixed silent cancel uploading when table has more than 4k files, fix [#203](https://github.com/Altinity/clickhouse-backup/issues/203), [#163](https://github.com/Altinity/clickhouse-backup/issues/163). Thanks [mastertheknife](https://github.com/mastertheknife)
- Fixed download error for `zstd` and `brotli` compression formats
- Fixed bug when old-format backups hadn't cleared

# v1.0.0-beta2

IMPROVEMENTS

- Added diff backups
- Added retries to restore operation for resolve complex tables dependencies (Thanks [@Slach](https://github.com/Slach))
- Added SFTP remote storage (Thanks [@combin](https://github.com/combin))
- Now databases will be restored with the same engines (Thanks [@Slach](https://github.com/Slach))
- Added `create_remote` and `restore_remote` commands
- Changed of a compression format list. Added `zstd`, `brotli` and disabled `bzip2`, `sz`, `xz`

BUG FIXES
- Fixed empty backup list when S3_PATH and AZBLOB_PATH is root
- Fixed azblob container issue (Thanks [@atykhyy](https://github.com/atykhyy))


# v1.0.0-beta1

IMPROVEMENTS

- Added 'allow_empty_backups' and 'api.create_integration_tables' options
- Wait for clickhouse in server mode (fix [#169](https://github.com/Altinity/clickhouse-backup/issues/169))
- Added Disk Mapping feature (fix [#162](https://github.com/Altinity/clickhouse-backup/issues/162))

BUG FIXES

- Fixed 'ftp' remote storage ([#164](https://github.com/Altinity/clickhouse-backup/issues/164))

# v0.6.5

**It is the last release of v0.x.x**

IMPROVEMENTS
- Added 'create_remote' and 'restore_remote' commands
- Changed update config behavior in API mode

BUG FIXES
- fix [#154](https://github.com/Altinity/clickhouse-backup/issues/154)
- fix [#165](https://github.com/Altinity/clickhouse-backup/issues/165)

# v1.0.0-alpha1

IMPROVEMENTS
- Support for new versions of ClickHouse ([#155](https://github.com/Altinity/clickhouse-backup/issues/155))
- Support of Atomic Database Engine ([#140](https://github.com/Altinity/clickhouse-backup/issues/140), [#141](https://github.com/Altinity/clickhouse-backup/issues/141), [#126](https://github.com/Altinity/clickhouse-backup/issues/126))
- Support of multi disk ClickHouse configurations ([#51](https://github.com/Altinity/clickhouse-backup/issues/51))
- Ability to upload and download specific tables from backup
- Added partitions backup on remote storage ([#83](https://github.com/Altinity/clickhouse-backup/issues/83))
- Added support for backup/upload/download schema only ([#138](https://github.com/Altinity/clickhouse-backup/issues/138))
- Added a new backup format select it by `compression_format: none` option

BROKEN CHANGES
- Changed a backup format
- Incremental backup on remote storage feature is not supported now, but will be supported in future versions

# v0.6.4

IMPROVEMENTS
- Added `CLICKHOUSE_AUTO_CLEAN_SHADOW` option for cleaning shadow folder before backup. Enabled by default.
- Added `CLICKHOUSE_SYNC_REPLICATED_TABLES` option for sync replicated tables before backup. Enabled by default.
- Improved statuses of operations in server mode

BUG FIXES
- Fixed bug with semaphores in server mode


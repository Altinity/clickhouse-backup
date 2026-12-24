package filesystemhelper

import (
	"io/fs"
	"maps"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/Altinity/clickhouse-backup/v2/pkg/clickhouse"
	"github.com/Altinity/clickhouse-backup/v2/pkg/common"
	"github.com/Altinity/clickhouse-backup/v2/pkg/metadata"
	"github.com/Altinity/clickhouse-backup/v2/pkg/utils"
	"github.com/pkg/errors"
	"github.com/rs/zerolog/log"
)

var (
	uid       *int
	gid       *int
	chownLock sync.Mutex
)

// restoreTmpPartPrefix is the prefix of the temporary directory parts are hardlinked into before the atomic rename.
// ClickHouse `parseDetachedPartName` (src/Storages/MergeTree/MergeTreePartInfo.cpp) splits an unknown prefix at the
// first `_` only, so the remainder must not parse as a part name, otherwise a concurrent `ATTACH PARTITION` could
// pick up a half-built directory: here the remainder is `backup_tmp_<part>`, whose `tmp` is not a block number,
// https://github.com/Altinity/clickhouse-backup/issues/1034
const restoreTmpPartPrefix = "clickhouse_backup_tmp_"

// Chown - set permission on path to clickhouse user
// This is necessary that the ClickHouse will be able to read parts files on restore
func Chown(fPath string, ch *clickhouse.ClickHouse, disks []clickhouse.Disk, recursive bool) error {
	var (
		dataPath string
		err      error
	)
	if os.Getuid() != 0 {
		return nil
	}
	chownLock.Lock()
	if uid == nil {
		if dataPath, err = ch.GetDefaultPath(disks); err != nil {
			return errors.Wrap(err, "Chown GetDefaultPath")
		}
		info, err := os.Stat(dataPath)
		if err != nil {
			return errors.Wrap(err, "Chown os.Stat")
		}
		stat := info.Sys().(*syscall.Stat_t)
		intUid := int(stat.Uid)
		intGid := int(stat.Gid)
		uid = &intUid
		gid = &intGid
	}
	chownLock.Unlock()
	if !recursive {
		return os.Chown(fPath, *uid, *gid)
	}
	return filepath.WalkDir(fPath, func(fPath string, f fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		return os.Chown(fPath, *uid, *gid)
	})
}

func Mkdir(name string, ch *clickhouse.ClickHouse, disks []clickhouse.Disk) error {
	if err := os.MkdirAll(name, 0750); err != nil && !os.IsExist(err) {
		return errors.Wrap(err, "Mkdir MkdirAll")
	}
	if err := Chown(name, ch, disks, false); err != nil {
		return errors.Wrap(err, "Mkdir Chown")
	}
	return nil
}

func MkdirAll(path string, ch *clickhouse.ClickHouse, disks []clickhouse.Disk) error {
	// Fast path: if we can tell whether path is a directory or file, stop with success or error.
	dir, err := os.Stat(path)
	if err == nil {
		if dir.IsDir() {
			return nil
		}
		return &os.PathError{Op: "mkdir", Path: path, Err: syscall.ENOTDIR}
	}

	// Slow path: make sure parent exists and then call Mkdir for path.
	i := len(path)
	for i > 0 && os.IsPathSeparator(path[i-1]) { // Skip trailing path separator.
		i--
	}

	j := i
	for j > 0 && !os.IsPathSeparator(path[j-1]) { // Scan backward over element.
		j--
	}

	if j > 1 {
		// Create parent.
		err = MkdirAll(path[:j-1], ch, disks)
		if err != nil {
			return errors.Wrap(err, "MkdirAll create parent")
		}
	}

	// Parent now exists; invoke Mkdir and use its result.
	err = Mkdir(path, ch, disks)
	if err != nil {
		// Handle arguments like "foo/." by
		// double-checking that directory doesn't exist.
		dir, err1 := os.Lstat(path)
		if err1 == nil && dir.IsDir() {
			return nil
		}
		return err
	}
	return nil
}

// HardlinkBackupPartsToStorage - copy partitions for specific table to detached folder
func HardlinkBackupPartsToStorage(backupName string, backupTable metadata.TableMetadata, disks []clickhouse.Disk, diskMap map[string]string, tableDataPaths, skipProjections []string, ch *clickhouse.ClickHouse, toDetached bool) error {
	start := time.Now()
	dstDataPaths, err := clickhouse.GetDisksByPaths(disks, tableDataPaths)
	if err != nil {
		return errors.Wrap(err, "HardlinkBackupPartsToStorage")
	}
	dbAndTableDir := path.Join(common.TablePathEncode(backupTable.Database), common.TablePathEncode(backupTable.Table))
	if !toDetached {
		// rebalanced parts land on another disk than the backup one, so its destination directory needs the same check
		checkDisks := common.EmptyMap{}
		for backupDiskName := range backupTable.Parts {
			checkDisks[backupDiskName] = struct{}{}
			for _, part := range backupTable.Parts[backupDiskName] {
				if part.RebalancedDisk != "" {
					checkDisks[part.RebalancedDisk] = struct{}{}
				}
			}
		}
		for checkDisk := range checkDisks {
			dstParentDir, dstParentDirExists := dstDataPaths[checkDisk]
			if dstParentDirExists {
				// avoid to restore to non-empty to avoid attach in already dropped partitions, corner case
				existsFiles, err := os.ReadDir(dstParentDir)
				if err != nil && !os.IsNotExist(err) {
					return errors.Wrap(err, "HardlinkBackupPartsToStorage ReadDir")
				}
				for _, f := range existsFiles {
					// a temporary directory is a leftover of an interrupted restore and is removed below, don't refuse the retry
					if f.Name() != "detached" && !strings.HasSuffix(f.Name(), ".txt") && !strings.HasPrefix(f.Name(), restoreTmpPartPrefix) {
						return errors.Errorf("%s contains exists data %v, we can't restore directly via ATTACH TABLE, use `clickhouse->restore_as_attach=false` in your config", dstParentDir, existsFiles)
					}
				}
			}
		}
	}
	// `detached` directories of the destination table, indexed by their entry names. ClickHouse `ATTACH PART` takes
	// the first disk of the storage policy which owns `detached/<part>`, so a stale same-named directory on any disk
	// of the table shadows the freshly restored one and has to be moved out of the way. Each directory is listed once,
	// so the per-part lookup costs a map lookup instead of a `stat` per part and disk,
	// https://github.com/Altinity/clickhouse-backup/issues/1034
	detachedEntries := map[string]common.EmptyMap{}
	scanDetachedDir := func(detachedDir string) error {
		if _, scanned := detachedEntries[detachedDir]; scanned {
			return nil
		}
		dirEntries, err := os.ReadDir(detachedDir)
		if err != nil && !os.IsNotExist(err) {
			return errors.Wrapf(err, "HardlinkBackupPartsToStorage ReadDir '%s'", detachedDir)
		}
		names := common.EmptyMap{}
		for _, dirEntry := range dirEntries {
			names[dirEntry.Name()] = struct{}{}
		}
		detachedEntries[detachedDir] = names
		return nil
	}
	if toDetached {
		for _, dataPath := range dstDataPaths {
			if err := scanDetachedDir(filepath.Join(dataPath, "detached")); err != nil {
				return err
			}
		}
	}
	for backupDiskName := range backupTable.Parts {
		for _, part := range backupTable.Parts[backupDiskName] {
			// Use a per-iteration variable to avoid corrupting backupDiskName
			// across inner loop iterations when RebalancedDisk differs per part
			activeDisk := backupDiskName
			dstParentDir, dstParentDirExists := dstDataPaths[activeDisk]
			if !dstParentDirExists && part.RebalancedDisk == "" {
				return errors.Errorf("disk '%s' required by part '%s' of '%s.%s' is not present in the destination table data_paths (disks: %v), check `SELECT * FROM system.storage_policies` on the destination server", activeDisk, part.Name, backupTable.Database, backupTable.Table, slices.Sorted(maps.Keys(dstDataPaths)))
			}
			if part.RebalancedDisk != "" {
				activeDisk = part.RebalancedDisk
				dstParentDir, dstParentDirExists = dstDataPaths[part.RebalancedDisk]
				if !dstParentDirExists {
					// ClickHouse creates store/{uuid}/detached/ on ALL disks of the
					// storage policy at table load time (MergeTreeData constructor).
					// Build the path directly so hardlinks stay on the same filesystem.
					rebalancedDiskPath, hasDisk := diskMap[part.RebalancedDisk]
					if !hasDisk {
						return errors.Errorf("rebalanced disk %s not found in diskMap", part.RebalancedDisk)
					}
					if backupTable.UUID == "" {
						return errors.Errorf("table UUID is empty, can't build store path for rebalanced disk %s", part.RebalancedDisk)
					}
					dstParentDir = filepath.Join(rebalancedDiskPath, "store", backupTable.UUID[:3], backupTable.UUID)
					dstParentDirExists = true
				}
			}
			backupDiskPath := diskMap[activeDisk]
			if toDetached {
				dstParentDir = filepath.Join(dstParentDir, "detached")
			}
			// hardlink into a temporary directory and rename it into place afterwards, so ClickHouse never observes
			// a half-built part and a re-run never merges into leftovers, https://github.com/Altinity/clickhouse-backup/issues/1034
			finalPartPath := filepath.Join(dstParentDir, part.Name)
			dstPartPath := filepath.Join(dstParentDir, restoreTmpPartPrefix+part.Name)
			if err := os.RemoveAll(dstPartPath); err != nil {
				return errors.Wrapf(err, "remove leftover temporary part directory '%s'", dstPartPath)
			}
			if toDetached {
				// the rebalanced disk may be absent from tableDataPaths, so its `detached` dir is listed lazily
				if err := scanDetachedDir(dstParentDir); err != nil {
					return err
				}
				if err := ignoreStaleDetachedParts(part.Name, detachedEntries); err != nil {
					return err
				}
			}
			log.Debug().Msgf("MkDirAll %s", dstPartPath)
			if mkdirErr := MkdirAll(dstPartPath, ch, disks); mkdirErr != nil {
				log.Warn().Msgf("error during Mkdir %+v", mkdirErr)
			}
			// activeDisk is the rebalanced disk name when RebalancedDisk is set,
			// matching the directory structure created by download
			srcPartPath := path.Join(backupDiskPath, "backup", backupName, "shadow", dbAndTableDir, activeDisk, part.Name)
			if err := filepath.Walk(srcPartPath, func(filePath string, info os.FileInfo, err error) error {
				if err != nil {
					return err
				}
				// fix https://github.com/Altinity/clickhouse-backup/issues/826
				if strings.Contains(info.Name(), "frozen_metadata.txt") {
					return nil
				}
				filename := strings.Trim(strings.TrimPrefix(filePath, srcPartPath), "/")
				// https://github.com/Altinity/clickhouse-backup/issues/861
				if IsSkipProjections(skipProjections, path.Join(backupTable.Database, backupTable.Table, part.Name, filename)) {
					return nil
				}
				dstFilePath := filepath.Join(dstPartPath, filename)
				if info.IsDir() {
					// https://github.com/Altinity/clickhouse-backup/issues/861
					if IsSkipProjections(skipProjections, path.Join(backupTable.Database, backupTable.Table, part.Name, filename)+"/") {
						return nil
					}
					log.Debug().Msgf("MkDir %s", dstFilePath)
					return Mkdir(dstFilePath, ch, disks)
				}
				if !info.Mode().IsRegular() {
					log.Debug().Msgf("'%s' is not a regular file, skipping.", filePath)
					return nil
				}
				log.Debug().Msgf("Link %s -> %s", filePath, dstFilePath)
				if err := os.Link(filePath, dstFilePath); err != nil {
					if !os.IsExist(err) {
						return errors.Wrapf(err, "failed to create hard link '%s' -> '%s'", filePath, dstFilePath)
					}
				}
				return Chown(dstFilePath, ch, disks, false)
			}); err != nil {
				// don't leave a half-built temporary directory behind, ClickHouse never reaps it
				_ = os.RemoveAll(dstPartPath)
				return errors.Wrapf(err, "error during filepath.Walk for part '%s'", part.Name)
			}
			if err := os.Rename(dstPartPath, finalPartPath); err != nil {
				_ = os.RemoveAll(dstPartPath)
				return errors.Wrapf(err, "rename '%s' -> '%s'", dstPartPath, finalPartPath)
			}
		}
	}
	log.Debug().Str("operation", "HardlinkBackupPartsToStorage").Str("duration", utils.HumanizeDuration(time.Since(start))).Msg("done")
	return nil
}

// ignoreStaleDetachedParts moves a same-named `detached/<partName>` directory out of the way in every listed
// `detached` directory of the destination table, because ClickHouse `ATTACH PART` takes the first disk of the storage
// policy which owns such a directory and a stale copy there shadows the freshly restored one. The directory is renamed
// to `ignored_<partName>` rather than deleted: `ignored` is a ClickHouse detach reason, so a part detached manually by
// the user stays visible in `system.detached_parts` and re-attachable, while `tryLoadPartsToAttach` skips every
// prefixed directory, https://github.com/Altinity/clickhouse-backup/issues/1034
func ignoreStaleDetachedParts(partName string, detachedEntries map[string]common.EmptyMap) error {
	ignoredName := "ignored_" + partName
	for detachedDir, names := range detachedEntries {
		if _, isStale := names[partName]; !isStale {
			continue
		}
		stalePath := filepath.Join(detachedDir, partName)
		info, err := os.Stat(stalePath)
		if os.IsNotExist(err) {
			continue
		}
		if err != nil {
			return errors.Wrapf(err, "stat '%s'", stalePath)
		}
		if !info.IsDir() {
			return errors.Errorf("'%s' should be directory or absent", stalePath)
		}
		ignoredPath := filepath.Join(detachedDir, ignoredName)
		if err := os.RemoveAll(ignoredPath); err != nil {
			return errors.Wrapf(err, "remove previous '%s'", ignoredPath)
		}
		log.Warn().Msgf("rename stale detached part %s to %s before restore", stalePath, ignoredPath)
		if err := os.Rename(stalePath, ignoredPath); err != nil {
			return errors.Wrapf(err, "rename stale detached part '%s' -> '%s'", stalePath, ignoredPath)
		}
		delete(names, partName)
		names[ignoredName] = struct{}{}
	}
	return nil
}

func IsPartInPartition(partName string, partitionsBackupMap common.EmptyMap) bool {
	partitionId := strings.Split(partName, "_")[0]
	if _, exists := partitionsBackupMap[partitionId]; exists {
		return true
	}
	for pattern := range partitionsBackupMap {
		if matched, err := filepath.Match(pattern, partitionId); err == nil && matched {
			return true
		} else if err != nil {
			log.Warn().Msgf("error filepath.Match(%s, %s) error: %v", pattern, partitionId, err)
			log.Debug().Msgf("%s not found in %s, file will filtered", partitionId, partitionsBackupMap)
			return false
		}
	}
	return false
}

func IsFileInPartition(disk, fileName string, partitionsBackupMap common.EmptyMap) bool {
	fileName = strings.TrimPrefix(fileName, disk+"_")
	fileName = strings.Split(fileName, "_")[0]
	if strings.Contains(fileName, "%") {
		decodedFileName, err := url.QueryUnescape(fileName)
		if err != nil {
			log.Warn().Msgf("error decoding %s: %v", fileName, err)
			log.Debug().Msgf("%s not found in %s, file will filtered", fileName, partitionsBackupMap)
			return false
		}
		fileName = decodedFileName
	}
	if _, exists := partitionsBackupMap[fileName]; exists {
		return true
	}
	for pattern := range partitionsBackupMap {
		if matched, err := filepath.Match(pattern, fileName); err == nil && matched {
			return true
		} else if err != nil {
			log.Warn().Msgf("error filepath.Match(%s, %s) error: %v", pattern, fileName, err)
			log.Debug().Msgf("%s not found in %s, file will filtered", fileName, partitionsBackupMap)
			return false
		}
	}
	return false
}

func MoveShadowToBackup(shadowPath, backupPartsPath string, partitionsBackupMap common.EmptyMap, table *clickhouse.Table, tableDiffFromRemote metadata.TableMetadata, disk clickhouse.Disk, skipProjections []string, version int, computeChecksums bool) ([]metadata.Part, int64, map[string]uint64, error) {
	size := int64(0)
	parts := make([]metadata.Part, 0)
	partSizes := make(map[string]uint64)
	checksums := make(map[string]uint64)
	calcChecksums := func(partName, partPath string, force bool) error {
		if !computeChecksums && !force {
			return nil
		}
		c, err := common.CalculateChecksum(partPath, "checksums.txt")
		if err != nil {
			return errors.Wrapf(err, "common.CalculateChecksum")
		}
		checksums[partName] = c
		return nil
	}
	// part names of the diff backup and of already added parts, to avoid quadratic scan for each file
	var diffPartNames map[string]struct{}
	partNames := make(map[string]struct{})
	if tableDiffFromRemote.Database != "" && tableDiffFromRemote.Table != "" && len(tableDiffFromRemote.Parts) > 0 && len(tableDiffFromRemote.Parts[disk.Name]) > 0 {
		diffPartNames = make(map[string]struct{}, len(tableDiffFromRemote.Parts[disk.Name]))
		for _, diffPart := range tableDiffFromRemote.Parts[disk.Name] {
			diffPartNames[diffPart.Name] = struct{}{}
		}
	}
	walkErr := filepath.Walk(shadowPath, func(filePath string, info os.FileInfo, err error) error {
		if err != nil {
			return errors.Wrapf(err, "filepath.Walk %s", filePath)
		}
		// fix https://github.com/Altinity/clickhouse-backup/issues/826
		if strings.Contains(info.Name(), "frozen_metadata.txt") {
			return nil
		}

		// possible relative path
		// store / 1f9 / 1f9dc899-0de9-41f8-b95c-26c1f0d67d93 / 20181023_2_2_0 / checksums.txt
		// store / 1f9 / 1f9dc899-0de9-41f8-b95c-26c1f0d67d93 / 20181023_2_2_0 / x.proj / checksums.txt
		// data / database / table / 20181023_2_2_0 / checksums.txt
		// data / database / table / 20181023_2_2_0 / x.proj / checksums.txt
		relativePath := strings.Trim(strings.TrimPrefix(filePath, shadowPath), "/")
		pathParts := strings.SplitN(relativePath, "/", 4)
		if len(pathParts) != 4 {
			return nil
		}

		// https://github.com/Altinity/clickhouse-backup/issues/861
		if IsSkipProjections(skipProjections, path.Join(table.Database, table.Name, path.Join(pathParts[3:]...))) {
			return nil
		}

		if len(partitionsBackupMap) != 0 && !IsPartInPartition(pathParts[3], partitionsBackupMap) {
			return nil
		}
		var isRequiredPartFound, partExists bool
		if diffPartNames != nil {
			parts, isRequiredPartFound, partExists = addRequiredPartIfNotExists(parts, partNames, diffPartNames, pathParts[3])
			if isRequiredPartFound && !partExists {
				// diff backups created by v2.6.x and earlier have only checksums, without hash_of_all_files,
				// calculate checksums anyway to compare the part content with them
				_, diffHasHash := tableDiffFromRemote.HashOfAllFiles[pathParts[3]]
				_, diffHasChecksum := tableDiffFromRemote.Checksums[pathParts[3]]
				if err := calcChecksums(pathParts[3], filePath, diffHasChecksum && !diffHasHash); err != nil {
					return errors.Wrap(err, "calcChecksums(isRequiredPartFound=true)")
				}
			}
			if isRequiredPartFound {
				return nil
			}
		}
		dstFilePath := filepath.Join(backupPartsPath, pathParts[3])
		if info.IsDir() {
			// skip detached directory - it is not a data part
			if pathParts[3] == "detached" {
				return filepath.SkipDir
			}
			if !strings.HasSuffix(pathParts[3], ".proj") && !isRequiredPartFound && !partExists {
				parts = append(parts, metadata.Part{
					Name: pathParts[3],
				})
				partNames[pathParts[3]] = struct{}{}
				if err := calcChecksums(pathParts[3], filePath, false); err != nil {
					return errors.Wrap(err, "calcChecksums")
				}
			}
			return os.MkdirAll(dstFilePath, 0750)
		}
		if !info.Mode().IsRegular() {
			log.Debug().Msgf("'%s' is not a regular file, skipping", filePath)
			return nil
		}
		size += info.Size()
		// pathParts[3] is `<part_name>/<file>` for regular files, accumulate per-part size
		// to calculate required free space before download, https://github.com/Altinity/clickhouse-backup/issues/1268
		partSizes[strings.SplitN(pathParts[3], "/", 2)[0]] += uint64(info.Size())
		if version < 21004000 {
			return os.Rename(filePath, dstFilePath)
		} else {
			return os.Link(filePath, dstFilePath)
		}
	})
	if walkErr != nil {
		return nil, 0, nil, walkErr
	}
	for i := range parts {
		parts[i].Size = partSizes[parts[i].Name]
	}
	// https://github.com/ClickHouse/ClickHouse/issues/71009
	metadata.SortPartsByMinBlock(parts)
	return parts, size, checksums, nil
}

// frozenPartExcludedFiles are the files ClickHouse removes from the FREEZE snapshot of a part,
// see DataPartStorageOnDiskBase::freeze
var frozenPartExcludedFiles = map[string]struct{}{
	"delete-on-destroy.txt": {},
	"txn_version.txt":       {},
	"metadata_version.txt":  {},
}

// HardlinkPart takes the snapshot of a part on a local disk the way ALTER TABLE FREEZE does: it hardlinks every
// file of srcPartPath into dstPartPath, keeping subdirectories (projections), without frozenPartExcludedFiles.
// dstPartPath, its missing parents and its subdirectories are created as the current user: MoveShadowToBackup
// recreates them in the backup anyway and the caller removes them with the snapshot. The shadow root above them is
// shared with clickhouse-server, the caller creates it with the owner the server expects, see
// backup.Backuper.prepareShadowDir. A missing srcPartPath is returned as a not-exist error, a file excluded from
// the snapshot which disappears between the directory listing and its stat is ignored
func HardlinkPart(srcPartPath, dstPartPath string) error {
	srcPartPath = strings.TrimSuffix(srcPartPath, "/")
	return filepath.Walk(srcPartPath, func(filePath string, info os.FileInfo, err error) error {
		relativePath := strings.TrimPrefix(strings.TrimPrefix(filePath, srcPartPath), "/")
		_, excluded := frozenPartExcludedFiles[relativePath]
		if err != nil {
			if excluded && os.IsNotExist(err) {
				return nil
			}
			return err
		}
		dstFilePath := filepath.Join(dstPartPath, relativePath)
		if info.IsDir() {
			return os.MkdirAll(dstFilePath, 0750)
		}
		if !info.Mode().IsRegular() || excluded {
			return nil
		}
		return os.Link(filePath, dstFilePath)
	})
}

// LinkPartFromShadow walks shadowPath and hard-links (or renames for older CH)
// every file that belongs to partName into backupPartsPath. Used to back up a
// part that was initially marked Required against --diff-from-remote by name
// but whose content fingerprint (hash_of_all_files / checksums) later turned
// out to differ from the diff source, so it must be uploaded locally instead.
func LinkPartFromShadow(shadowPath, backupPartsPath, partName string, table *clickhouse.Table, skipProjections []string, version int) (int64, error) {
	size := int64(0)
	walkErr := filepath.Walk(shadowPath, func(filePath string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		if strings.Contains(info.Name(), "frozen_metadata.txt") {
			return nil
		}
		relativePath := strings.Trim(strings.TrimPrefix(filePath, shadowPath), "/")
		pathParts := strings.SplitN(relativePath, "/", 4)
		if len(pathParts) != 4 {
			return nil
		}
		if pathParts[3] != partName && !strings.HasPrefix(pathParts[3], partName+"/") {
			return nil
		}
		if IsSkipProjections(skipProjections, path.Join(table.Database, table.Name, path.Join(pathParts[3:]...))) {
			return nil
		}
		dstFilePath := filepath.Join(backupPartsPath, pathParts[3])
		if info.IsDir() {
			return os.MkdirAll(dstFilePath, 0750)
		}
		if !info.Mode().IsRegular() {
			return nil
		}
		size += info.Size()
		if version < 21004000 {
			return os.Rename(filePath, dstFilePath)
		}
		return os.Link(filePath, dstFilePath)
	})
	return size, walkErr
}

func IsSkipProjections(skipProjections []string, relativePath string) bool {
	if skipProjections == nil || len(skipProjections) == 0 {
		return false
	}
	log.Debug().Msgf("try IsSkipProjections, skipProjections=%v, relativePath=%s", skipProjections, relativePath)

	matchPattenFinal := func(dbPattern string, tablePattern string, projectionPattern string, relativePath string) bool {
		finalPattern := path.Join(dbPattern, tablePattern, "*", projectionPattern+".proj", "*")
		if strings.HasSuffix(relativePath, ".proj") {
			finalPattern = path.Join(dbPattern, tablePattern, "*", projectionPattern+".proj")
		}
		if isMatched, err := filepath.Match(finalPattern, relativePath); isMatched {
			return isMatched
		} else if err != nil {
			log.Warn().Msgf("filepath.Match(%s, %s) return error: %v", finalPattern, relativePath, err)
		} else {
			log.Debug().Msgf("IsSkipProjections not matched %s->%s", finalPattern, relativePath)
		}
		return false
	}
	if strings.Contains(relativePath, ".proj/") || strings.HasSuffix(relativePath, ".proj") {
		dbPattern := "*"
		tablePattern := "*"
		projectionPattern := "*"
		isWildCardPattern := true
		for _, skipPatterns := range skipProjections {
			for _, tableAndProjectionPatterns := range strings.Split(skipPatterns, ",") {
				dbPattern = "*"
				tablePattern = "*"
				projectionPattern = "*"
				tableAndProjectionPattern := strings.SplitN(tableAndProjectionPatterns, ":", 2)
				if len(tableAndProjectionPattern) == 2 {
					projectionPattern = tableAndProjectionPattern[1]
					isWildCardPattern = false
				}
				dbAndTablePattern := strings.SplitN(tableAndProjectionPattern[0], ".", 2)
				if len(dbAndTablePattern) == 2 {
					dbPattern = dbAndTablePattern[0]
					tablePattern = dbAndTablePattern[1]
					isWildCardPattern = false
				} else {
					tablePattern = dbAndTablePattern[0]
					isWildCardPattern = false
				}
				if isMatched := matchPattenFinal(dbPattern, tablePattern, projectionPattern, relativePath); isMatched {
					return true
				}
			}
		}
		if isWildCardPattern {
			if isMatched := matchPattenFinal(dbPattern, tablePattern, projectionPattern, relativePath); isMatched {
				return true
			}
		}
	}
	return false
}

func addRequiredPartIfNotExists(parts []metadata.Part, partNames, diffPartNames map[string]struct{}, relativePath string) ([]metadata.Part, bool, bool) {
	if !hasPathOrParentIn(diffPartNames, relativePath) {
		return parts, false, false
	}
	if hasPathOrParentIn(partNames, relativePath) {
		return parts, true, true
	}
	partNames[relativePath] = struct{}{}
	return append(parts, metadata.Part{Name: relativePath, Required: true}), true, false
}

// hasPathOrParentIn returns true when names contains relativePath or any of its parent paths,
// a map lookup per path segment instead of scanning all parts for each file
func hasPathOrParentIn(names map[string]struct{}, relativePath string) bool {
	if _, exists := names[relativePath]; exists {
		return true
	}
	for i := range relativePath {
		if relativePath[i] == '/' {
			if _, exists := names[relativePath[:i]]; exists {
				return true
			}
		}
	}
	return false
}

func IsDuplicatedParts(part1, part2 string) error {
	p1, err := os.Open(part1)
	if err != nil {
		return errors.Wrap(err, "IsDuplicatedParts open part1")
	}
	defer func() {
		if err = p1.Close(); err != nil {
			log.Warn().Msgf("Can't close %s", part1)
		}
	}()
	p2, err := os.Open(part2)
	if err != nil {
		return errors.Wrap(err, "IsDuplicatedParts open part2")
	}
	defer func() {
		if err = p2.Close(); err != nil {
			log.Warn().Msgf("Can't close %s", part2)
		}
	}()
	pf1, err := p1.Readdirnames(-1)
	if err != nil {
		return errors.Wrap(err, "IsDuplicatedParts Readdirnames part1")
	}
	pf2, err := p2.Readdirnames(-1)
	if err != nil {
		return errors.Wrap(err, "IsDuplicatedParts Readdirnames part2")
	}
	if len(pf1) != len(pf2) {
		return errors.New("files count in parts is different")
	}
	for _, f := range pf1 {
		part1File, err := os.Stat(path.Join(part1, f))
		if err != nil {
			return errors.Wrap(err, "IsDuplicatedParts stat part1 file")
		}
		part2File, err := os.Stat(path.Join(part2, f))
		if err != nil {
			return errors.Wrap(err, "IsDuplicatedParts stat part2 file")
		}
		if !os.SameFile(part1File, part2File) {
			return errors.Errorf("file '%s' is different", f)
		}
	}
	return nil
}

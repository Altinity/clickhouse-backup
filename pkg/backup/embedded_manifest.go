package backup

import (
	"context"
	"encoding/binary"
	"encoding/xml"
	"fmt"
	"io"
	"path"
	"regexp"
	"strconv"
	"strings"
	"sync"

	"github.com/Altinity/clickhouse-backup/v2/pkg/storage"

	"github.com/go-faster/city"
	"github.com/pkg/errors"
	"github.com/rs/zerolog/log"
	"golang.org/x/sync/errgroup"
)

// embeddedManifestFileName is the manifest of BACKUP, it lists name, size and checksum of every file of the backup
const embeddedManifestFileName = ".backup"

// embeddedManifestSQLRE matches table and database metadata files which fixEmbeddedMetadataSQLQuery can rewrite,
// in the flat and in the ON CLUSTER layout
var embeddedManifestSQLRE = regexp.MustCompile(`^(shards/\d+/replicas/\d+/)?metadata/.+\.sql$`)

// embeddedChecksum calculates the checksum ClickHouse keeps in the .backup manifest, HashingReadBuffer chains
// CityHash128 v1.0.2 over 2048 bytes blocks, getHexUIntLowercase writes UInt128 high 64 bits first
func embeddedChecksum(data []byte) string {
	const blockSize = 2048
	state := city.U128{}
	for len(data) >= blockSize {
		state = city.CH128Seed(data[:blockSize], state)
		data = data[blockSize:]
	}
	if len(data) > 0 {
		state = city.CH128Seed(data, state)
	}
	var b [16]byte
	binary.BigEndian.PutUint64(b[:8], state.High)
	binary.BigEndian.PutUint64(b[8:], state.Low)
	return fmt.Sprintf("%x", b)
}

type embeddedManifestFile struct {
	size     string
	checksum string
}

// updateEmbeddedRemoteManifest updates size and checksum of .sql files in the .backup manifest after
// fixEmbeddedMetadataRemote rewrote them in place, ClickHouse 26.9+ refuses to read a backup file which size
// doesn't match the manifest, https://github.com/Altinity/clickhouse-backup/issues/1668
// It recalculates every .sql of the manifest instead of tracking own changes, because ON CLUSTER workers rewrite
// metadata of their own replicas concurrently and only the node which executes RESTORE may write the shared manifest
func (b *Backuper) updateEmbeddedRemoteManifest(ctx context.Context, backupName string) error {
	objectDiskPath, err := b.getObjectDiskPath()
	if err != nil {
		return errors.Wrap(err, "getObjectDiskPath")
	}
	backupPath := path.Join(objectDiskPath, backupName)
	manifestPath := path.Join(backupPath, embeddedManifestFileName)

	// data file name -> size and checksum from the manifest
	sqlFiles := map[string]embeddedManifestFile{}
	if err = b.rewriteEmbeddedManifest(ctx, manifestPath, nil, func(dataFile string, f embeddedManifestFile) {
		if embeddedManifestSQLRE.MatchString(dataFile) {
			sqlFiles[dataFile] = f
		}
	}); err != nil {
		return err
	}
	// fixEmbeddedMetadataRemote rewrites only files which it finds under the backup path, ClickHouse 24.3 BACKUP to
	// AzureBlobStorage puts files to the container root instead
	metadataDirs := map[string]struct{}{}
	for dataFile := range sqlFiles {
		metadataDirs[dataFile[:strings.Index(dataFile, "metadata/")+len("metadata")]] = struct{}{}
	}
	existingFiles := map[string]struct{}{}
	for metadataDir := range metadataDirs {
		if err = b.dst.WalkAbsolute(ctx, path.Join(backupPath, metadataDir), true, func(ctx context.Context, fInfo storage.RemoteFile) error {
			existingFiles[path.Join(metadataDir, fInfo.Name())] = struct{}{}
			return nil
		}); err != nil {
			return errors.Wrapf(err, "WalkAbsolute %s", path.Join(backupPath, metadataDir))
		}
	}
	for dataFile := range sqlFiles {
		if _, exists := existingFiles[dataFile]; !exists {
			log.Debug().Msgf("%s not found in %s, skip", dataFile, backupPath)
			delete(sqlFiles, dataFile)
		}
	}

	changed := map[string]embeddedManifestFile{}
	changedMtx := sync.Mutex{}
	g, gCtx := errgroup.WithContext(ctx)
	g.SetLimit(max(int(b.cfg.General.DownloadConcurrency), 1))
	for dataFile, expected := range sqlFiles {
		g.Go(func() error {
			reader, readErr := b.dst.GetFileReaderAbsolute(gCtx, path.Join(backupPath, dataFile))
			if readErr != nil {
				return errors.Wrapf(readErr, "GetFileReaderAbsolute %s", dataFile)
			}
			data, readErr := io.ReadAll(reader)
			if closeErr := reader.Close(); readErr == nil {
				readErr = closeErr
			}
			if readErr != nil {
				return errors.Wrapf(readErr, "read %s", dataFile)
			}
			actual := embeddedManifestFile{size: strconv.Itoa(len(data)), checksum: embeddedChecksum(data)}
			if actual != expected {
				changedMtx.Lock()
				changed[dataFile] = actual
				changedMtx.Unlock()
			}
			return nil
		})
	}
	if err = g.Wait(); err != nil {
		return err
	}
	if len(changed) == 0 {
		return nil
	}
	log.Info().Msgf("update size and checksum of %d metadata files in %s", len(changed), manifestPath)
	if err = b.rewriteEmbeddedManifest(ctx, manifestPath, changed, nil); err != nil {
		return err
	}
	// incremental backups keep size and checksum of unchanged files as a reference to the base backup,
	// RESTORE looks the reference up in the base .backup, https://github.com/Altinity/clickhouse-backup/issues/1735
	basePairs := make(map[embeddedManifestFile]embeddedManifestFile, len(changed))
	for dataFile, newFile := range changed {
		basePairs[sqlFiles[dataFile]] = newFile
	}
	return b.updateDependentEmbeddedManifests(ctx, objectDiskPath, backupName, basePairs)
}

// updateDependentEmbeddedManifests replaces the references to the rewritten files of backupName in the .backup
// manifest of every remote backup which requires backupName directly or transitively, an entry which is read
// completely from the base keeps the same size and checksum on every level of the chain
func (b *Backuper) updateDependentEmbeddedManifests(ctx context.Context, objectDiskPath, backupName string, basePairs map[embeddedManifestFile]embeddedManifestFile) error {
	backupList, err := b.dst.BackupList(ctx, true, "")
	if err != nil {
		return errors.Wrap(err, "BackupList")
	}
	links := remoteBackupsChainLinks(backupList)
	visited := map[string]struct{}{backupName: {}}
	queue := findDependentBackups(backupName, links)
	for len(queue) > 0 {
		dependentBackup := queue[0]
		queue = queue[1:]
		if _, isVisited := visited[dependentBackup]; isVisited {
			continue
		}
		visited[dependentBackup] = struct{}{}
		manifestPath := path.Join(objectDiskPath, dependentBackup, embeddedManifestFileName)
		matched := 0
		processFile := func(tokens []xml.Token) error {
			isMatched, processErr := processDependentEmbeddedManifestFile(tokens, basePairs)
			if isMatched {
				matched++
			}
			return processErr
		}
		if err = b.streamEmbeddedManifest(ctx, manifestPath, false, processFile); err != nil {
			return err
		}
		if matched > 0 {
			log.Info().Str("required_backup", backupName).Msgf("update size and checksum of %d base backup references in %s", matched, manifestPath)
			if err = b.streamEmbeddedManifest(ctx, manifestPath, true, processFile); err != nil {
				return err
			}
		}
		queue = append(queue, findDependentBackups(dependentBackup, links)...)
	}
	return nil
}

// rewriteEmbeddedManifest streams the manifest, calls onFile for every file with non-zero size which data isn't
// in the base backup, when changed isn't empty uploads the manifest with replaced <size> and <checksum>
func (b *Backuper) rewriteEmbeddedManifest(ctx context.Context, manifestPath string, changed map[string]embeddedManifestFile, onFile func(dataFile string, f embeddedManifestFile)) error {
	return b.streamEmbeddedManifest(ctx, manifestPath, len(changed) > 0, func(tokens []xml.Token) error {
		return processEmbeddedManifestFile(tokens, changed, onFile)
	})
}

// streamEmbeddedManifest calls processFile for every <file> of the manifest, when upload is true uploads the
// manifest with the tokens modified by processFile
func (b *Backuper) streamEmbeddedManifest(ctx context.Context, manifestPath string, upload bool, processFile func(tokens []xml.Token) error) error {
	reader, err := b.dst.GetFileReaderAbsolute(ctx, manifestPath)
	if err != nil {
		return errors.Wrapf(err, "GetFileReaderAbsolute %s", manifestPath)
	}
	defer func() {
		if closeErr := reader.Close(); closeErr != nil {
			log.Warn().Msgf("can't close %s: %v", manifestPath, closeErr)
		}
	}()
	if !upload {
		return errors.Wrapf(processEmbeddedManifestTokens(reader, io.Discard, processFile), "parse %s", manifestPath)
	}
	pipeReader, pipeWriter := io.Pipe()
	go func() {
		pipeWriter.CloseWithError(processEmbeddedManifestTokens(reader, pipeWriter, processFile))
	}()
	if err = b.dst.PutFileAbsolute(ctx, manifestPath, pipeReader, 0); err != nil {
		_ = pipeReader.CloseWithError(err)
		return errors.Wrapf(err, "PutFileAbsolute %s", manifestPath)
	}
	return nil
}

// processEmbeddedManifest replaces <size> and <checksum> of changed files, calls onFile for every file which data
// isn't in the base backup
func processEmbeddedManifest(in io.Reader, out io.Writer, changed map[string]embeddedManifestFile, onFile func(dataFile string, f embeddedManifestFile)) error {
	return processEmbeddedManifestTokens(in, out, func(tokens []xml.Token) error {
		return processEmbeddedManifestFile(tokens, changed, onFile)
	})
}

// processEmbeddedManifestTokens copies XML tokens from in to out, every <file> element is buffered until </file>
// because <data_file> goes after <size> and <checksum>
func processEmbeddedManifestTokens(in io.Reader, out io.Writer, processFile func(tokens []xml.Token) error) error {
	decoder := xml.NewDecoder(in)
	encoder := xml.NewEncoder(out)
	var fileTokens []xml.Token
	inFile := false
	for {
		token, err := decoder.RawToken()
		if err == io.EOF {
			break
		}
		if err != nil {
			return errors.WithStack(err)
		}
		token = xml.CopyToken(token)
		if start, isStart := token.(xml.StartElement); isStart && start.Name.Local == "file" {
			inFile = true
			fileTokens = fileTokens[:0]
		}
		if !inFile {
			if err = encoder.EncodeToken(token); err != nil {
				return errors.WithStack(err)
			}
			continue
		}
		fileTokens = append(fileTokens, token)
		if end, isEnd := token.(xml.EndElement); isEnd && end.Name.Local == "file" {
			inFile = false
			if err = processFile(fileTokens); err != nil {
				return err
			}
			for _, t := range fileTokens {
				if err = encoder.EncodeToken(t); err != nil {
					return errors.WithStack(err)
				}
			}
		}
	}
	return errors.WithStack(encoder.Flush())
}

// embeddedManifestFileFields returns values of the fields of one <file> and indexes of their CharData tokens
func embeddedManifestFileFields(tokens []xml.Token) (map[string]string, map[string]int) {
	fields := map[string]string{}
	fieldIdx := map[string]int{}
	element := ""
	for i, t := range tokens {
		switch v := t.(type) {
		case xml.StartElement:
			element = v.Name.Local
		case xml.EndElement:
			element = ""
		case xml.CharData:
			if element != "" {
				fields[element] += string(v)
				fieldIdx[element] = i
			}
		}
	}
	return fields, fieldIdx
}

// processEmbeddedManifestFile reads the fields of one <file> and replaces <size> and <checksum> in place
func processEmbeddedManifestFile(tokens []xml.Token, changed map[string]embeddedManifestFile, onFile func(dataFile string, f embeddedManifestFile)) error {
	fields, fieldIdx := embeddedManifestFileFields(tokens)
	name, size, checksum := fields["name"], strings.TrimSpace(fields["size"]), strings.TrimSpace(fields["checksum"])
	if name == "" || size == "" || size == "0" || fields["use_base"] == "true" || fields["base_size"] != "" {
		return nil
	}
	dataFile := name
	if fields["data_file"] != "" {
		dataFile = fields["data_file"]
	}
	if onFile != nil {
		onFile(dataFile, embeddedManifestFile{size: size, checksum: checksum})
	}
	newFile, isChanged := changed[dataFile]
	if !isChanged {
		return nil
	}
	sizeIdx, sizeOk := fieldIdx["size"]
	checksumIdx, checksumOk := fieldIdx["checksum"]
	if !sizeOk || !checksumOk {
		return errors.Errorf("<file> %s in .backup doesn't contain <size> or <checksum>", name)
	}
	tokens[sizeIdx] = xml.CharData(newFile.size)
	tokens[checksumIdx] = xml.CharData(newFile.checksum)
	return nil
}

// processDependentEmbeddedManifestFile replaces <size> and <checksum> of one <file> of an incremental backup which
// is read completely from the base backup and references a rewritten file, basePairs maps old size and checksum to
// new ones; ClickHouse omits <base_size> and <base_checksum> when they are equal to <size> and <checksum>
func processDependentEmbeddedManifestFile(tokens []xml.Token, basePairs map[embeddedManifestFile]embeddedManifestFile) (bool, error) {
	fields, fieldIdx := embeddedManifestFileFields(tokens)
	if strings.TrimSpace(fields["use_base"]) != "true" {
		return false, nil
	}
	name := fields["name"]
	if baseSize := strings.TrimSpace(fields["base_size"]); baseSize != "" {
		if _, isChanged := basePairs[embeddedManifestFile{size: baseSize, checksum: strings.TrimSpace(fields["base_checksum"])}]; isChanged {
			return false, errors.Errorf("<file> %s in .backup reads only the beginning of its data from the base backup, can't update the reference to the rewritten file", name)
		}
		return false, nil
	}
	newFile, isChanged := basePairs[embeddedManifestFile{size: strings.TrimSpace(fields["size"]), checksum: strings.TrimSpace(fields["checksum"])}]
	if !isChanged {
		return false, nil
	}
	sizeIdx, sizeOk := fieldIdx["size"]
	checksumIdx, checksumOk := fieldIdx["checksum"]
	if !sizeOk || !checksumOk {
		return false, errors.Errorf("<file> %s in .backup doesn't contain <size> or <checksum>", name)
	}
	tokens[sizeIdx] = xml.CharData(newFile.size)
	tokens[checksumIdx] = xml.CharData(newFile.checksum)
	return true, nil
}

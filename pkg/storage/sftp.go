package storage

import (
	"context"
	"encoding/binary"
	stderrors "errors"
	"fmt"
	"io"
	"os"
	"path"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/Altinity/clickhouse-backup/v2/pkg/config"
	"github.com/pkg/errors"
	libSFTP "github.com/pkg/sftp"
	"github.com/rs/zerolog/log"
	"golang.org/x/crypto/ssh"
	"golang.org/x/crypto/ssh/knownhosts"
)

// SFTP Implement RemoteStorage
type SFTP struct {
	sshClient  *ssh.Client
	sftpClient *libSFTP.Client
	Config     *config.SFTPConfig
}

func (sftp *SFTP) Debug(msg string, v ...interface{}) {
	if sftp.Config.Debug {
		log.Info().Msgf(msg, v...)
	}
}

func (sftp *SFTP) Kind() string {
	return "SFTP"
}

func (sftp *SFTP) Connect(_ context.Context) error {
	authMethods := make([]ssh.AuthMethod, 0)

	if sftp.Config.Key == "" && sftp.Config.Password == "" {
		return errors.New("please specify sftp.key or sftp.password for authentication")
	}

	if sftp.Config.Key != "" {
		fSftpKey, err := os.ReadFile(sftp.Config.Key)
		if err != nil {
			return errors.Wrap(err, "SFTP Connect ReadFile key")
		}
		sftpKey, err := ssh.ParsePrivateKey(fSftpKey)
		if err != nil {
			return errors.Wrap(err, "SFTP Connect ParsePrivateKey")
		}

		authMethods = append(authMethods, ssh.PublicKeys(sftpKey))
	}

	if sftp.Config.Password != "" {
		authMethods = append(authMethods, ssh.Password(sftp.Config.Password))
	}

	sftpConfig := &ssh.ClientConfig{
		User:            sftp.Config.Username,
		Auth:            authMethods,
		HostKeyCallback: ssh.InsecureIgnoreHostKey(),
	}
	if sftp.Config.KnownHosts != "" {
		hostKeyCallback, err := knownhosts.New(sftp.Config.KnownHosts)
		if err != nil {
			return errors.Wrap(err, "SFTP Connect knownhosts.New")
		}
		hostKeyAlgorithms, err := knownHostsAlgorithms(sftp.Config.KnownHosts)
		if err != nil {
			return errors.Wrap(err, "SFTP Connect read known_hosts")
		}
		sftpConfig.HostKeyCallback = hostKeyCallback
		sftpConfig.HostKeyAlgorithms = hostKeyAlgorithms
	}
	addr := fmt.Sprintf("%s:%d", sftp.Config.Address, sftp.Config.Port)
	sftp.Debug("[SFTP_DEBUG] try connect to tcp://%s", addr)
	sshConnection, err := ssh.Dial("tcp", addr, sftpConfig)
	if err != nil {
		return errors.Wrap(err, "SFTP Connect ssh.Dial")
	}
	clientOptions := make([]libSFTP.ClientOption, 0)
	if sftp.Config.Concurrency > 0 {
		clientOptions = append(
			clientOptions,
			libSFTP.UseConcurrentReads(true),
			libSFTP.UseConcurrentWrites(true),
			libSFTP.MaxConcurrentRequestsPerFile(sftp.Config.Concurrency),
		)
	}
	// MaxPacketUnchecked allows payloads above the 32KB default for servers that support them, see https://github.com/Altinity/clickhouse-backup/issues/1376
	if sftp.Config.MaxPacketSize > 0 {
		clientOptions = append(clientOptions, libSFTP.MaxPacketUnchecked(sftp.Config.MaxPacketSize))
	}
	sftpConnection, err := libSFTP.NewClient(sshConnection, clientOptions...)
	if err != nil {
		return errors.Wrap(err, "SFTP Connect NewClient")
	}

	sftp.sftpClient = sftpConnection
	sftp.sshClient = sshConnection
	return nil
}

func (sftp *SFTP) Close(_ context.Context) error {
	if err := sftp.sftpClient.Close(); err != nil {
		return errors.Wrap(err, "sftpClient.Close()")
	}
	if err := sftp.sshClient.Close(); err != nil {
		return errors.Wrap(err, "sshClient.Close()")
	}
	return nil
}

func (sftp *SFTP) StatFile(ctx context.Context, key string) (RemoteFile, error) {
	return sftp.StatFileAbsolute(ctx, path.Join(sftp.Config.Path, key))
}

func (sftp *SFTP) StatFileAbsolute(_ context.Context, key string) (RemoteFile, error) {
	stat, err := sftp.sftpClient.Stat(key)
	if err != nil {
		sftp.Debug("[SFTP_DEBUG] StatFile::STAT %s return error %v", key, err)
		if strings.Contains(err.Error(), "not exist") {
			return nil, NewErrNotFound(key)
		}
		return nil, errors.Wrap(err, "SFTP StatFileAbsolute Stat")
	}

	return &sftpFile{
		size:         stat.Size(),
		lastModified: stat.ModTime(),
		name:         stat.Name(),
	}, nil
}

func (sftp *SFTP) DeleteFile(ctx context.Context, key string) error {
	sftp.Debug("[SFTP_DEBUG] Delete %s", key)
	filePath := path.Join(sftp.Config.Path, key)

	fileStat, err := sftp.sftpClient.Stat(filePath)
	if err != nil {
		sftp.Debug("[SFTP_DEBUG] Delete::STAT %s return error %v", filePath, err)
		// A non-existent file is not an error for a delete operation —
		// treat it as an idempotent no-op, same as S3/GCS/AzBlob
		// (e.g. cas-delete walks + deletes the metadata subtree after
		// already deleting metadata.json in the first step).
		if os.IsNotExist(err) {
			return nil
		}
		return errors.WithMessage(err, "SFTP DeleteFile Stat")
	}
	if fileStat.IsDir() {
		return sftp.DeleteDirectory(ctx, filePath)
	}

	return sftp.sftpClient.Remove(filePath)
}

func (sftp *SFTP) DeleteDirectory(ctx context.Context, dirPath string) error {
	sftp.Debug("[SFTP_DEBUG] DeleteDirectory %s", dirPath)
	defer func() {
		if err := sftp.sftpClient.RemoveDirectory(dirPath); err != nil {
			log.Warn().Msgf("RemoveDirectory err=%v", err)
		}
	}()

	files, err := sftp.sftpClient.ReadDir(dirPath)
	if err != nil {
		sftp.Debug("[SFTP_DEBUG] DeleteDirectory::ReadDir %s return error %v", dirPath, err)
		return errors.Wrap(err, "SFTP DeleteDirectory ReadDir")
	}
	for _, file := range files {
		filePath := path.Join(dirPath, file.Name())
		if file.IsDir() {
			if err := sftp.DeleteDirectory(ctx, filePath); err != nil {
				log.Warn().Msgf("sftp.DeleteDirectory(%s) err=%v", filePath, err)
			}
		} else {
			if err := sftp.sftpClient.Remove(filePath); err != nil {
				log.Warn().Msgf("sftp.Remove(%s) err=%v", filePath, err)
			}
		}
	}

	return nil
}

func (sftp *SFTP) Walk(ctx context.Context, remotePath string, recursive bool, process func(context.Context, RemoteFile) error) error {
	prefix := path.Join(sftp.Config.Path, remotePath)
	return sftp.WalkAbsolute(ctx, prefix, recursive, process)
}

func (sftp *SFTP) WalkAbsolute(ctx context.Context, prefix string, recursive bool, process func(context.Context, RemoteFile) error) error {
	sftp.Debug("[SFTP_DEBUG] Walk %s, recursive=%v", prefix, recursive)

	if recursive {
		walker := sftp.sftpClient.Walk(prefix)
		for walker.Step() {
			if err := walker.Err(); err != nil {
				// absent prefix is an empty listing like on object storages, https://github.com/Altinity/clickhouse-backup/issues/1706
				if walker.Path() == prefix && errors.Is(err, os.ErrNotExist) {
					return nil
				}
				return errors.Wrap(err, "SFTP WalkAbsolute walker.Err")
			}
			entry := walker.Stat()
			if entry == nil {
				continue
			}
			// walker emits the root and directory entries while descending, process only files like object storages do
			if entry.IsDir() {
				continue
			}
			relName, _ := filepath.Rel(prefix, walker.Path())
			err := process(ctx, &sftpFile{
				size:         entry.Size(),
				lastModified: entry.ModTime(),
				name:         relName,
			})
			if err != nil {
				return errors.Wrap(err, "SFTP WalkAbsolute process")
			}
		}
	} else {
		entries, err := sftp.sftpClient.ReadDir(prefix)
		if err != nil {
			sftp.Debug("[SFTP_DEBUG] Walk::NonRecursive::ReadDir %s return error %v", prefix, err)
			// absent prefix is an empty listing like on object storages, https://github.com/Altinity/clickhouse-backup/issues/1706
			if errors.Is(err, os.ErrNotExist) {
				return nil
			}
			return errors.Wrap(err, "SFTP WalkAbsolute ReadDir")
		}
		for _, entry := range entries {
			err := process(ctx, &sftpFile{
				size:         entry.Size(),
				lastModified: entry.ModTime(),
				name:         entry.Name(),
			})
			if err != nil {
				return errors.Wrap(err, "SFTP WalkAbsolute process entry")
			}
		}
	}
	return nil
}

func (sftp *SFTP) GetFileReader(ctx context.Context, key string) (io.ReadCloser, error) {
	return sftp.GetFileReaderAbsolute(ctx, path.Join(sftp.Config.Path, key))
}

func (sftp *SFTP) GetFileReaderAbsolute(_ context.Context, key string) (io.ReadCloser, error) {
	return sftp.sftpClient.OpenFile(key, syscall.O_RDWR)
}

func (sftp *SFTP) GetFileReaderWithLocalPath(ctx context.Context, key, _ string, _ int64) (io.ReadCloser, error) {
	return sftp.GetFileReader(ctx, key)
}

func (sftp *SFTP) PutFile(ctx context.Context, key string, r io.ReadCloser, localSize int64) error {
	return sftp.PutFileAbsolute(ctx, path.Join(sftp.Config.Path, key), r, localSize)
}

func (sftp *SFTP) PutFileAbsolute(_ context.Context, key string, r io.ReadCloser, _ int64) error {
	if err := sftp.sftpClient.MkdirAll(path.Dir(key)); err != nil {
		log.Warn().Msgf("sftp.sftpClient.MkdirAll(%s) err=%v", path.Dir(key), err)
	}
	remoteFile, err := sftp.sftpClient.Create(key)
	if err != nil {
		return errors.Wrap(err, "SFTP PutFileAbsolute Create")
	}
	defer func() {
		if err := remoteFile.Close(); err != nil {
			log.Warn().Msgf("can't close %s err=%v", key, err)
		}
	}()
	// ReadFrom keeps several writes in flight only when it can learn the size of r,
	// an io.Pipe from the compressor has none and gets one write per round trip, see https://github.com/Altinity/clickhouse-backup/issues/1607
	if sftp.Config.Concurrency > 0 {
		_, err = remoteFile.ReadFromWithConcurrency(r, sftp.Config.Concurrency)
	} else {
		_, err = remoteFile.ReadFrom(r)
	}
	if err != nil {
		return errors.Wrap(err, "SFTP PutFileAbsolute ReadFrom")
	}
	return nil
}

// PutFileAbsoluteIfAbsent atomically creates the file at key only if it
// doesn't already exist, using the SFTP O_EXCL flag (SSH_FXF_EXCL on the
// wire). Mandatory in SFTPv3+; honored by OpenSSH and most third-party
// servers. Returns (false, nil) if the file already exists.
func (sftp *SFTP) PutFileAbsoluteIfAbsent(ctx context.Context, key string, r io.ReadCloser, localSize int64) (bool, error) {
	if err := sftp.sftpClient.MkdirAll(path.Dir(key)); err != nil {
		log.Warn().Msgf("sftp.sftpClient.MkdirAll(%s) err=%v", path.Dir(key), err)
	}
	f, err := sftp.sftpClient.OpenFile(key, os.O_WRONLY|os.O_CREATE|os.O_EXCL)
	if err != nil {
		if isSFTPAlreadyExists(err) {
			return false, nil
		}
		// Some servers (proftpd, OpenSSH SFTPv3) return generic SSH_FX_FAILURE
		// when O_EXCL hits an existing file. Disambiguate via Stat.
		if _, statErr := sftp.sftpClient.Stat(key); statErr == nil {
			return false, nil
		}
		return false, errors.WithMessage(err, "SFTP PutFileAbsoluteIfAbsent OpenFile")
	}
	closed := false
	defer func() {
		if !closed {
			if cerr := f.Close(); cerr != nil {
				log.Warn().Msgf("can't close %s err=%v", key, cerr)
			}
		}
	}()
	if _, err := f.ReadFrom(r); err != nil {
		// Best-effort cleanup: if the write failed mid-stream, remove the
		// partial file so the next attempt sees the slot as available.
		// Close the file handle first — some SFTP servers refuse to delete
		// an open file.
		closed = true
		_ = f.Close()
		_ = sftp.sftpClient.Remove(key)
		return false, errors.WithMessage(err, "SFTP PutFileAbsoluteIfAbsent ReadFrom")
	}
	// Explicitly close on success path so we propagate any flush/sync error.
	// If close fails the file may be corrupt; remove it so the next caller
	// sees the slot as available and can retry.
	closed = true
	if err := f.Close(); err != nil {
		_ = sftp.sftpClient.Remove(key)
		return false, errors.WithMessage(err, "SFTP PutFileAbsoluteIfAbsent Close")
	}
	return true, nil
}

// PutFileIfAbsent is the path-prefixed variant of PutFileAbsoluteIfAbsent.
// It prepends sftp.Config.Path to key, matching PutFile semantics.
func (sftp *SFTP) PutFileIfAbsent(ctx context.Context, key string, r io.ReadCloser, localSize int64) (bool, error) {
	return sftp.PutFileAbsoluteIfAbsent(ctx, path.Join(sftp.Config.Path, key), r, localSize)
}

// isSFTPAlreadyExists returns true if err is the SFTP server's response
// to opening with O_EXCL when the target exists. The pkg/sftp library
// surfaces this with varying wrapping depending on the protocol version
// and server; we cover both os.ErrExist and the textual fallback.
func isSFTPAlreadyExists(err error) bool {
	if stderrors.Is(err, os.ErrExist) {
		return true
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "file exists") || strings.Contains(msg, "file already exists")
}

// CopyObject copy file inside the same SFTP server (like `echo "cp src dst" | sftp -b -`), srcBucket is ignored,
// uses the `copy-data` SFTP protocol extension (OpenSSH 9.0+) for server-side copy,
// falls back to `hardlink@openssh.com` (OpenSSH 5.7+, backup files are immutable so a hardlink is equivalent to a copy),
// streams through the client as the last resort
func (sftp *SFTP) CopyObject(ctx context.Context, srcSize int64, srcBucket, srcKey, dstKey string, _ SSECustomer) (int64, error) {
	// non-empty srcBucket means the source lives in a bucket-based storage (object disk),
	// copy inside the SFTP server is impossible, fail fast so callers fall back to streaming
	if srcBucket != "" {
		return 0, errors.Wrapf(ErrCopyObjectUnsupported, "CopyObject from bucket %s for %s", srcBucket, sftp.Kind())
	}
	sftp.Debug("[SFTP_DEBUG] CopyObject %s -> %s", srcKey, dstKey)
	if err := sftp.sftpClient.MkdirAll(path.Dir(dstKey)); err != nil {
		log.Warn().Msgf("sftp.sftpClient.MkdirAll(%s) err=%v", path.Dir(dstKey), err)
	}
	if _, supported := sftp.sftpClient.HasExtension("copy-data"); supported {
		copyErr := sftp.copyDataServerSide(srcKey, dstKey)
		if copyErr == nil {
			return srcSize, nil
		}
		log.Warn().Msgf("SFTP CopyObject `copy-data` %s -> %s error: %v, will try hardlink", srcKey, dstKey, copyErr)
	}
	// remove possible leftover from a failed previous attempt, Link fails when dstKey exists
	if removeErr := sftp.sftpClient.Remove(dstKey); removeErr != nil && !strings.Contains(removeErr.Error(), "not exist") {
		sftp.Debug("[SFTP_DEBUG] CopyObject Remove(%s) err=%v", dstKey, removeErr)
	}
	linkErr := sftp.sftpClient.Link(srcKey, dstKey)
	if linkErr == nil {
		return srcSize, nil
	}
	log.Warn().Msgf("SFTP CopyObject hardlink %s -> %s error: %v, will stream through the client", srcKey, dstKey, linkErr)
	reader, err := sftp.GetFileReaderAbsolute(ctx, srcKey)
	if err != nil {
		return 0, errors.Wrapf(err, "SFTP CopyObject GetFileReaderAbsolute(%s)", srcKey)
	}
	defer func() {
		if closeErr := reader.Close(); closeErr != nil {
			log.Warn().Msgf("SFTP CopyObject can't close reader for %s error: %v", srcKey, closeErr)
		}
	}()
	if err = sftp.PutFileAbsolute(ctx, dstKey, reader, srcSize); err != nil {
		return 0, errors.Wrapf(err, "SFTP CopyObject PutFileAbsolute(%s)", dstKey)
	}
	return srcSize, nil
}

// SFTP protocol constants for copyDataServerSide, see https://datatracker.ietf.org/doc/html/draft-ietf-secsh-filexfer-02
// and the `copy-data` extension https://datatracker.ietf.org/doc/html/draft-ietf-secsh-filexfer-extensions-00#section-7
const (
	sshFxpInit     = 1
	sshFxpVersion  = 2
	sshFxpOpen     = 3
	sshFxpClose    = 4
	sshFxpStatus   = 101
	sshFxpHandle   = 102
	sshFxpExtended = 200

	sshFxOK = 0

	sshFxfRead  = 0x00000001
	sshFxfWrite = 0x00000002
	sshFxfCreat = 0x00000008
	sshFxfTrunc = 0x00000010
)

// copyDataServerSide sends the `copy-data` extended request over a dedicated `sftp` subsystem channel,
// pkg/sftp v1.13 doesn't expose file handles or arbitrary extended requests, so speak the wire protocol directly
func (sftp *SFTP) copyDataServerSide(srcKey, dstKey string) error {
	session, err := sftp.sshClient.NewSession()
	if err != nil {
		return errors.Wrap(err, "NewSession")
	}
	defer func() {
		if closeErr := session.Close(); closeErr != nil && closeErr != io.EOF {
			log.Warn().Msgf("SFTP copyDataServerSide session.Close error: %v", closeErr)
		}
	}()
	stdin, err := session.StdinPipe()
	if err != nil {
		return errors.Wrap(err, "StdinPipe")
	}
	stdout, err := session.StdoutPipe()
	if err != nil {
		return errors.Wrap(err, "StdoutPipe")
	}
	if err = session.RequestSubsystem("sftp"); err != nil {
		return errors.Wrap(err, "RequestSubsystem(sftp)")
	}

	if err = sftpWritePacket(stdin, []byte{sshFxpInit, 0, 0, 0, 3}); err != nil {
		return errors.Wrap(err, "send SSH_FXP_INIT")
	}
	packetType, _, err := sftpReadPacket(stdout)
	if err != nil {
		return errors.Wrap(err, "read SSH_FXP_VERSION")
	}
	if packetType != sshFxpVersion {
		return errors.Errorf("expected SSH_FXP_VERSION got packet type %d", packetType)
	}

	srcHandle, err := sftpOpen(stdin, stdout, 1, srcKey, sshFxfRead)
	if err != nil {
		return errors.Wrapf(err, "SSH_FXP_OPEN %s", srcKey)
	}
	dstHandle, err := sftpOpen(stdin, stdout, 2, dstKey, sshFxfWrite|sshFxfCreat|sshFxfTrunc)
	if err != nil {
		return errors.Wrapf(err, "SSH_FXP_OPEN %s", dstKey)
	}

	copyData := []byte{sshFxpExtended}
	copyData = sftpAppendUint32(copyData, 3) // request-id
	copyData = sftpAppendString(copyData, "copy-data")
	copyData = sftpAppendString(copyData, srcHandle)
	copyData = sftpAppendUint64(copyData, 0) // read-from-offset
	copyData = sftpAppendUint64(copyData, 0) // read-data-length, 0 means until EOF
	copyData = sftpAppendString(copyData, dstHandle)
	copyData = sftpAppendUint64(copyData, 0) // write-to-offset
	if err = sftpWritePacket(stdin, copyData); err != nil {
		return errors.Wrap(err, "send `copy-data` extended request")
	}
	copyErr := sftpExpectStatusOK(stdout, 3, "copy-data")

	for requestId, handle := range map[uint32]string{4: srcHandle, 5: dstHandle} {
		closePacket := []byte{sshFxpClose}
		closePacket = sftpAppendUint32(closePacket, requestId)
		closePacket = sftpAppendString(closePacket, handle)
		if err = sftpWritePacket(stdin, closePacket); err != nil {
			return errors.Wrap(err, "send SSH_FXP_CLOSE")
		}
		if closeErr := sftpExpectStatusOK(stdout, requestId, "SSH_FXP_CLOSE"); closeErr != nil && copyErr == nil {
			log.Warn().Msgf("SFTP copyDataServerSide close handle error: %v", closeErr)
		}
	}
	return copyErr
}

// sftpOpen sends SSH_FXP_OPEN and returns the file handle
func sftpOpen(stdin io.Writer, stdout io.Reader, requestId uint32, filePath string, pflags uint32) (string, error) {
	packet := []byte{sshFxpOpen}
	packet = sftpAppendUint32(packet, requestId)
	packet = sftpAppendString(packet, filePath)
	packet = sftpAppendUint32(packet, pflags)
	packet = sftpAppendUint32(packet, 0) // empty ATTRS flags
	if err := sftpWritePacket(stdin, packet); err != nil {
		return "", err
	}
	packetType, packetBody, err := sftpReadPacket(stdout)
	if err != nil {
		return "", err
	}
	if len(packetBody) < 4 || binary.BigEndian.Uint32(packetBody[:4]) != requestId {
		return "", errors.Errorf("unexpected request-id in response to SSH_FXP_OPEN")
	}
	if packetType == sshFxpStatus {
		return "", sftpStatusToError(packetBody[4:])
	}
	if packetType != sshFxpHandle {
		return "", errors.Errorf("expected SSH_FXP_HANDLE got packet type %d", packetType)
	}
	if len(packetBody) < 8 {
		return "", errors.Errorf("truncated SSH_FXP_HANDLE response")
	}
	handleLen := binary.BigEndian.Uint32(packetBody[4:8])
	if len(packetBody) < int(8+handleLen) {
		return "", errors.Errorf("truncated SSH_FXP_HANDLE response")
	}
	return string(packetBody[8 : 8+handleLen]), nil
}

// sftpExpectStatusOK reads one packet and expects SSH_FXP_STATUS with SSH_FX_OK
func sftpExpectStatusOK(stdout io.Reader, requestId uint32, operation string) error {
	packetType, packetBody, err := sftpReadPacket(stdout)
	if err != nil {
		return errors.Wrapf(err, "read %s response", operation)
	}
	if packetType != sshFxpStatus || len(packetBody) < 4 {
		return errors.Errorf("expected SSH_FXP_STATUS for %s got packet type %d", operation, packetType)
	}
	if binary.BigEndian.Uint32(packetBody[:4]) != requestId {
		return errors.Errorf("unexpected request-id in response to %s", operation)
	}
	if statusErr := sftpStatusToError(packetBody[4:]); statusErr != nil {
		return errors.Wrap(statusErr, operation)
	}
	return nil
}

func sftpStatusToError(statusBody []byte) error {
	if len(statusBody) < 4 {
		return errors.Errorf("truncated SSH_FXP_STATUS packet")
	}
	statusCode := binary.BigEndian.Uint32(statusBody[:4])
	if statusCode == sshFxOK {
		return nil
	}
	message := ""
	if len(statusBody) >= 8 {
		messageLen := binary.BigEndian.Uint32(statusBody[4:8])
		if len(statusBody) >= int(8+messageLen) {
			message = string(statusBody[8 : 8+messageLen])
		}
	}
	return errors.Errorf("SSH_FXP_STATUS code=%d %s", statusCode, message)
}

func sftpWritePacket(stdin io.Writer, packet []byte) error {
	packetLen := make([]byte, 4)
	binary.BigEndian.PutUint32(packetLen, uint32(len(packet)))
	if _, err := stdin.Write(packetLen); err != nil {
		return err
	}
	_, err := stdin.Write(packet)
	return err
}

func sftpReadPacket(stdout io.Reader) (byte, []byte, error) {
	packetLen := make([]byte, 4)
	if _, err := io.ReadFull(stdout, packetLen); err != nil {
		return 0, nil, err
	}
	packet := make([]byte, binary.BigEndian.Uint32(packetLen))
	if _, err := io.ReadFull(stdout, packet); err != nil {
		return 0, nil, err
	}
	if len(packet) < 1 {
		return 0, nil, errors.Errorf("empty SFTP packet")
	}
	return packet[0], packet[1:], nil
}

func sftpAppendUint32(packet []byte, v uint32) []byte {
	return binary.BigEndian.AppendUint32(packet, v)
}

func sftpAppendUint64(packet []byte, v uint64) []byte {
	return binary.BigEndian.AppendUint64(packet, v)
}

func sftpAppendString(packet []byte, s string) []byte {
	packet = binary.BigEndian.AppendUint32(packet, uint32(len(s)))
	return append(packet, s...)
}

func (sftp *SFTP) DeleteFileFromObjectDiskBackup(ctx context.Context, key string) error {
	sftp.Debug("[SFTP_DEBUG] DeleteFileFromObjectDiskBackup %s", key)
	filePath := path.Join(sftp.Config.ObjectDiskPath, key)

	fileStat, err := sftp.sftpClient.Stat(filePath)
	if err != nil {
		sftp.Debug("[SFTP_DEBUG] DeleteFileFromObjectDiskBackup::STAT %s return error %v", filePath, err)
		return errors.Wrap(err, "SFTP DeleteFileFromObjectDiskBackup Stat")
	}
	if fileStat.IsDir() {
		return sftp.DeleteDirectory(ctx, filePath)
	}

	return sftp.sftpClient.Remove(filePath)
}

// DeleteKeys implements BatchDeleter interface for SFTP
// SFTP uses sequential deletion due to protocol limitations (single connection)
func (sftp *SFTP) DeleteKeys(ctx context.Context, keys []string) error {
	return sftp.deleteKeysBatch(ctx, keys, sftp.Config.Path, "DeleteKeys")
}

// DeleteKeysFromObjectDiskBackup implements BatchDeleter interface for SFTP
func (sftp *SFTP) DeleteKeysFromObjectDiskBackup(ctx context.Context, keys []string) error {
	return sftp.deleteKeysBatch(ctx, keys, sftp.Config.ObjectDiskPath, "DeleteKeysFromObjectDiskBackup")
}

// deleteKeysBatch deletes keys sequentially under basePath, shared by DeleteKeys and DeleteKeysFromObjectDiskBackup
func (sftp *SFTP) deleteKeysBatch(ctx context.Context, keys []string, basePath, logPrefix string) error {
	if len(keys) == 0 {
		return nil
	}

	sftp.Debug("[SFTP_DEBUG] %s: deleting %d keys sequentially", logPrefix, len(keys))

	var failures []KeyError
	deletedCount := 0

	for _, key := range keys {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}

		filePath := path.Join(basePath, key)
		err := sftp.deleteKeyInternal(ctx, filePath)
		if err != nil {
			// Check if it's a "not found" error - that's OK
			if strings.Contains(err.Error(), "not exist") {
				deletedCount++
				continue
			}
			failures = append(failures, KeyError{Key: key, Err: err})
			continue
		}
		deletedCount++
	}

	if len(failures) > 0 {
		return &BatchDeleteError{
			Message:  fmt.Sprintf("SFTP batch delete: %d keys deleted, %d failed", deletedCount, len(failures)),
			Failures: failures,
		}
	}

	log.Debug().Msgf("SFTP batch delete: successfully deleted %d keys", deletedCount)
	return nil
}

// deleteKeyInternal deletes a single key (file or directory)
func (sftp *SFTP) deleteKeyInternal(ctx context.Context, filePath string) error {
	fileStat, err := sftp.sftpClient.Stat(filePath)
	if err != nil {
		return errors.Wrap(err, "SFTP deleteKeyInternal Stat")
	}
	if fileStat.IsDir() {
		return sftp.DeleteDirectory(ctx, filePath)
	}
	return sftp.sftpClient.Remove(filePath)
}

// Implement RemoteFile
type sftpFile struct {
	size         int64
	lastModified time.Time
	name         string
}

func (file *sftpFile) Size() int64 {
	return file.size
}

func (file *sftpFile) LastModified() time.Time {
	return file.lastModified
}

func (file *sftpFile) Name() string {
	return file.name
}

// knownHostsAlgorithms returns the host key algorithms for the key types in a
// known_hosts file, so the server offers a key the file can verify instead of
// failing with "key mismatch" on a different key type.
func knownHostsAlgorithms(path string) ([]string, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	seen := map[string]bool{}
	algorithms := make([]string, 0)
	add := func(algorithm string) {
		if !seen[algorithm] {
			seen[algorithm] = true
			algorithms = append(algorithms, algorithm)
		}
	}
	for len(data) > 0 {
		var key ssh.PublicKey
		_, _, key, _, data, err = ssh.ParseKnownHosts(data)
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, err
		}
		if key.Type() == ssh.KeyAlgoRSA {
			add(ssh.KeyAlgoRSASHA512)
			add(ssh.KeyAlgoRSASHA256)
		}
		add(key.Type())
	}
	if len(algorithms) == 0 {
		return nil, errors.Errorf("no host keys in %s", path)
	}
	return algorithms, nil
}

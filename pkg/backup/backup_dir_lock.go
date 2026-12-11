package backup

import (
	"os"
	"path"
	"sync"
	"syscall"

	"github.com/pkg/errors"
	"github.com/rs/zerolog/log"
)

type backupDirLock struct {
	file *os.File
	refs int
}

// backupDirLocks - shared locks held by this process, goroutines working on the same backup share one flock
var (
	backupDirLocksMutex sync.Mutex
	backupDirLocks      = map[string]*backupDirLock{}
)

// backupDirLockPath - <default_data_path>/backup/.<backup_name>.lock - every process which writes into a local backup directory without
// metadata.json holds a shared flock on it, cleanPartialRequiredBackup removes such a directory only under an exclusive flock.
// The file lives next to the directory, so removing the directory never removes the lock which protects it, GetLocalBackups
// lists directories only. flock works across containers sharing the volume and the kernel releases it when the process dies,
// see https://github.com/Altinity/clickhouse-backup/issues/1634
func backupDirLockPath(defaultDataPath, backupName string) string {
	return path.Join(defaultDataPath, "backup", "."+backupName+".lock")
}

// lockBackupDir takes a shared lock of the local backup directory, the returned function releases it
func lockBackupDir(defaultDataPath, backupName string) (func(), error) {
	lockPath := backupDirLockPath(defaultDataPath, backupName)
	backupDirLocksMutex.Lock()
	defer backupDirLocksMutex.Unlock()
	lock, exists := backupDirLocks[lockPath]
	if !exists {
		f, err := openBackupDirLock(lockPath, syscall.LOCK_SH)
		if err != nil {
			return nil, err
		}
		lock = &backupDirLock{file: f}
		backupDirLocks[lockPath] = lock
	}
	lock.refs++
	var once sync.Once
	return func() {
		once.Do(func() {
			backupDirLocksMutex.Lock()
			defer backupDirLocksMutex.Unlock()
			if lock.refs--; lock.refs == 0 {
				delete(backupDirLocks, lockPath)
				closeBackupDirLock(lock.file, lockPath)
			}
		})
	}, nil
}

// tryLockBackupDirExclusive returns nil file without error when another process holds the lock,
// release the returned file with closeBackupDirLock
func tryLockBackupDirExclusive(defaultDataPath, backupName string) (*os.File, error) {
	return openBackupDirLock(backupDirLockPath(defaultDataPath, backupName), syscall.LOCK_EX|syscall.LOCK_NB)
}

// openBackupDirLock creates the lock file and flocks it, retries when the file was unlinked by closeBackupDirLock
// while waiting for the lock
func openBackupDirLock(lockPath string, how int) (*os.File, error) {
	for {
		if err := os.MkdirAll(path.Dir(lockPath), 0750); err != nil {
			return nil, errors.Wrapf(err, "os.MkdirAll %s", path.Dir(lockPath))
		}
		f, err := os.OpenFile(lockPath, os.O_RDWR|os.O_CREATE, 0640)
		if err != nil {
			return nil, errors.Wrapf(err, "os.OpenFile %s", lockPath)
		}
		if err = syscall.Flock(int(f.Fd()), how); err != nil {
			_ = f.Close()
			if errors.Is(err, syscall.EWOULDBLOCK) {
				return nil, nil
			}
			return nil, errors.Wrapf(err, "flock %s", lockPath)
		}
		if isLockFileLinked(f, lockPath) {
			return f, nil
		}
		_ = f.Close()
	}
}

// closeBackupDirLock removes the lock file when nobody else holds it and releases the lock
func closeBackupDirLock(f *os.File, lockPath string) {
	if syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB) == nil && isLockFileLinked(f, lockPath) {
		if err := os.Remove(lockPath); err != nil && !os.IsNotExist(err) {
			log.Warn().Msgf("can't remove %s: %v", lockPath, err)
		}
	}
	if err := f.Close(); err != nil {
		log.Warn().Msgf("can't close %s: %v", lockPath, err)
	}
}

func isLockFileLinked(f *os.File, lockPath string) bool {
	fileInfo, err := f.Stat()
	if err != nil {
		return false
	}
	pathInfo, err := os.Stat(lockPath)
	return err == nil && os.SameFile(fileInfo, pathInfo)
}

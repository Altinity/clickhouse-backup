package storage

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Altinity/clickhouse-backup/v2/pkg/config"
)

// TestIsFTPDirAlreadyExists MkdirAll must treat an existing directory as success and cache it,
// otherwise every concurrent uploaded object re-issues MKD for the same directories
func TestIsFTPDirAlreadyExists(t *testing.T) {
	assert.True(t, isFTPDirAlreadyExists(errors.New(`550 "object_disk/22_3: File exists"`)))
	assert.True(t, isFTPDirAlreadyExists(errors.New("521 Directory already exists")))
	assert.False(t, isFTPDirAlreadyExists(errors.New(`550 "object_disk/22_3: Permission denied"`)))
	assert.False(t, isFTPDirAlreadyExists(errors.New(`550 "object_disk/22_3: No such file or directory"`)))
	assert.False(t, isFTPDirAlreadyExists(errors.New("550 parent directory does not exists")))
	// vsftpd replies the same for an existing directory and for a real failure, MkdirAll resolves it with a CWD probe
	assert.False(t, isFTPDirAlreadyExists(errors.New(`550 "Create directory operation failed."`)))
}

// TestForgetDirCache a failed store proves the cached directory tree is stale, all its levels
// have to be dropped so the retry re-creates them
func TestForgetDirCache(t *testing.T) {
	f := &FTP{dirCache: map[string]bool{
		"object_disk":                  true,
		"object_disk/22_3":             true,
		"object_disk/22_3/backup":      true,
		"object_disk/22_3/backup/disk": true,
		"other":                        true,
	}}
	f.forgetDirCache("/object_disk/22_3/backup/disk")
	assert.Equal(t, map[string]bool{"other": true}, f.dirCache)
}

// startRetrFailingFTP starts a minimal FTP server that answers every RETR with 550.
func startRetrFailingFTP(t *testing.T) string {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = ln.Close() })
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func(c net.Conn) {
				defer c.Close()
				reply := func(format string, a ...any) { _, _ = fmt.Fprintf(c, format+"\r\n", a...) }
				reply("220 ready")
				r := bufio.NewReader(c)
				var dataLn net.Listener
				defer func() {
					if dataLn != nil {
						_ = dataLn.Close()
					}
				}()
				for {
					line, err := r.ReadString('\n')
					if err != nil {
						return
					}
					cmd, arg, _ := strings.Cut(strings.TrimRight(line, "\r\n"), " ")
					switch strings.ToUpper(cmd) {
					case "USER":
						reply("331 ok")
					case "PASS":
						reply("230 ok")
					case "FEAT":
						reply("211 no features")
					case "TYPE", "OPTS", "NOOP":
						reply("200 ok")
					case "EPSV":
						var err error
						if dataLn, err = net.Listen("tcp", "127.0.0.1:0"); err != nil {
							reply("425 no data connection")
							continue
						}
						reply("229 Entering Extended Passive Mode (|||%d|)", dataLn.Addr().(*net.TCPAddr).Port)
					case "RETR":
						// The client has dialed the data port by now; refuse the file itself.
						_ = dataLn.Close()
						dataLn = nil
						reply("550 %s: No such file or directory", arg)
					case "QUIT":
						reply("221 bye")
						return
					default:
						reply("502 not implemented")
					}
				}
			}(c)
		}
	}()
	return ln.Addr().String()
}

// TestFTPGetFileReaderReturnsConnectionOnError callers only Close the reader when there is no
// error, so a failed RETR must give its pooled connection back itself. Otherwise each failure
// keeps one connection and, once the pool is exhausted, every later read blocks.
func TestFTPGetFileReaderReturnsConnectionOnError(t *testing.T) {
	f := &FTP{Config: &config.FTPConfig{Address: startRetrFailingFTP(t), Timeout: "5s", Username: "u", Password: "p", Concurrency: 1}}
	require.NoError(t, f.Connect(context.Background()))
	t.Cleanup(func() { _ = f.Close(context.Background()) })

	done := make(chan error, 1)
	go func() {
		for i := 0; i < 20; i++ {
			_, err := f.GetFileReaderAbsolute(context.Background(), fmt.Sprintf("/missing/%d", i))
			if err == nil || !strings.Contains(err.Error(), "550") {
				done <- fmt.Errorf("read %d: got %v, want a 550 error", i, err)
				return
			}
		}
		done <- nil
	}()
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(10 * time.Second):
		t.Fatalf("GetFileReaderAbsolute blocked: connection pool exhausted, active=%d", f.clients.GetNumActive())
	}
	assert.Equal(t, 0, f.clients.GetNumActive())
}

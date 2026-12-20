package quasar

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"github.com/sirupsen/logrus"
)

const (
	walFileName    = "kine.zap.log"
	walTmpFileName = "kine.zap.log.tmp"
)

// zapWAL manages the durable append-only ZAP binary framed log file (kine.zap.log).
// Every record is protected by a ZAP1 header + IEEE CRC32 checksum. Partial or
// corrupt trailing frames from an unclean shutdown are truncated on replay.
type zapWAL struct {
	mu             sync.Mutex
	dir            string
	path           string
	file           *os.File
	syncWrites     bool
	size           atomic.Int64
	fsyncStartNano atomic.Int64
	syncHook       atomic.Pointer[func() error]
}

// openWAL opens or creates kine.zap.log in dir and replays all valid frames to
// the provided callbacks. Any truncated/corrupt tail frame is cleanly truncated.
func openWAL(
	dir string,
	syncWrites bool,
	onSnapshot func(*snapshotData) error,
	onRecord func(walRecord) error,
) (*zapWAL, error) {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, fmt.Errorf("quasar wal: mkdir %s: %w", dir, err)
	}

	// Clean up any leftover temp file from an interrupted snapshot rewrite.
	_ = os.Remove(filepath.Join(dir, walTmpFileName))

	path := filepath.Join(dir, walFileName)
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, fmt.Errorf("quasar wal: open %s: %w", path, err)
	}

	var validOffset int64
	br := bufio.NewReaderSize(f, 256*1024)
replayLoop:
	for {
		frame, n, err := readFrame(br)
		if err != nil {
			if errors.Is(err, io.EOF) {
				break replayLoop
			}
			// Torn tail write from crash: truncate back to last verified frame.
			logrus.Warnf("quasar wal: truncating corrupt/incomplete tail in %s at offset %d: %v", path, validOffset, err)
			if terr := f.Truncate(validOffset); terr != nil {
				_ = f.Close()
				return nil, fmt.Errorf("quasar wal: truncate corrupt tail: %w", terr)
			}
			if syncWrites {
				_ = f.Sync()
			}
			break replayLoop
		}

		switch frame.Type {
		case msgSnapshot:
			snap, derr := decodeSnapshotFrame(frame)
			if derr != nil {
				logrus.Warnf("quasar wal: truncating corrupt snapshot frame at offset %d: %v", validOffset, derr)
				if terr := f.Truncate(validOffset); terr != nil {
					_ = f.Close()
					return nil, fmt.Errorf("quasar wal: truncate corrupt snapshot: %w", terr)
				}
				if syncWrites {
					_ = f.Sync()
				}
				break replayLoop
			}
			if err := onSnapshot(snap); err != nil {
				_ = f.Close()
				return nil, fmt.Errorf("quasar wal: replay snapshot: %w", err)
			}
		case msgLogEntry, msgCompact, msgTerm:
			rec, derr := decodeWALRecord(frame)
			if derr != nil {
				logrus.Warnf("quasar wal: truncating corrupt record frame at offset %d: %v", validOffset, derr)
				if terr := f.Truncate(validOffset); terr != nil {
					_ = f.Close()
					return nil, fmt.Errorf("quasar wal: truncate corrupt record: %w", terr)
				}
				if syncWrites {
					_ = f.Sync()
				}
				break replayLoop
			}
			if err := onRecord(rec); err != nil {
				_ = f.Close()
				return nil, fmt.Errorf("quasar wal: replay record: %w", err)
			}
		default:
			_ = f.Close()
			return nil, fmt.Errorf("quasar wal: unknown frame type 0x%02x at offset %d", frame.Type, validOffset)
		}

		validOffset += int64(n)
	}

	if _, err := f.Seek(validOffset, io.SeekStart); err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("quasar wal: seek end: %w", err)
	}

	w := &zapWAL{
		dir:        dir,
		path:       path,
		file:       f,
		syncWrites: syncWrites,
	}
	w.size.Store(validOffset)
	return w, nil
}

// FsyncStalled reports whether an in-flight WAL fsync has been running longer
// than threshold. Safe to call concurrently from heartbeat goroutines.
func (w *zapWAL) FsyncStalled(threshold time.Duration) bool {
	if threshold <= 0 {
		return false
	}
	start := w.fsyncStartNano.Load()
	if start == 0 {
		return false
	}
	return time.Since(time.Unix(0, start)) >= threshold
}

// setSyncHook installs an optional test hook invoked before fsync.
func (w *zapWAL) setSyncHook(fn func() error) {
	if fn == nil {
		w.syncHook.Store(nil)
		return
	}
	w.syncHook.Store(&fn)
}

func (w *zapWAL) syncFile(f *os.File) error {
	w.fsyncStartNano.Store(time.Now().UnixNano())
	defer w.fsyncStartNano.Store(0)

	if hook := w.syncHook.Load(); hook != nil {
		if err := (*hook)(); err != nil {
			return err
		}
	}
	if w.syncWrites {
		return f.Sync()
	}
	return nil
}

// Append writes one or more WAL records as ZAP frames and optionally fsyncs.
func (w *zapWAL) Append(records ...walRecord) error {
	if len(records) == 0 {
		return nil
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.file == nil {
		return errors.New("quasar wal: closed")
	}

	var totalBytes int64
	for i := range records {
		frame := encodeWALRecord(&records[i])
		n, err := writeFrame(w.file, frame)
		if err != nil {
			return fmt.Errorf("quasar wal: write frame: %w", err)
		}
		totalBytes += int64(n)
	}

	if err := w.syncFile(w.file); err != nil {
		return fmt.Errorf("quasar wal: sync: %w", err)
	}
	w.size.Add(totalBytes)
	return nil
}

// RewriteSnapshot atomically replaces kine.zap.log with a single ZAP snapshot
// frame so compaction reclaims disk space and snapshot installs are crash-safe.
func (w *zapWAL) RewriteSnapshot(snap *snapshotData) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.file == nil {
		return errors.New("quasar wal: closed")
	}

	tmpPath := filepath.Join(w.dir, walTmpFileName)
	tmpFile, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
	if err != nil {
		return fmt.Errorf("quasar wal: open tmp snapshot: %w", err)
	}

	frame := encodeSnapshotFrame(snap)
	n, err := writeFrame(tmpFile, frame)
	if err != nil {
		_ = tmpFile.Close()
		_ = os.Remove(tmpPath)
		return fmt.Errorf("quasar wal: write snapshot frame: %w", err)
	}
	if err := w.syncFile(tmpFile); err != nil {
		_ = tmpFile.Close()
		_ = os.Remove(tmpPath)
		return fmt.Errorf("quasar wal: sync tmp snapshot: %w", err)
	}
	if err := tmpFile.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return fmt.Errorf("quasar wal: close tmp snapshot: %w", err)
	}

	if err := w.file.Close(); err != nil {
		w.file = nil
		return fmt.Errorf("quasar wal: close old log before rename: %w", err)
	}
	w.file = nil

	if err := os.Rename(tmpPath, w.path); err != nil {
		// Reopen the existing WAL so the store remains usable if rename failed.
		if reopened, rerr := os.OpenFile(w.path, os.O_RDWR, 0o600); rerr == nil {
			if _, serr := reopened.Seek(0, io.SeekEnd); serr == nil {
				w.file = reopened
			} else {
				_ = reopened.Close()
			}
		}
		return fmt.Errorf("quasar wal: rename snapshot: %w", err)
	}
	if w.syncWrites {
		if dirFile, derr := os.Open(w.dir); derr == nil {
			_ = dirFile.Sync()
			_ = dirFile.Close()
		}
	}

	newFile, err := os.OpenFile(w.path, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return fmt.Errorf("quasar wal: reopen after snapshot: %w", err)
	}
	if _, err := newFile.Seek(int64(n), io.SeekStart); err != nil {
		_ = newFile.Close()
		return fmt.Errorf("quasar wal: seek after snapshot: %w", err)
	}
	w.file = newFile
	w.size.Store(int64(n))
	return nil
}

// Size returns the current on-disk byte size of kine.zap.log.
func (w *zapWAL) Size() int64 {
	return w.size.Load()
}

// Close flushes and closes the WAL file.
func (w *zapWAL) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.file == nil {
		return nil
	}
	if w.syncWrites {
		_ = w.file.Sync()
	}
	err := w.file.Close()
	w.file = nil
	return err
}

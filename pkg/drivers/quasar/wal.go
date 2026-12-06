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
	mu         sync.Mutex
	dir        string
	path       string
	file       *os.File
	syncWrites bool
	size       atomic.Int64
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
			snap, derr := decodeSnapshotPayload(frame.Payload)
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
		case msgLogEntry, msgCompact:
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

	if w.syncWrites {
		if err := w.file.Sync(); err != nil {
			return fmt.Errorf("quasar wal: sync: %w", err)
		}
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

	frame := zapFrame{
		Type:    msgSnapshot,
		Payload: encodeSnapshotPayload(snap),
	}
	n, err := writeFrame(tmpFile, frame)
	if err != nil {
		_ = tmpFile.Close()
		_ = os.Remove(tmpPath)
		return fmt.Errorf("quasar wal: write snapshot frame: %w", err)
	}
	if w.syncWrites {
		if err := tmpFile.Sync(); err != nil {
			_ = tmpFile.Close()
			_ = os.Remove(tmpPath)
			return fmt.Errorf("quasar wal: sync tmp snapshot: %w", err)
		}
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

// StageSnapshotTmp encodes snap into kine.zap.log.tmp and fsyncs it WITHOUT
// holding w.mu, so concurrent WAL appends never block on snapshot serialization
// or multi-megabyte disk flushes.
func (w *zapWAL) StageSnapshotTmp(snap *snapshotData) (*os.File, string, int64, error) {
	tmpPath := filepath.Join(w.dir, walTmpFileName)
	tmpFile, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
	if err != nil {
		return nil, "", 0, fmt.Errorf("quasar wal: open tmp snapshot: %w", err)
	}
	frame := zapFrame{
		Type:    msgSnapshot,
		Payload: encodeSnapshotPayload(snap),
	}
	n, err := writeFrame(tmpFile, frame)
	if err != nil {
		_ = tmpFile.Close()
		_ = os.Remove(tmpPath)
		return nil, "", 0, fmt.Errorf("quasar wal: write snapshot frame: %w", err)
	}
	if w.syncWrites {
		if err := tmpFile.Sync(); err != nil {
			_ = tmpFile.Close()
			_ = os.Remove(tmpPath)
			return nil, "", 0, fmt.Errorf("quasar wal: sync tmp snapshot: %w", err)
		}
	}
	return tmpFile, tmpPath, int64(n), nil
}

// CommitStagedSnapshot appends any tail records written after snap.CurrentRevision
// to tmpFile, fsyncs the tiny delta, and atomically swaps tmpPath into kine.zap.log.
// Caller must hold mvccStore.commitMu so no concurrent Append runs during the swap.
func (w *zapWAL) CommitStagedSnapshot(tmpFile *os.File, tmpPath string, baseBytes int64, tail ...walRecord) (int64, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.file == nil {
		_ = tmpFile.Close()
		_ = os.Remove(tmpPath)
		return 0, errors.New("quasar wal: closed")
	}

	totalBytes := baseBytes
	for i := range tail {
		frame := encodeWALRecord(&tail[i])
		n, err := writeFrame(tmpFile, frame)
		if err != nil {
			_ = tmpFile.Close()
			_ = os.Remove(tmpPath)
			return 0, fmt.Errorf("quasar wal: write tail frame: %w", err)
		}
		totalBytes += int64(n)
	}
	if len(tail) > 0 && w.syncWrites {
		if err := tmpFile.Sync(); err != nil {
			_ = tmpFile.Close()
			_ = os.Remove(tmpPath)
			return 0, fmt.Errorf("quasar wal: sync tail frames: %w", err)
		}
	}
	if err := tmpFile.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return 0, fmt.Errorf("quasar wal: close tmp snapshot: %w", err)
	}

	if err := w.file.Close(); err != nil {
		w.file = nil
		return 0, fmt.Errorf("quasar wal: close old log before rename: %w", err)
	}
	w.file = nil

	if err := os.Rename(tmpPath, w.path); err != nil {
		return 0, fmt.Errorf("quasar wal: rename snapshot: %w", err)
	}
	if w.syncWrites {
		if dirFile, derr := os.Open(w.dir); derr == nil {
			_ = dirFile.Sync()
			_ = dirFile.Close()
		}
	}

	newFile, err := os.OpenFile(w.path, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return 0, fmt.Errorf("quasar wal: reopen after snapshot: %w", err)
	}
	if _, err := newFile.Seek(totalBytes, io.SeekStart); err != nil {
		_ = newFile.Close()
		return 0, fmt.Errorf("quasar wal: seek after snapshot: %w", err)
	}
	w.file = newFile
	w.size.Store(totalBytes)
	return totalBytes, nil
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

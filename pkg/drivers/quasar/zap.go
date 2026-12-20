package quasar

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"sync"

	"github.com/k3s-io/kine/pkg/server"
	"github.com/klauspost/compress/zstd"
)

// Native ZAP binary framed envelope used both for on-disk WAL/snapshot records
// (kine.zap.log) and peer-to-peer Quasar TCP transport (zero gRPC, zero protobuf).
//
// Wire / on-disk frame layout (20-byte header + payload):
//
//	[0:4]   Magic       = "ZAP1" (0x3150415A LE)
//	[4]     Version     = 1
//	[5]     MsgType     = uint8
//	[6:8]   Flags       = uint16 LE
//	[8:12]  PayloadLen  = uint32 LE (<= maxFrameSize)
//	[12:16] ReqID       = uint32 LE (0 for WAL frames)
//	[16:20] CRC32       = IEEE CRC32 over header[4:16] + payload
//	[20:..] Payload     = PayloadLen bytes
const (
	zapHeaderSize       = 20
	zapVersion          = 1
	maxFrameSize        = 512 * 1024 * 1024 // 512 MiB
	frameFlagZstd       = uint16(1 << 0)
	zstdCompressMinSize = 4096
)

var zapMagic = [4]byte{'Z', 'A', 'P', '1'}

var (
	errInvalidMagic   = errors.New("zap: invalid frame magic")
	errInvalidVersion = errors.New("zap: unsupported frame version")
	errFrameTooLarge  = errors.New("zap: frame payload exceeds limit")
	errCRCMismatch    = errors.New("zap: frame CRC32 mismatch")
	errShortPayload   = errors.New("zap: truncated payload")
)

// ZAP frame message types.
const (
	// Persistent WAL / replication record types.
	msgLogEntry uint8 = 0x01
	msgCompact  uint8 = 0x02
	msgSnapshot uint8 = 0x03
	msgTerm     uint8 = 0x04

	// Peer-to-peer Quasar TCP RPC types.
	msgHeartbeatReq    uint8 = 0x10
	msgHeartbeatResp   uint8 = 0x11
	msgAppendReq       uint8 = 0x12
	msgAppendResp      uint8 = 0x13
	msgSyncReq         uint8 = 0x14
	msgSyncResp        uint8 = 0x15
	msgForwardWriteReq uint8 = 0x16
	msgForwardWriteRsp uint8 = 0x17
	msgReadIndexReq    uint8 = 0x18
	msgReadIndexResp   uint8 = 0x19
)

// Entry flags encoded inside WALRecord.
const (
	entryFlagCreated uint8 = 1 << 0
	entryFlagDeleted uint8 = 1 << 1
)

// Forwarded write operation codes.
const (
	writeOpCreate  uint8 = 1
	writeOpUpdate  uint8 = 2
	writeOpDelete  uint8 = 3
	writeOpCompact uint8 = 4
)

// Compact error codes sent across ZAP peer RPCs.
const (
	errCodeNone      uint8 = 0
	errCodeKeyExists uint8 = 1
	errCodeCompacted uint8 = 2
	errCodeFutureRev uint8 = 3
	errCodeNoLeader  uint8 = 4
	errCodeInternal  uint8 = 5
)

// zapFrame is a decoded ZAP binary frame.
type zapFrame struct {
	Type    uint8
	Flags   uint16
	ReqID   uint32
	Payload []byte
}

func computeFrameCRC(hdr []byte, payload []byte) uint32 {
	h := crc32.NewIEEE()
	_, _ = h.Write(hdr[4:16])
	_, _ = h.Write(payload)
	return h.Sum32()
}

// encodeFrame serializes a zapFrame into a single contiguous byte slice.
func encodeFrame(f zapFrame) ([]byte, error) {
	if len(f.Payload) > maxFrameSize {
		return nil, errFrameTooLarge
	}
	buf := make([]byte, zapHeaderSize+len(f.Payload))
	copy(buf[0:4], zapMagic[:])
	buf[4] = zapVersion
	buf[5] = f.Type
	binary.LittleEndian.PutUint16(buf[6:8], f.Flags)
	binary.LittleEndian.PutUint32(buf[8:12], uint32(len(f.Payload)))
	binary.LittleEndian.PutUint32(buf[12:16], f.ReqID)
	copy(buf[zapHeaderSize:], f.Payload)
	crc := computeFrameCRC(buf[:zapHeaderSize], f.Payload)
	binary.LittleEndian.PutUint32(buf[16:20], crc)
	return buf, nil
}

// writeFrame writes a framed ZAP message to w.
func writeFrame(w io.Writer, f zapFrame) (int, error) {
	buf, err := encodeFrame(f)
	if err != nil {
		return 0, err
	}
	n, err := w.Write(buf)
	if err != nil {
		return n, err
	}
	if n != len(buf) {
		return n, io.ErrShortWrite
	}
	return n, nil
}

// readFrame reads and CRC-verifies a single ZAP frame from r.
// Returns io.EOF if 0 bytes were read before EOF; io.ErrUnexpectedEOF on a partial frame.
func readFrame(r io.Reader) (zapFrame, int, error) {
	var hdr [zapHeaderSize]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return zapFrame{}, 0, err
	}
	if hdr[0] != zapMagic[0] || hdr[1] != zapMagic[1] || hdr[2] != zapMagic[2] || hdr[3] != zapMagic[3] {
		return zapFrame{}, 0, errInvalidMagic
	}
	if hdr[4] != zapVersion {
		return zapFrame{}, 0, fmt.Errorf("%w: %d", errInvalidVersion, hdr[4])
	}
	plen := binary.LittleEndian.Uint32(hdr[8:12])
	if plen > maxFrameSize {
		return zapFrame{}, 0, fmt.Errorf("%w: %d", errFrameTooLarge, plen)
	}
	payload := make([]byte, plen)
	if plen > 0 {
		if _, err := io.ReadFull(r, payload); err != nil {
			if errors.Is(err, io.EOF) {
				return zapFrame{}, 0, io.ErrUnexpectedEOF
			}
			return zapFrame{}, 0, err
		}
	}
	wantCRC := binary.LittleEndian.Uint32(hdr[16:20])
	if gotCRC := computeFrameCRC(hdr[:], payload); gotCRC != wantCRC {
		return zapFrame{}, 0, fmt.Errorf("%w: want %08x got %08x", errCRCMismatch, wantCRC, gotCRC)
	}
	return zapFrame{
		Type:    hdr[5],
		Flags:   binary.LittleEndian.Uint16(hdr[6:8]),
		ReqID:   binary.LittleEndian.Uint32(hdr[12:16]),
		Payload: payload,
	}, zapHeaderSize + int(plen), nil
}

// ── Binary encoder / decoder helpers ─────────────────────────────────────────

type binWriter struct {
	buf []byte
}

func newBinWriter(capHint int) *binWriter {
	return &binWriter{buf: make([]byte, 0, capHint)}
}

func (w *binWriter) u8(v uint8) { w.buf = append(w.buf, v) }
func (w *binWriter) bool(v bool) {
	if v {
		w.u8(1)
	} else {
		w.u8(0)
	}
}
func (w *binWriter) u32(v uint32) { w.buf = binary.LittleEndian.AppendUint32(w.buf, v) }
func (w *binWriter) u64(v uint64) { w.buf = binary.LittleEndian.AppendUint64(w.buf, v) }
func (w *binWriter) i64(v int64)  { w.u64(uint64(v)) }

func (w *binWriter) str(s string) {
	w.u32(uint32(len(s)))
	w.buf = append(w.buf, s...)
}

func (w *binWriter) bytes(b []byte) {
	if b == nil {
		w.u32(0xffffffff) // distinguish nil from empty []byte{}
		return
	}
	w.u32(uint32(len(b)))
	w.buf = append(w.buf, b...)
}

type binReader struct {
	b   []byte
	off int
}

func newBinReader(b []byte) *binReader { return &binReader{b: b} }

func (r *binReader) u8() (uint8, error) {
	if r.off+1 > len(r.b) {
		return 0, errShortPayload
	}
	v := r.b[r.off]
	r.off++
	return v, nil
}

func (r *binReader) bool() (bool, error) {
	v, err := r.u8()
	return v != 0, err
}

func (r *binReader) u32() (uint32, error) {
	if r.off+4 > len(r.b) {
		return 0, errShortPayload
	}
	v := binary.LittleEndian.Uint32(r.b[r.off : r.off+4])
	r.off += 4
	return v, nil
}

func (r *binReader) u64() (uint64, error) {
	if r.off+8 > len(r.b) {
		return 0, errShortPayload
	}
	v := binary.LittleEndian.Uint64(r.b[r.off : r.off+8])
	r.off += 8
	return v, nil
}

func (r *binReader) i64() (int64, error) {
	v, err := r.u64()
	return int64(v), err
}

func (r *binReader) str() (string, error) {
	n, err := r.u32()
	if err != nil {
		return "", err
	}
	if uint64(r.off)+uint64(n) > uint64(len(r.b)) {
		return "", errShortPayload
	}
	s := string(r.b[r.off : r.off+int(n)])
	r.off += int(n)
	return s, nil
}

func (r *binReader) bytes() ([]byte, error) {
	n, err := r.u32()
	if err != nil {
		return nil, err
	}
	if n == 0xffffffff {
		return nil, nil
	}
	if uint64(r.off)+uint64(n) > uint64(len(r.b)) {
		return nil, errShortPayload
	}
	out := make([]byte, n)
	copy(out, r.b[r.off:r.off+int(n)])
	r.off += int(n)
	return out, nil
}

// ── WAL & Snapshot Record Payloads ───────────────────────────────────────────

type walRecord struct {
	Type            uint8 // msgLogEntry or msgCompact
	Term            uint64
	Revision        int64 // entry revision (for msgLogEntry) or currentRevision (for msgCompact)
	CreateRevision  int64
	Version         int64
	Lease           int64
	Created         bool
	Deleted         bool
	Key             string
	Value           []byte
	CompactRevision int64 // only for msgCompact
}

func writeEntryPayload(w *binWriter, rec *walRecord) {
	w.u64(rec.Term)
	w.i64(rec.Revision)
	w.i64(rec.CreateRevision)
	w.i64(rec.Version)
	w.i64(rec.Lease)
	var flags uint8
	if rec.Created {
		flags |= entryFlagCreated
	}
	if rec.Deleted {
		flags |= entryFlagDeleted
	}
	w.u8(flags)
	w.str(rec.Key)
	w.bytes(rec.Value)
}

func readEntryPayload(r *binReader) (walRecord, error) {
	var rec walRecord
	rec.Type = msgLogEntry
	var err error
	if rec.Term, err = r.u64(); err != nil {
		return rec, err
	}
	if rec.Revision, err = r.i64(); err != nil {
		return rec, err
	}
	if rec.CreateRevision, err = r.i64(); err != nil {
		return rec, err
	}
	if rec.Version, err = r.i64(); err != nil {
		return rec, err
	}
	if rec.Lease, err = r.i64(); err != nil {
		return rec, err
	}
	flags, err := r.u8()
	if err != nil {
		return rec, err
	}
	rec.Created = flags&entryFlagCreated != 0
	rec.Deleted = flags&entryFlagDeleted != 0
	if rec.Key, err = r.str(); err != nil {
		return rec, err
	}
	if rec.Value, err = r.bytes(); err != nil {
		return rec, err
	}
	return rec, nil
}

func encodeWALRecord(rec *walRecord) zapFrame {
	switch rec.Type {
	case msgCompact:
		w := newBinWriter(24)
		w.u64(rec.Term)
		w.i64(rec.CompactRevision)
		w.i64(rec.Revision)
		return zapFrame{Type: msgCompact, Payload: w.buf}
	case msgTerm:
		w := newBinWriter(8)
		w.u64(rec.Term)
		return zapFrame{Type: msgTerm, Payload: w.buf}
	default:
		w := newBinWriter(64 + len(rec.Key) + len(rec.Value))
		writeEntryPayload(w, rec)
		return zapFrame{Type: msgLogEntry, Payload: w.buf}
	}
}

func decodeWALRecord(f zapFrame) (walRecord, error) {
	r := newBinReader(f.Payload)
	switch f.Type {
	case msgLogEntry:
		return readEntryPayload(r)
	case msgCompact:
		var rec walRecord
		rec.Type = msgCompact
		var err error
		if rec.Term, err = r.u64(); err != nil {
			return rec, err
		}
		if rec.CompactRevision, err = r.i64(); err != nil {
			return rec, err
		}
		if rec.Revision, err = r.i64(); err != nil {
			return rec, err
		}
		return rec, nil
	case msgTerm:
		var rec walRecord
		rec.Type = msgTerm
		var err error
		if rec.Term, err = r.u64(); err != nil {
			return rec, err
		}
		return rec, nil
	default:
		return walRecord{}, fmt.Errorf("zap: unexpected WAL record type 0x%02x", f.Type)
	}
}

// snapshotData captures a complete compacted MVCC state for atomic WAL rewrites
// and lagging-peer catch-up sync.
type snapshotData struct {
	Term            uint64
	CompactRevision int64
	CurrentRevision int64
	LastEntryTerm   uint64
	FloorEntries    []walRecord // entries with revision < CompactRevision
	LogEntries      []walRecord // dense entries with revision >= max(1, CompactRevision)
}

func encodeSnapshotPayload(snap *snapshotData) []byte {
	w := newBinWriter(64 + (len(snap.FloorEntries)+len(snap.LogEntries))*64)
	w.u64(snap.Term)
	w.i64(snap.CompactRevision)
	w.i64(snap.CurrentRevision)
	w.u64(snap.LastEntryTerm)
	w.u32(uint32(len(snap.FloorEntries)))
	for i := range snap.FloorEntries {
		writeEntryPayload(w, &snap.FloorEntries[i])
	}
	w.u32(uint32(len(snap.LogEntries)))
	for i := range snap.LogEntries {
		writeEntryPayload(w, &snap.LogEntries[i])
	}
	return w.buf
}

func decodeSnapshotPayload(payload []byte) (*snapshotData, error) {
	r := newBinReader(payload)
	snap := &snapshotData{}
	var err error
	if snap.Term, err = r.u64(); err != nil {
		return nil, err
	}
	if snap.CompactRevision, err = r.i64(); err != nil {
		return nil, err
	}
	if snap.CurrentRevision, err = r.i64(); err != nil {
		return nil, err
	}
	if snap.LastEntryTerm, err = r.u64(); err != nil {
		return nil, err
	}
	floorCount, err := r.u32()
	if err != nil {
		return nil, err
	}
	snap.FloorEntries = make([]walRecord, floorCount)
	for i := uint32(0); i < floorCount; i++ {
		if snap.FloorEntries[i], err = readEntryPayload(r); err != nil {
			return nil, err
		}
	}
	logCount, err := r.u32()
	if err != nil {
		return nil, err
	}
	snap.LogEntries = make([]walRecord, logCount)
	for i := uint32(0); i < logCount; i++ {
		if snap.LogEntries[i], err = readEntryPayload(r); err != nil {
			return nil, err
		}
	}
	return snap, nil
}

var (
	zstdOnce sync.Once
	zstdEnc  *zstd.Encoder
	zstdDec  *zstd.Decoder
)

func initZstd() {
	zstdOnce.Do(func() {
		zstdEnc, _ = zstd.NewWriter(nil, zstd.WithEncoderLevel(zstd.SpeedDefault))
		zstdDec, _ = zstd.NewReader(nil, zstd.WithDecoderMaxMemory(maxFrameSize))
	})
}

func encodeSnapshotFrame(snap *snapshotData) zapFrame {
	raw := encodeSnapshotPayload(snap)
	if len(raw) >= zstdCompressMinSize {
		initZstd()
		if zstdEnc != nil {
			compressed := zstdEnc.EncodeAll(raw, make([]byte, 0, len(raw)/2))
			if len(compressed) < len(raw) {
				return zapFrame{
					Type:    msgSnapshot,
					Flags:   frameFlagZstd,
					Payload: compressed,
				}
			}
		}
	}
	return zapFrame{
		Type:    msgSnapshot,
		Payload: raw,
	}
}

func decodeSnapshotFrame(f zapFrame) (*snapshotData, error) {
	payload := f.Payload
	if f.Flags&frameFlagZstd != 0 {
		initZstd()
		if zstdDec == nil {
			return nil, errors.New("zap: zstd decoder unavailable")
		}
		var err error
		payload, err = zstdDec.DecodeAll(payload, nil)
		if err != nil {
			return nil, fmt.Errorf("zap: decompress snapshot: %w", err)
		}
	}
	return decodeSnapshotPayload(payload)
}

// ── Peer RPC Payloads ────────────────────────────────────────────────────────

type heartbeatMsg struct {
	NodeID          string
	Addr            string
	Term            uint64
	Revision        int64
	LastEntryTerm   uint64
	CompactRevision int64
	WriterID        string
	AliveCount      uint32
	Degraded        bool
}

func encodeHeartbeat(m *heartbeatMsg) []byte {
	w := newBinWriter(65 + len(m.NodeID) + len(m.Addr) + len(m.WriterID))
	w.str(m.NodeID)
	w.str(m.Addr)
	w.u64(m.Term)
	w.i64(m.Revision)
	w.u64(m.LastEntryTerm)
	w.i64(m.CompactRevision)
	w.str(m.WriterID)
	w.u32(m.AliveCount)
	w.bool(m.Degraded)
	return w.buf
}

func decodeHeartbeat(b []byte) (heartbeatMsg, error) {
	r := newBinReader(b)
	var m heartbeatMsg
	var err error
	if m.NodeID, err = r.str(); err != nil {
		return m, err
	}
	if m.Addr, err = r.str(); err != nil {
		return m, err
	}
	if m.Term, err = r.u64(); err != nil {
		return m, err
	}
	if m.Revision, err = r.i64(); err != nil {
		return m, err
	}
	if m.LastEntryTerm, err = r.u64(); err != nil {
		return m, err
	}
	if m.CompactRevision, err = r.i64(); err != nil {
		return m, err
	}
	if m.WriterID, err = r.str(); err != nil {
		return m, err
	}
	if m.AliveCount, err = r.u32(); err != nil {
		return m, err
	}
	if r.off < len(r.b) {
		if m.Degraded, err = r.bool(); err != nil {
			return m, err
		}
	}
	return m, nil
}

type appendReq struct {
	WriterID string
	Term     uint64
	PrevRev  int64
	PrevTerm uint64
	Records  []walRecord
}

func encodeAppendReq(req *appendReq) []byte {
	w := newBinWriter(64 + len(req.WriterID) + len(req.Records)*64)
	w.str(req.WriterID)
	w.u64(req.Term)
	w.i64(req.PrevRev)
	w.u64(req.PrevTerm)
	w.u32(uint32(len(req.Records)))
	for i := range req.Records {
		w.u8(req.Records[i].Type)
		if req.Records[i].Type == msgCompact {
			w.u64(req.Records[i].Term)
			w.i64(req.Records[i].CompactRevision)
			w.i64(req.Records[i].Revision)
		} else {
			writeEntryPayload(w, &req.Records[i])
		}
	}
	return w.buf
}

func decodeAppendReq(b []byte) (appendReq, error) {
	r := newBinReader(b)
	var req appendReq
	var err error
	if req.WriterID, err = r.str(); err != nil {
		return req, err
	}
	if req.Term, err = r.u64(); err != nil {
		return req, err
	}
	if req.PrevRev, err = r.i64(); err != nil {
		return req, err
	}
	if req.PrevTerm, err = r.u64(); err != nil {
		return req, err
	}
	cnt, err := r.u32()
	if err != nil {
		return req, err
	}
	req.Records = make([]walRecord, cnt)
	for i := uint32(0); i < cnt; i++ {
		typ, err := r.u8()
		if err != nil {
			return req, err
		}
		if typ == msgCompact {
			var rec walRecord
			rec.Type = msgCompact
			if rec.Term, err = r.u64(); err != nil {
				return req, err
			}
			if rec.CompactRevision, err = r.i64(); err != nil {
				return req, err
			}
			if rec.Revision, err = r.i64(); err != nil {
				return req, err
			}
			req.Records[i] = rec
		} else {
			rec, err := readEntryPayload(r)
			if err != nil {
				return req, err
			}
			req.Records[i] = rec
		}
	}
	return req, nil
}

type appendResp struct {
	OK        bool
	NeedSync  bool
	StaleTerm bool
	Term      uint64
	Revision  int64
	ErrMsg    string
}

func encodeAppendResp(resp *appendResp) []byte {
	w := newBinWriter(32 + len(resp.ErrMsg))
	w.bool(resp.OK)
	w.bool(resp.NeedSync)
	w.bool(resp.StaleTerm)
	w.u64(resp.Term)
	w.i64(resp.Revision)
	w.str(resp.ErrMsg)
	return w.buf
}

func decodeAppendResp(b []byte) (appendResp, error) {
	r := newBinReader(b)
	var resp appendResp
	var err error
	if resp.OK, err = r.bool(); err != nil {
		return resp, err
	}
	if resp.NeedSync, err = r.bool(); err != nil {
		return resp, err
	}
	if resp.StaleTerm, err = r.bool(); err != nil {
		return resp, err
	}
	if resp.Term, err = r.u64(); err != nil {
		return resp, err
	}
	if resp.Revision, err = r.i64(); err != nil {
		return resp, err
	}
	if resp.ErrMsg, err = r.str(); err != nil {
		return resp, err
	}
	return resp, nil
}

type syncReq struct {
	FromRev       int64
	ForceSnapshot bool
}

func encodeSyncReq(req *syncReq) []byte {
	w := newBinWriter(16)
	w.i64(req.FromRev)
	w.bool(req.ForceSnapshot)
	return w.buf
}

func decodeSyncReq(b []byte) (syncReq, error) {
	r := newBinReader(b)
	var req syncReq
	var err error
	if req.FromRev, err = r.i64(); err != nil {
		return req, err
	}
	if req.ForceSnapshot, err = r.bool(); err != nil {
		return req, err
	}
	return req, nil
}

type syncResp struct {
	Term            uint64
	CompactRevision int64
	CurrentRevision int64
	IsSnapshot      bool
	Snapshot        *snapshotData
	Entries         []walRecord
}

func encodeSyncResp(resp *syncResp) []byte {
	if resp.IsSnapshot && resp.Snapshot != nil {
		snapBytes := encodeSnapshotPayload(resp.Snapshot)
		w := newBinWriter(32 + len(snapBytes))
		w.u64(resp.Term)
		w.i64(resp.CompactRevision)
		w.i64(resp.CurrentRevision)
		w.bool(true)
		w.bytes(snapBytes)
		return w.buf
	}
	w := newBinWriter(32 + len(resp.Entries)*64)
	w.u64(resp.Term)
	w.i64(resp.CompactRevision)
	w.i64(resp.CurrentRevision)
	w.bool(false)
	w.u32(uint32(len(resp.Entries)))
	for i := range resp.Entries {
		writeEntryPayload(w, &resp.Entries[i])
	}
	return w.buf
}

func decodeSyncResp(b []byte) (syncResp, error) {
	r := newBinReader(b)
	var resp syncResp
	var err error
	if resp.Term, err = r.u64(); err != nil {
		return resp, err
	}
	if resp.CompactRevision, err = r.i64(); err != nil {
		return resp, err
	}
	if resp.CurrentRevision, err = r.i64(); err != nil {
		return resp, err
	}
	if resp.IsSnapshot, err = r.bool(); err != nil {
		return resp, err
	}
	if resp.IsSnapshot {
		snapBytes, err := r.bytes()
		if err != nil {
			return resp, err
		}
		if resp.Snapshot, err = decodeSnapshotPayload(snapBytes); err != nil {
			return resp, err
		}
		return resp, nil
	}
	cnt, err := r.u32()
	if err != nil {
		return resp, err
	}
	resp.Entries = make([]walRecord, cnt)
	for i := uint32(0); i < cnt; i++ {
		if resp.Entries[i], err = readEntryPayload(r); err != nil {
			return resp, err
		}
	}
	return resp, nil
}

type forwardWriteReq struct {
	Op       uint8
	Key      string
	Value    []byte
	Revision int64
	Lease    int64
}

func encodeForwardWriteReq(req *forwardWriteReq) []byte {
	w := newBinWriter(32 + len(req.Key) + len(req.Value))
	w.u8(req.Op)
	w.str(req.Key)
	w.bytes(req.Value)
	w.i64(req.Revision)
	w.i64(req.Lease)
	return w.buf
}

func decodeForwardWriteReq(b []byte) (forwardWriteReq, error) {
	r := newBinReader(b)
	var req forwardWriteReq
	var err error
	if req.Op, err = r.u8(); err != nil {
		return req, err
	}
	if req.Key, err = r.str(); err != nil {
		return req, err
	}
	if req.Value, err = r.bytes(); err != nil {
		return req, err
	}
	if req.Revision, err = r.i64(); err != nil {
		return req, err
	}
	if req.Lease, err = r.i64(); err != nil {
		return req, err
	}
	return req, nil
}

type forwardWriteResp struct {
	Rev     int64
	OK      bool
	HasKV   bool
	KV      *server.KeyValue
	ErrCode uint8
	ErrMsg  string
}

func encodeForwardWriteResp(resp *forwardWriteResp) []byte {
	capHint := 32 + len(resp.ErrMsg)
	if resp.KV != nil {
		capHint += 48 + len(resp.KV.Key) + len(resp.KV.Value)
	}
	w := newBinWriter(capHint)
	w.i64(resp.Rev)
	w.bool(resp.OK)
	w.bool(resp.KV != nil)
	if resp.KV != nil {
		w.str(resp.KV.Key)
		w.bytes(resp.KV.Value)
		w.i64(resp.KV.Version)
		w.i64(resp.KV.CreateRevision)
		w.i64(resp.KV.ModRevision)
		w.i64(resp.KV.Lease)
	}
	w.u8(resp.ErrCode)
	w.str(resp.ErrMsg)
	return w.buf
}

func decodeForwardWriteResp(b []byte) (forwardWriteResp, error) {
	r := newBinReader(b)
	var resp forwardWriteResp
	var err error
	if resp.Rev, err = r.i64(); err != nil {
		return resp, err
	}
	if resp.OK, err = r.bool(); err != nil {
		return resp, err
	}
	if resp.HasKV, err = r.bool(); err != nil {
		return resp, err
	}
	if resp.HasKV {
		kv := &server.KeyValue{}
		if kv.Key, err = r.str(); err != nil {
			return resp, err
		}
		if kv.Value, err = r.bytes(); err != nil {
			return resp, err
		}
		if kv.Version, err = r.i64(); err != nil {
			return resp, err
		}
		if kv.CreateRevision, err = r.i64(); err != nil {
			return resp, err
		}
		if kv.ModRevision, err = r.i64(); err != nil {
			return resp, err
		}
		if kv.Lease, err = r.i64(); err != nil {
			return resp, err
		}
		resp.KV = kv
	}
	if resp.ErrCode, err = r.u8(); err != nil {
		return resp, err
	}
	if resp.ErrMsg, err = r.str(); err != nil {
		return resp, err
	}
	return resp, nil
}

type readIndexResp struct {
	OK       bool
	Term     uint64
	Revision int64
	WriterID string
}

func encodeReadIndexResp(resp *readIndexResp) []byte {
	w := newBinWriter(32 + len(resp.WriterID))
	w.bool(resp.OK)
	w.u64(resp.Term)
	w.i64(resp.Revision)
	w.str(resp.WriterID)
	return w.buf
}

func decodeReadIndexResp(b []byte) (readIndexResp, error) {
	r := newBinReader(b)
	var resp readIndexResp
	var err error
	if resp.OK, err = r.bool(); err != nil {
		return resp, err
	}
	if resp.Term, err = r.u64(); err != nil {
		return resp, err
	}
	if resp.Revision, err = r.i64(); err != nil {
		return resp, err
	}
	if resp.WriterID, err = r.str(); err != nil {
		return resp, err
	}
	return resp, nil
}

func errorToCode(err error) (uint8, string) {
	if err == nil {
		return errCodeNone, ""
	}
	switch {
	case errors.Is(err, server.ErrKeyExists):
		return errCodeKeyExists, ""
	case errors.Is(err, server.ErrCompacted):
		return errCodeCompacted, ""
	case errors.Is(err, server.ErrFutureRev):
		return errCodeFutureRev, ""
	case errors.Is(err, server.ErrNoLeader):
		return errCodeNoLeader, ""
	default:
		return errCodeInternal, err.Error()
	}
}

func codeToError(code uint8, msg string) error {
	switch code {
	case errCodeNone:
		return nil
	case errCodeKeyExists:
		return server.ErrKeyExists
	case errCodeCompacted:
		return server.ErrCompacted
	case errCodeFutureRev:
		return server.ErrFutureRev
	case errCodeNoLeader:
		return server.ErrNoLeader
	default:
		if msg == "" {
			msg = "quasar: remote internal error"
		}
		return errors.New(msg)
	}
}

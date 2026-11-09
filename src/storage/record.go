// Package storage implements the append-only, crash-safe partition log that
// every broker keeps on disk for each partition replica it hosts.
package storage

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
)

// Record is one message in a partition log.
//
// Offset and LeaderEpoch are assigned by the partition leader. ProducerID and
// Sequence are stored so a new leader can rebuild the idempotent-producer
// duplicate table from the log after a failover (Sprint 2). A ProducerID of
// NoProducerID means the record was not sent by an idempotent producer.
type Record struct {
	Offset      int64
	LeaderEpoch int32
	ProducerID  int64
	Sequence    int32
	Key         []byte
	Value       []byte
}

// NoProducerID marks records written by non-idempotent producers.
const NoProducerID int64 = -1

// On-disk frame layout (all integers big-endian):
//
//	length   uint32  number of bytes after this field (crc + body)
//	crc      uint32  CRC-32C of body
//	body:
//	  offset      int64
//	  epoch       int32
//	  producerID  int64
//	  sequence    int32
//	  keyLen      int32  (-1 means nil key)
//	  key         [keyLen]byte
//	  valueLen    int32  (-1 means nil value)
//	  value       [valueLen]byte
const (
	lenFieldSize  = 4
	crcFieldSize  = 4
	fixedBodySize = 8 + 4 + 8 + 4 + 4 + 4
	frameOverhead = lenFieldSize + crcFieldSize

	// MaxRecordSize bounds a single encoded body. It lets recovery reject a
	// garbage length field instead of trying to allocate gigabytes.
	MaxRecordSize = 16 << 20
)

var crcTable = crc32.MakeTable(crc32.Castagnoli)

var (
	errShortFrame  = errors.New("storage: incomplete record frame")
	errBadLength   = errors.New("storage: invalid record length")
	errBadChecksum = errors.New("storage: record checksum mismatch")
)

// encodedSize returns the full frame size of r on disk.
func encodedSize(r *Record) int {
	return frameOverhead + fixedBodySize + len(r.Key) + len(r.Value)
}

// appendFrame encodes r and appends the frame to buf.
func appendFrame(buf []byte, r *Record) []byte {
	bodyLen := fixedBodySize + len(r.Key) + len(r.Value)
	start := len(buf)
	buf = binary.BigEndian.AppendUint32(buf, uint32(crcFieldSize+bodyLen))
	buf = binary.BigEndian.AppendUint32(buf, 0) // crc placeholder
	bodyStart := len(buf)
	buf = binary.BigEndian.AppendUint64(buf, uint64(r.Offset))
	buf = binary.BigEndian.AppendUint32(buf, uint32(r.LeaderEpoch))
	buf = binary.BigEndian.AppendUint64(buf, uint64(r.ProducerID))
	buf = binary.BigEndian.AppendUint32(buf, uint32(r.Sequence))
	buf = appendBytes(buf, r.Key)
	buf = appendBytes(buf, r.Value)
	crc := crc32.Checksum(buf[bodyStart:], crcTable)
	binary.BigEndian.PutUint32(buf[start+lenFieldSize:], crc)
	return buf
}

func appendBytes(buf, b []byte) []byte {
	if b == nil {
		return binary.BigEndian.AppendUint32(buf, uint32(0xFFFFFFFF)) // -1
	}
	buf = binary.BigEndian.AppendUint32(buf, uint32(len(b)))
	return append(buf, b...)
}

// decodeFrame parses one frame from the front of data. It returns the record
// and the number of bytes consumed. Any truncation or corruption is reported
// as an error so recovery can cut the log at that point.
func decodeFrame(data []byte) (Record, int, error) {
	if len(data) < lenFieldSize {
		return Record{}, 0, errShortFrame
	}
	n := int(binary.BigEndian.Uint32(data))
	if n < crcFieldSize+fixedBodySize || n > crcFieldSize+MaxRecordSize {
		return Record{}, 0, errBadLength
	}
	total := lenFieldSize + n
	if len(data) < total {
		return Record{}, 0, errShortFrame
	}
	wantCRC := binary.BigEndian.Uint32(data[lenFieldSize:])
	body := data[frameOverhead:total]
	if crc32.Checksum(body, crcTable) != wantCRC {
		return Record{}, 0, errBadChecksum
	}

	var r Record
	r.Offset = int64(binary.BigEndian.Uint64(body[0:]))
	r.LeaderEpoch = int32(binary.BigEndian.Uint32(body[8:]))
	r.ProducerID = int64(binary.BigEndian.Uint64(body[12:]))
	r.Sequence = int32(binary.BigEndian.Uint32(body[20:]))
	rest := body[24:]
	var err error
	if r.Key, rest, err = readBytes(rest); err != nil {
		return Record{}, 0, err
	}
	if r.Value, rest, err = readBytes(rest); err != nil {
		return Record{}, 0, err
	}
	if len(rest) != 0 {
		return Record{}, 0, errBadLength
	}
	return r, total, nil
}

func readBytes(b []byte) ([]byte, []byte, error) {
	if len(b) < 4 {
		return nil, nil, errBadLength
	}
	n := int32(binary.BigEndian.Uint32(b))
	b = b[4:]
	if n == -1 {
		return nil, b, nil
	}
	if n < 0 || int(n) > len(b) {
		return nil, nil, errBadLength
	}
	out := make([]byte, n)
	copy(out, b[:n])
	return out, b[n:], nil
}

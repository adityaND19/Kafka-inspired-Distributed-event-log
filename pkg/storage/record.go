package storage

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
	"io"
	"time"

	pb "github.com/vipin-yadav/kafka-lite/pkg/proto/eventlog"
)

var (
	ErrCorruptRecord = errors.New("record corrupted: checksum mismatch")
	ErrShortBuffer   = errors.New("short read: unexpected EOF")
)

var crcTable = crc32.MakeTable(crc32.Castagnoli)

// DiskRecord represents the on-disk serialization of a log entry.
// Layout:
// [CRC32: 4 bytes]
// [Length: 4 bytes] (length of subsequent payload)
// Payload:
//   [Offset: 8 bytes]
//   [Timestamp: 8 bytes]
//   [KeyLength: 4 bytes]
//   [KeyBytes: variable]
//   [ValLength: 4 bytes]
//   [ValBytes: variable]
type DiskRecord struct {
	Offset    int64
	Timestamp int64
	Key       []byte
	Value     []byte
}

func EncodeRecord(offset int64, rec *pb.Record) []byte {
	ts := rec.Timestamp
	if ts <= 0 {
		ts = time.Now().UnixNano()
	}

	keyLen := len(rec.Key)
	valLen := len(rec.Value)
	// payload size = 8 (offset) + 8 (ts) + 4 (keyLen) + keyLen + 4 (valLen) + valLen
	payloadSize := 8 + 8 + 4 + keyLen + 4 + valLen
	totalSize := 4 + 4 + payloadSize

	buf := make([]byte, totalSize)

	// write length at byte 4..8
	binary.BigEndian.PutUint32(buf[4:8], uint32(payloadSize))

	payload := buf[8:]
	binary.BigEndian.PutUint64(payload[0:8], uint64(offset))
	binary.BigEndian.PutUint64(payload[8:16], uint64(ts))
	binary.BigEndian.PutUint32(payload[16:20], uint32(keyLen))
	copy(payload[20:20+keyLen], rec.Key)

	valPos := 20 + keyLen
	binary.BigEndian.PutUint32(payload[valPos:valPos+4], uint32(valLen))
	copy(payload[valPos+4:], rec.Value)

	// compute checksum over length + payload
	checksum := crc32.Checksum(buf[4:], crcTable)
	binary.BigEndian.PutUint32(buf[0:4], checksum)

	return buf
}

func DecodeRecord(r io.Reader) (*pb.RecordWithOffset, int, error) {
	header := make([]byte, 8)
	if _, err := io.ReadFull(r, header); err != nil {
		return nil, 0, err
	}

	checksum := binary.BigEndian.Uint32(header[0:4])
	payloadSize := binary.BigEndian.Uint32(header[4:8])

	payload := make([]byte, payloadSize)
	if _, err := io.ReadFull(r, payload); err != nil {
		return nil, 8, err
	}

	// Verify CRC
	computedCrc := crc32.Checksum(header[4:8], crcTable)
	computedCrc = crc32.Update(computedCrc, crcTable, payload)
	if checksum != computedCrc {
		return nil, 8 + int(payloadSize), ErrCorruptRecord
	}

	offset := int64(binary.BigEndian.Uint64(payload[0:8]))
	ts := int64(binary.BigEndian.Uint64(payload[8:16]))
	keyLen := int(binary.BigEndian.Uint32(payload[16:20]))

	key := make([]byte, keyLen)
	copy(key, payload[20:20+keyLen])

	valPos := 20 + keyLen
	valLen := int(binary.BigEndian.Uint32(payload[valPos : valPos+4]))
	value := make([]byte, valLen)
	copy(value, payload[valPos+4:valPos+4+valLen])

	rec := &pb.RecordWithOffset{
		Offset:    offset,
		Key:       key,
		Value:     value,
		Timestamp: ts,
	}

	return rec, 8 + int(payloadSize), nil
}

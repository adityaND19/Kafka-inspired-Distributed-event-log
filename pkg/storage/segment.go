package storage

import (
	"bytes"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"

	pb "github.com/vipin-yadav/kafka-lite/pkg/proto/eventlog"
)

type Segment struct {
	mu                   sync.RWMutex
	baseOffset           int64
	nextOffset           int64
	logFile              *os.File
	index                *SparseIndex
	logPath              string
	indexPath            string
	logSize              int64
	bytesSinceLastIndex  int64
	indexIntervalBytes   int64
}

func SegmentFileName(baseOffset int64) string {
	return fmt.Sprintf("%020d", baseOffset)
}

func OpenSegment(dir string, baseOffset int64, indexIntervalBytes int64) (*Segment, error) {
	if indexIntervalBytes <= 0 {
		indexIntervalBytes = 4096 // default 4KB sparse index interval
	}

	name := SegmentFileName(baseOffset)
	logPath := filepath.Join(dir, name+".log")
	indexPath := filepath.Join(dir, name+".index")

	logFile, err := os.OpenFile(logPath, os.O_RDWR|os.O_CREATE, 0644)
	if err != nil {
		return nil, err
	}

	logInfo, err := logFile.Stat()
	if err != nil {
		logFile.Close()
		return nil, err
	}

	idx, err := OpenSparseIndex(indexPath)
	if err != nil {
		logFile.Close()
		return nil, err
	}

	seg := &Segment{
		baseOffset:         baseOffset,
		nextOffset:         baseOffset,
		logFile:            logFile,
		index:              idx,
		logPath:            logPath,
		indexPath:          indexPath,
		logSize:            logInfo.Size(),
		indexIntervalBytes: indexIntervalBytes,
	}

	// Scan log to recover nextOffset if recovering an existing segment
	if seg.logSize > 0 {
		if err := seg.recover(); err != nil {
			seg.Close()
			return nil, fmt.Errorf("failed to recover segment %s: %w", name, err)
		}
	}

	return seg, nil
}

func (s *Segment) recover() error {
	var currentPos int64 = 0
	if _, err := s.logFile.Seek(0, io.SeekStart); err != nil {
		return err
	}

	for currentPos < s.logSize {
		rec, bytesRead, err := DecodeRecord(s.logFile)
		if err != nil {
			if err == io.EOF || err == ErrShortBuffer {
				// Truncate incomplete write
				if truncErr := s.logFile.Truncate(currentPos); truncErr != nil {
					return truncErr
				}
				s.logSize = currentPos
				break
			}
			return err
		}
		currentPos += int64(bytesRead)
		s.nextOffset = rec.Offset + 1
	}

	return nil
}

func (s *Segment) BaseOffset() int64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.baseOffset
}

func (s *Segment) NextOffset() int64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.nextOffset
}

func (s *Segment) Size() int64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.logSize
}

func (s *Segment) Append(records []*pb.Record) ([]int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	offsets := make([]int64, 0, len(records))

	for _, rec := range records {
		assignedOffset := s.nextOffset

		// Index entry check
		if s.bytesSinceLastIndex >= s.indexIntervalBytes || s.logSize == 0 {
			if err := s.index.Append(assignedOffset, s.logSize); err != nil {
				return offsets, err
			}
			s.bytesSinceLastIndex = 0
		}

		encoded := EncodeRecord(assignedOffset, rec)
		n, err := s.logFile.WriteAt(encoded, s.logSize)
		if err != nil {
			return offsets, err
		}

		s.logSize += int64(n)
		s.bytesSinceLastIndex += int64(n)
		s.nextOffset++
		offsets = append(offsets, assignedOffset)
	}

	return offsets, nil
}

func (s *Segment) ReadAt(startOffset int64, maxBytes int32) ([]*pb.RecordWithOffset, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	if startOffset >= s.nextOffset {
		return nil, nil
	}

	// 1. Locate starting position via Sparse Index
	_, startPos, err := s.index.Lookup(startOffset)
	if err != nil {
		startPos = 0
	}

	if startPos > s.logSize {
		startPos = 0
	}

	// Read block from file
	readLen := int64(maxBytes)
	if readLen <= 0 || readLen > 4*1024*1024 {
		readLen = 1024 * 1024 // 1MB buffer default
	}
	if startPos+readLen > s.logSize {
		readLen = s.logSize - startPos
	}
	if readLen <= 0 {
		return nil, nil
	}

	buf := make([]byte, readLen)
	n, err := s.logFile.ReadAt(buf, startPos)
	if err != nil && err != io.EOF {
		return nil, err
	}

	r := bytes.NewReader(buf[:n])
	var results []*pb.RecordWithOffset
	var accumulatedBytes int32 = 0

	for {
		rec, recBytes, decodeErr := DecodeRecord(r)
		if decodeErr != nil {
			break
		}

		if rec.Offset >= startOffset {
			results = append(results, rec)
			accumulatedBytes += int32(recBytes)
			if maxBytes > 0 && accumulatedBytes >= maxBytes {
				break
			}
		}
	}

	return results, nil
}

func (s *Segment) Sync() error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if err := s.logFile.Sync(); err != nil {
		return err
	}
	return s.index.Sync()
}

func (s *Segment) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()

	var err1, err2 error
	if s.logFile != nil {
		err1 = s.logFile.Close()
	}
	if s.index != nil {
		err2 = s.index.Close()
	}
	if err1 != nil {
		return err1
	}
	return err2
}

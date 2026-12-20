package storage

import (
	"encoding/binary"
	"errors"
	"io"
	"os"
	"sync"
)

const (
	IndexEntrySize = 16 // 8 bytes offset + 8 bytes position
)

var (
	ErrIndexCorrupted = errors.New("index file size is not a multiple of entry size")
)

type IndexEntry struct {
	Offset   int64
	Position int64
}

// SparseIndex maintains an on-disk index file mapping message offsets to byte offsets in .log
type SparseIndex struct {
	mu       sync.RWMutex
	file     *os.File
	path     string
	size     int64
	numItems int64
}

func OpenSparseIndex(path string) (*SparseIndex, error) {
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0644)
	if err != nil {
		return nil, err
	}

	info, err := f.Stat()
	if err != nil {
		f.Close()
		return nil, err
	}

	if info.Size()%IndexEntrySize != 0 {
		f.Close()
		return nil, ErrIndexCorrupted
	}

	return &SparseIndex{
		file:     f,
		path:     path,
		size:     info.Size(),
		numItems: info.Size() / IndexEntrySize,
	}, nil
}

func (idx *SparseIndex) Append(offset int64, position int64) error {
	idx.mu.Lock()
	defer idx.mu.Unlock()

	buf := make([]byte, IndexEntrySize)
	binary.BigEndian.PutUint64(buf[0:8], uint64(offset))
	binary.BigEndian.PutUint64(buf[8:16], uint64(position))

	if _, err := idx.file.WriteAt(buf, idx.size); err != nil {
		return err
	}

	idx.size += IndexEntrySize
	idx.numItems++
	return nil
}

// Lookup finds the nearest indexed entry with offset <= targetOffset using binary search.
// If targetOffset is smaller than the first indexed entry, it returns (0, 0, nil).
func (idx *SparseIndex) Lookup(targetOffset int64) (int64, int64, error) {
	idx.mu.RLock()
	defer idx.mu.RUnlock()

	if idx.numItems == 0 {
		return 0, 0, nil
	}

	buf := make([]byte, IndexEntrySize)

	// Binary search over index entries
	var low int64 = 0
	var high int64 = idx.numItems - 1
	var bestOffset int64 = 0
	var bestPos int64 = 0

	for low <= high {
		mid := low + (high-low)/2
		offsetPos := mid * IndexEntrySize

		if _, err := idx.file.ReadAt(buf, offsetPos); err != nil {
			if err == io.EOF {
				break
			}
			return 0, 0, err
		}

		off := int64(binary.BigEndian.Uint64(buf[0:8]))
		pos := int64(binary.BigEndian.Uint64(buf[8:16]))

		if off == targetOffset {
			return off, pos, nil
		} else if off < targetOffset {
			bestOffset = off
			bestPos = pos
			low = mid + 1
		} else {
			high = mid - 1
		}
	}

	return bestOffset, bestPos, nil
}

func (idx *SparseIndex) Truncate(targetOffset int64) error {
	idx.mu.Lock()
	defer idx.mu.Unlock()

	if idx.numItems == 0 {
		return nil
	}

	buf := make([]byte, IndexEntrySize)
	var newItems int64 = 0
	for i := int64(0); i < idx.numItems; i++ {
		if _, err := idx.file.ReadAt(buf, i*IndexEntrySize); err != nil {
			break
		}
		off := int64(binary.BigEndian.Uint64(buf[0:8]))
		if off >= targetOffset {
			break
		}
		newItems++
	}

	newSize := newItems * IndexEntrySize
	if err := idx.file.Truncate(newSize); err != nil {
		return err
	}
	idx.size = newSize
	idx.numItems = newItems
	return nil
}

func (idx *SparseIndex) Sync() error {
	idx.mu.Lock()
	defer idx.mu.Unlock()
	return idx.file.Sync()
}

func (idx *SparseIndex) Close() error {
	idx.mu.Lock()
	defer idx.mu.Unlock()
	return idx.file.Close()
}

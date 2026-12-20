package storage

import (
	"fmt"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"

	pb "github.com/vipin-yadav/kafka-lite/pkg/proto/eventlog"
)

type PartitionConfig struct {
	MaxSegmentBytes    int64
	IndexIntervalBytes int64
	FsyncOnCommit      bool
}

func DefaultPartitionConfig() PartitionConfig {
	return PartitionConfig{
		MaxSegmentBytes:    10 * 1024 * 1024, // 10 MB per segment
		IndexIntervalBytes: 4096,             // 4 KB sparse index interval
		FsyncOnCommit:      true,             // fsync on commit for durability
	}
}

type PartitionLog struct {
	mu             sync.RWMutex
	dir            string
	config         PartitionConfig
	segments       []*Segment
	activeSegment  *Segment
	highWatermark  int64 // atomic
	logEndOffset   int64 // atomic
}

func OpenPartitionLog(dir string, config PartitionConfig) (*PartitionLog, error) {
	if err := os.MkdirAll(dir, 0755); err != nil {
		return nil, err
	}

	pl := &PartitionLog{
		dir:           dir,
		config:        config,
		highWatermark: -1,
		logEndOffset:  0,
	}

	if err := pl.loadSegments(); err != nil {
		return nil, err
	}

	return pl, nil
}

func (pl *PartitionLog) loadSegments() error {
	entries, err := os.ReadDir(pl.dir)
	if err != nil {
		return err
	}

	var baseOffsets []int64
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		name := entry.Name()
		if strings.HasSuffix(name, ".log") {
			baseStr := strings.TrimSuffix(name, ".log")
			baseOffset, parseErr := strconv.ParseInt(baseStr, 10, 64)
			if parseErr == nil {
				baseOffsets = append(baseOffsets, baseOffset)
			}
		}
	}

	sort.Slice(baseOffsets, func(i, j int) bool {
		return baseOffsets[i] < baseOffsets[j]
	})

	for _, baseOffset := range baseOffsets {
		seg, err := OpenSegment(pl.dir, baseOffset, pl.config.IndexIntervalBytes)
		if err != nil {
			return fmt.Errorf("failed opening segment %d: %w", baseOffset, err)
		}
		pl.segments = append(pl.segments, seg)
	}

	if len(pl.segments) == 0 {
		seg, err := OpenSegment(pl.dir, 0, pl.config.IndexIntervalBytes)
		if err != nil {
			return fmt.Errorf("failed creating initial segment: %w", err)
		}
		pl.segments = append(pl.segments, seg)
	}

	pl.activeSegment = pl.segments[len(pl.segments)-1]
	leo := pl.activeSegment.NextOffset()
	atomic.StoreInt64(&pl.logEndOffset, leo)
	atomic.StoreInt64(&pl.highWatermark, leo-1)

	return nil
}

func (pl *PartitionLog) rollSegment() error {
	if pl.activeSegment != nil {
		if err := pl.activeSegment.Sync(); err != nil {
			return err
		}
	}

	nextBase := pl.activeSegment.NextOffset()
	newSeg, err := OpenSegment(pl.dir, nextBase, pl.config.IndexIntervalBytes)
	if err != nil {
		return err
	}

	pl.segments = append(pl.segments, newSeg)
	pl.activeSegment = newSeg
	return nil
}

func (pl *PartitionLog) Append(records []*pb.Record) (int64, int32, error) {
	if len(records) == 0 {
		return atomic.LoadInt64(&pl.logEndOffset), 0, nil
	}

	pl.mu.Lock()
	defer pl.mu.Unlock()

	if pl.activeSegment.Size() >= pl.config.MaxSegmentBytes {
		if err := pl.rollSegment(); err != nil {
			return 0, 0, fmt.Errorf("failed rolling segment: %w", err)
		}
	}

	baseOffset := pl.activeSegment.NextOffset()
	offsets, err := pl.activeSegment.Append(records)
	if err != nil {
		return 0, 0, err
	}

	if pl.config.FsyncOnCommit {
		if err := pl.activeSegment.Sync(); err != nil {
			return 0, 0, fmt.Errorf("fsync failed: %w", err)
		}
	}

	newLEO := baseOffset + int64(len(offsets))
	atomic.StoreInt64(&pl.logEndOffset, newLEO)

	return baseOffset, int32(len(offsets)), nil
}

func (pl *PartitionLog) Read(startOffset int64, maxBytes int32, allowUncommitted bool) ([]*pb.RecordWithOffset, int64, error) {
	pl.mu.RLock()
	defer pl.mu.RUnlock()

	hw := atomic.LoadInt64(&pl.highWatermark)
	leo := atomic.LoadInt64(&pl.logEndOffset)

	if startOffset < 0 {
		startOffset = 0
	}

	// Consumers cannot read beyond high watermark
	if !allowUncommitted && startOffset > hw {
		return nil, hw, nil
	}

	if allowUncommitted && startOffset >= leo {
		return nil, hw, nil
	}

	// Locate starting segment
	segIdx := pl.findSegmentIndex(startOffset)
	if segIdx < 0 {
		return nil, hw, nil
	}

	var results []*pb.RecordWithOffset
	var accumulatedBytes int32 = 0

	for i := segIdx; i < len(pl.segments); i++ {
		seg := pl.segments[i]
		batch, err := seg.ReadAt(startOffset, maxBytes-accumulatedBytes)
		if err != nil {
			return nil, hw, err
		}

		for _, rec := range batch {
			if !allowUncommitted && rec.Offset > hw {
				return results, hw, nil
			}
			results = append(results, rec)
			accumulatedBytes += int32(len(rec.Key) + len(rec.Value) + 24)
			if maxBytes > 0 && accumulatedBytes >= maxBytes {
				return results, hw, nil
			}
		}

		if len(results) > 0 {
			// Update startOffset for next segment if needed
			startOffset = results[len(results)-1].Offset + 1
		}
	}

	return results, hw, nil
}

func (pl *PartitionLog) findSegmentIndex(offset int64) int {
	if len(pl.segments) == 0 {
		return -1
	}

	// Binary search segments
	low := 0
	high := len(pl.segments) - 1
	bestIdx := -1

	for low <= high {
		mid := low + (high-low)/2
		seg := pl.segments[mid]
		if seg.BaseOffset() <= offset {
			bestIdx = mid
			low = mid + 1
		} else {
			high = mid - 1
		}
	}

	return bestIdx
}

func (pl *PartitionLog) SetHighWatermark(hw int64) {
	leo := atomic.LoadInt64(&pl.logEndOffset)
	if hw > leo-1 {
		hw = leo - 1
	}
	atomic.StoreInt64(&pl.highWatermark, hw)
}

func (pl *PartitionLog) HighWatermark() int64 {
	return atomic.LoadInt64(&pl.highWatermark)
}

func (pl *PartitionLog) LogEndOffset() int64 {
	return atomic.LoadInt64(&pl.logEndOffset)
}

func (pl *PartitionLog) Sync() error {
	pl.mu.Lock()
	defer pl.mu.Unlock()
	if pl.activeSegment != nil {
		return pl.activeSegment.Sync()
	}
	return nil
}

func (pl *PartitionLog) Close() error {
	pl.mu.Lock()
	defer pl.mu.Unlock()

	for _, seg := range pl.segments {
		if err := seg.Close(); err != nil {
			return err
		}
	}
	return nil
}

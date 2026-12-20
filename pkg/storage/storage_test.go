package storage

import (
	"fmt"
	"os"
	"testing"

	pb "github.com/vipin-yadav/kafka-lite/pkg/proto/eventlog"
)

func TestStorageEngine(t *testing.T) {
	tempDir, err := os.MkdirTemp("", "kafkalite_storage_test_*")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tempDir)

	config := PartitionConfig{
		MaxSegmentBytes:    512, // small segment size to force segment rolling
		IndexIntervalBytes: 64,
		FsyncOnCommit:      true,
	}

	pl, err := OpenPartitionLog(tempDir, config)
	if err != nil {
		t.Fatalf("failed to open partition log: %v", err)
	}

	// 1. Append 50 records
	for i := 0; i < 50; i++ {
		rec := &pb.Record{
			Key:   []byte(fmt.Sprintf("key-%d", i)),
			Value: []byte(fmt.Sprintf("value-%d-data-payload-testing-storage-engine", i)),
		}
		baseOffset, count, err := pl.Append([]*pb.Record{rec})
		if err != nil {
			t.Fatalf("failed appending record %d: %v", i, err)
		}
		if baseOffset != int64(i) || count != 1 {
			t.Fatalf("expected offset %d, got %d", i, baseOffset)
		}
	}

	// Check that segment rolling happened
	if len(pl.segments) <= 1 {
		t.Fatalf("expected multiple segments due to small MaxSegmentBytes, got %d", len(pl.segments))
	}

	// High watermark was not set yet, test that uncommitted reads are blocked
	pl.SetHighWatermark(19) // only commit up to 19

	// Read with allowUncommitted = false
	records, hw, err := pl.Read(0, 1024*1024, false)
	if err != nil {
		t.Fatalf("failed reading records: %v", err)
	}
	if hw != 19 {
		t.Fatalf("expected HW 19, got %d", hw)
	}
	if len(records) != 20 { // 0..19
		t.Fatalf("expected 20 records up to HW, got %d", len(records))
	}

	// Read with allowUncommitted = true (like replication fetcher)
	uncommittedRecords, _, err := pl.Read(0, 1024*1024, true)
	if err != nil {
		t.Fatalf("failed reading uncommitted records: %v", err)
	}
	if len(uncommittedRecords) != 50 {
		t.Fatalf("expected 50 uncommitted records, got %d", len(uncommittedRecords))
	}

	// Verify exact values and offsets
	for i, r := range uncommittedRecords {
		if r.Offset != int64(i) {
			t.Fatalf("record %d offset mismatch: got %d", i, r.Offset)
		}
		expectedKey := fmt.Sprintf("key-%d", i)
		if string(r.Key) != expectedKey {
			t.Fatalf("record %d key mismatch: expected %s, got %s", i, expectedKey, string(r.Key))
		}
	}

	// Close partition log
	if err := pl.Close(); err != nil {
		t.Fatalf("failed closing partition log: %v", err)
	}

	// 2. Test Recovery: Reopen existing directory and verify persistence
	recoveredPL, err := OpenPartitionLog(tempDir, config)
	if err != nil {
		t.Fatalf("failed reopening recovered partition log: %v", err)
	}
	defer recoveredPL.Close()

	if recoveredPL.LogEndOffset() != 50 {
		t.Fatalf("expected recovered LEO 50, got %d", recoveredPL.LogEndOffset())
	}

	allRecovered, _, err := recoveredPL.Read(0, 1024*1024, true)
	if err != nil {
		t.Fatalf("failed reading from recovered partition: %v", err)
	}
	if len(allRecovered) != 50 {
		t.Fatalf("expected 50 recovered records, got %d", len(allRecovered))
	}
}

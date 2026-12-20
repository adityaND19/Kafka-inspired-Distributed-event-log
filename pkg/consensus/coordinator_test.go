package consensus

import (
	"context"
	"testing"
	"time"

	pb "github.com/vipin-yadav/kafka-lite/pkg/proto/eventlog"
)

func TestCoordinatorAndFailover(t *testing.T) {
	cfg := CoordinatorConfig{
		HeartbeatTimeout: 200 * time.Millisecond,
		LeaseDuration:    200 * time.Millisecond,
		GroupTimeout:     300 * time.Millisecond,
		MonitorInterval:  50 * time.Millisecond,
	}

	coord := NewCoordinator(cfg)
	defer coord.Stop()

	ctx := context.Background()

	// 1. Register 3 brokers
	for i := 1; i <= 3; i++ {
		_, err := coord.RegisterBroker(ctx, &pb.RegisterBrokerRequest{
			Broker: &pb.BrokerEndpoint{
				BrokerId: fmtBrokerID(i),
				Host:     "localhost",
				Port:     int32(9090 + i),
			},
		})
		if err != nil {
			t.Fatalf("failed registering broker %d: %v", i, err)
		}
	}

	// 2. Create Topic with 2 partitions and RF=2
	_, err := coord.CreateTopic(ctx, &pb.CreateTopicRequest{
		Topic:             "test-topic",
		NumPartitions:     2,
		ReplicationFactor: 2,
	})
	if err != nil {
		t.Fatalf("failed to create topic: %v", err)
	}

	// 3. Inspect metadata
	meta, err := coord.GetClusterMetadata(ctx, &pb.ClusterMetadataRequest{})
	if err != nil {
		t.Fatalf("failed getting metadata: %v", err)
	}
	if len(meta.Topics) != 1 || len(meta.Topics[0].Partitions) != 2 {
		t.Fatalf("unexpected partitions count: %v", meta.Topics)
	}

	p0 := meta.Topics[0].Partitions[0]
	initialLeader := p0.LeaderId
	initialEpoch := p0.LeaderEpoch
	t.Logf("Initial Leader for P0: %s (Epoch %d)", initialLeader, initialEpoch)

	// 4. Simulate initialLeader crash by stopping its heartbeats
	// Keep other brokers alive
	done := make(chan bool)
	go func() {
		for {
			select {
			case <-done:
				return
			case <-time.After(50 * time.Millisecond):
				for i := 1; i <= 3; i++ {
					bID := fmtBrokerID(i)
					if bID != initialLeader {
						coord.BrokerHeartbeat(ctx, &pb.BrokerHeartbeatRequest{BrokerId: bID})
					}
				}
			}
		}
	}()

	// Wait for heartbeat and lease to expire
	time.Sleep(400 * time.Millisecond)
	close(done)

	// Check that leader changed and epoch incremented
	metaAfter, err := coord.GetClusterMetadata(ctx, &pb.ClusterMetadataRequest{})
	if err != nil {
		t.Fatalf("failed getting metadata: %v", err)
	}

	p0After := metaAfter.Topics[0].Partitions[0]
	if p0After.LeaderId == initialLeader {
		t.Fatalf("expected leader to fail over from %s, but still %s", initialLeader, p0After.LeaderId)
	}
	if p0After.LeaderEpoch <= initialEpoch {
		t.Fatalf("expected epoch to increment from %d, got %d", initialEpoch, p0After.LeaderEpoch)
	}
	t.Logf("New Leader for P0: %s (New Epoch %d)", p0After.LeaderId, p0After.LeaderEpoch)

	// 5. Test Consumer Group Rebalancing & Offsets
	joinResp, err := coord.JoinGroup(ctx, &pb.JoinGroupRequest{
		GroupId:  "test-group",
		MemberId: "consumer-1",
		Topics:   []string{"test-topic"},
	})
	if err != nil {
		t.Fatalf("failed join group: %v", err)
	}
	if len(joinResp.Assignments) == 0 {
		t.Fatalf("expected partition assignments for consumer-1")
	}

	// Commit offset 42
	_, err = coord.CommitOffset(ctx, &pb.CommitOffsetRequest{
		GroupId:   "test-group",
		Topic:     "test-topic",
		Partition: 0,
		Offset:    42,
		MemberId:  "consumer-1",
	})
	if err != nil {
		t.Fatalf("failed to commit offset: %v", err)
	}

	// Fetch offset back
	fetchResp, err := coord.FetchOffset(ctx, &pb.FetchOffsetRequest{
		GroupId:   "test-group",
		Topic:     "test-topic",
		Partition: 0,
	})
	if err != nil {
		t.Fatalf("failed to fetch offset: %v", err)
	}
	if fetchResp.CommittedOffset != 42 {
		t.Fatalf("expected committed offset 42, got %d", fetchResp.CommittedOffset)
	}
}

func fmtBrokerID(i int) string {
	return "broker-" + string(rune('0'+i))
}

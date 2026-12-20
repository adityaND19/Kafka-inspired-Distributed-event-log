package client

import (
	"context"
	"fmt"
	"log"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	pb "github.com/vipin-yadav/kafka-lite/pkg/proto/eventlog"
)

type ConsumerConfig struct {
	CoordinatorAddr string
	GroupID         string
	MemberID        string
	Topics          []string
	FetchMaxBytes   int32
	PollInterval    time.Duration
}

type Consumer struct {
	mu           sync.RWMutex
	cfg          ConsumerConfig
	coordConn    *grpc.ClientConn
	coordClient  pb.OwnershipServiceClient
	brokers      map[string]*grpc.ClientConn
	generationID int32
	memberID     string
	assignments  map[string][]int32 // topic -> partitions
	nextOffsets  map[string]int64   // "topic:part" -> next offset to fetch
	stopChan     chan struct{}
}

func NewConsumer(cfg ConsumerConfig) (*Consumer, error) {
	if cfg.FetchMaxBytes <= 0 {
		cfg.FetchMaxBytes = 1024 * 1024 // 1MB
	}
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = 100 * time.Millisecond
	}

	conn, err := grpc.Dial(cfg.CoordinatorAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, fmt.Errorf("failed connecting to coordinator at %s: %w", cfg.CoordinatorAddr, err)
	}

	c := &Consumer{
		cfg:         cfg,
		coordConn:   conn,
		coordClient: pb.NewOwnershipServiceClient(conn),
		brokers:     make(map[string]*grpc.ClientConn),
		assignments: make(map[string][]int32),
		nextOffsets: make(map[string]int64),
		stopChan:    make(chan struct{}),
	}

	if err := c.JoinGroup(); err != nil {
		c.Close()
		return nil, err
	}

	go c.runHeartbeatLoop()

	return c, nil
}

func (c *Consumer) Close() {
	close(c.stopChan)
	ctx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
	defer cancel()
	c.coordClient.LeaveGroup(ctx, &pb.LeaveGroupRequest{
		GroupId:  c.cfg.GroupID,
		MemberId: c.memberID,
	})

	c.mu.Lock()
	defer c.mu.Unlock()
	for _, bConn := range c.brokers {
		bConn.Close()
	}
	if c.coordConn != nil {
		c.coordConn.Close()
	}
}

func (c *Consumer) JoinGroup() error {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	resp, err := c.coordClient.JoinGroup(ctx, &pb.JoinGroupRequest{
		GroupId:  c.cfg.GroupID,
		MemberId: c.cfg.MemberID,
		Topics:   c.cfg.Topics,
	})
	if err != nil {
		return fmt.Errorf("join group failed: %w", err)
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	c.memberID = resp.MemberId
	c.generationID = resp.GenerationId
	c.assignments = make(map[string][]int32)

	for _, a := range resp.Assignments {
		c.assignments[a.Topic] = a.Partitions
		for _, p := range a.Partitions {
			key := fmt.Sprintf("%s:%d", a.Topic, p)
			if _, exists := c.nextOffsets[key]; !exists {
				// Fetch durable committed offset from coordinator
				offResp, offErr := c.coordClient.FetchOffset(ctx, &pb.FetchOffsetRequest{
					GroupId:   c.cfg.GroupID,
					Topic:     a.Topic,
					Partition: p,
				})
				if offErr == nil && offResp.CommittedOffset >= 0 {
					c.nextOffsets[key] = offResp.CommittedOffset + 1
				} else {
					c.nextOffsets[key] = 0 // start from beginning
				}
			}
		}
	}

	log.Printf("[Consumer %s] Joined group %s (Generation %d). Assignments: %v",
		c.memberID, c.cfg.GroupID, c.generationID, c.assignments)
	return nil
}

func (c *Consumer) runHeartbeatLoop() {
	ticker := time.NewTicker(1 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-c.stopChan:
			return
		case <-ticker.C:
			c.mu.RLock()
			genID := c.generationID
			mID := c.memberID
			c.mu.RUnlock()

			ctx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
			resp, err := c.coordClient.HeartbeatGroup(ctx, &pb.HeartbeatGroupRequest{
				GroupId:      c.cfg.GroupID,
				MemberId:     mID,
				GenerationId: genID,
			})
			cancel()

			if err == nil && (resp.NeedsRebalance || resp.ErrorCode == pb.ErrorCode_CONSUMER_REBALANCE_IN_PROGRESS) {
				log.Printf("[Consumer %s] Rebalance triggered by coordinator", mID)
				c.JoinGroup()
			}
		}
	}
}

func (c *Consumer) Poll(ctx context.Context) ([]*pb.RecordWithOffset, error) {
	c.mu.RLock()
	meta, err := c.coordClient.GetClusterMetadata(ctx, &pb.ClusterMetadataRequest{})
	if err != nil {
		c.mu.RUnlock()
		return nil, err
	}

	brokerEndpoints := make(map[string]*pb.BrokerEndpoint)
	for _, b := range meta.Brokers {
		brokerEndpoints[b.BrokerId] = b
	}

	leaderMap := make(map[string]map[int32]*pb.PartitionMetadata)
	for _, tm := range meta.Topics {
		leaderMap[tm.Topic] = make(map[int32]*pb.PartitionMetadata)
		for _, pm := range tm.Partitions {
			leaderMap[tm.Topic][pm.PartitionId] = pm
		}
	}

	assignmentsCopy := make(map[string][]int32)
	for t, parts := range c.assignments {
		assignmentsCopy[t] = append([]int32(nil), parts...)
	}
	c.mu.RUnlock()

	var collected []*pb.RecordWithOffset

	for topic, partitions := range assignmentsCopy {
		for _, pID := range partitions {
			pm, hasMeta := leaderMap[topic][pID]
			if !hasMeta || pm.LeaderId == "" {
				continue
			}

			ep, hasEP := brokerEndpoints[pm.LeaderId]
			if !hasEP {
				continue
			}

			c.mu.Lock()
			conn, connExists := c.brokers[pm.LeaderId]
			if !connExists {
				addr := fmt.Sprintf("%s:%d", ep.Host, ep.Port)
				var dialErr error
				conn, dialErr = grpc.Dial(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
				if dialErr == nil {
					c.brokers[pm.LeaderId] = conn
				}
			}
			partKey := fmt.Sprintf("%s:%d", topic, pID)
			fetchOffset := c.nextOffsets[partKey]
			c.mu.Unlock()

			if conn == nil {
				continue
			}

			client := pb.NewBrokerServiceClient(conn)
			resp, fetchErr := client.Fetch(ctx, &pb.FetchRequest{
				Topic:       topic,
				Partition:   pID,
				FetchOffset: fetchOffset,
				MaxBytes:    c.cfg.FetchMaxBytes,
				LeaderEpoch: pm.LeaderEpoch,
			})

			if fetchErr == nil && resp.ErrorCode == pb.ErrorCode_OK && len(resp.Records) > 0 {
				collected = append(collected, resp.Records...)
				lastRec := resp.Records[len(resp.Records)-1]
				c.mu.Lock()
				c.nextOffsets[partKey] = lastRec.Offset + 1
				c.mu.Unlock()
			}
		}
	}

	return collected, nil
}

func (c *Consumer) Commit(ctx context.Context, topic string, partition int32, offset int64) error {
	_, err := c.coordClient.CommitOffset(ctx, &pb.CommitOffsetRequest{
		GroupId:   c.cfg.GroupID,
		Topic:     topic,
		Partition: partition,
		Offset:    offset,
		MemberId:  c.memberID,
	})
	return err
}

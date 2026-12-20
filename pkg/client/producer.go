package client

import (
	"context"
	"fmt"
	"hash/fnv"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	pb "github.com/vipin-yadav/kafka-lite/pkg/proto/eventlog"
)

type ProducerConfig struct {
	CoordinatorAddr string
	MaxRetries      int
	RetryBackoff    time.Duration
}

type Producer struct {
	mu          sync.RWMutex
	cfg         ProducerConfig
	coordConn   *grpc.ClientConn
	coordClient pb.OwnershipServiceClient
	brokers     map[string]*grpc.ClientConn
	metadata    *pb.ClusterMetadataResponse
	lastMeta    time.Time
}

func NewProducer(cfg ProducerConfig) (*Producer, error) {
	if cfg.MaxRetries <= 0 {
		cfg.MaxRetries = 5
	}
	if cfg.RetryBackoff <= 0 {
		cfg.RetryBackoff = 100 * time.Millisecond
	}

	conn, err := grpc.Dial(cfg.CoordinatorAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, fmt.Errorf("failed connecting to coordinator at %s: %w", cfg.CoordinatorAddr, err)
	}

	p := &Producer{
		cfg:         cfg,
		coordConn:   conn,
		coordClient: pb.NewOwnershipServiceClient(conn),
		brokers:     make(map[string]*grpc.ClientConn),
	}

	if err := p.RefreshMetadata(); err != nil {
		p.Close()
		return nil, err
	}

	return p, nil
}

func (p *Producer) Close() {
	p.mu.Lock()
	defer p.mu.Unlock()

	for _, conn := range p.brokers {
		conn.Close()
	}
	if p.coordConn != nil {
		p.coordConn.Close()
	}
}

func (p *Producer) RefreshMetadata() error {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	meta, err := p.coordClient.GetClusterMetadata(ctx, &pb.ClusterMetadataRequest{})
	if err != nil {
		return fmt.Errorf("failed fetching cluster metadata: %w", err)
	}

	p.mu.Lock()
	defer p.mu.Unlock()
	p.metadata = meta
	p.lastMeta = time.Now()

	// Update broker connection pool
	for _, b := range meta.Brokers {
		if _, exists := p.brokers[b.BrokerId]; !exists {
			addr := fmt.Sprintf("%s:%d", b.Host, b.Port)
			conn, err := grpc.Dial(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
			if err == nil {
				p.brokers[b.BrokerId] = conn
			}
		}
	}

	return nil
}

func (p *Producer) HashPartition(key []byte, numPartitions int32) int32 {
	if numPartitions <= 1 || len(key) == 0 {
		return 0
	}
	h := fnv.New32a()
	h.Write(key)
	return int32(h.Sum32() % uint32(numPartitions))
}

func (p *Producer) Send(ctx context.Context, topic string, key []byte, value []byte) (int32, int64, error) {
	for attempt := 0; attempt < p.cfg.MaxRetries; attempt++ {
		p.mu.RLock()
		meta := p.metadata
		p.mu.RUnlock()

		// Find topic metadata
		var targetTopic *pb.TopicMetadata
		for _, tm := range meta.Topics {
			if tm.Topic == topic {
				targetTopic = tm
				break
			}
		}

		if targetTopic == nil || len(targetTopic.Partitions) == 0 {
			if err := p.RefreshMetadata(); err != nil {
				time.Sleep(p.cfg.RetryBackoff)
				continue
			}
			continue
		}

		numParts := int32(len(targetTopic.Partitions))
		partitionID := p.HashPartition(key, numParts)

		var partMeta *pb.PartitionMetadata
		for _, pm := range targetTopic.Partitions {
			if pm.PartitionId == partitionID {
				partMeta = pm
				break
			}
		}

		if partMeta == nil || partMeta.LeaderId == "" {
			time.Sleep(p.cfg.RetryBackoff)
			p.RefreshMetadata()
			continue
		}

		p.mu.RLock()
		brokerConn, connExists := p.brokers[partMeta.LeaderId]
		p.mu.RUnlock()

		if !connExists || brokerConn == nil {
			p.RefreshMetadata()
			continue
		}

		client := pb.NewBrokerServiceClient(brokerConn)
		resp, err := client.Produce(ctx, &pb.ProduceRequest{
			Topic:       topic,
			Partition:   partitionID,
			LeaderEpoch: partMeta.LeaderEpoch,
			Records: []*pb.Record{
				{
					Key:       key,
					Value:     value,
					Timestamp: time.Now().UnixNano(),
				},
			},
		})

		if err != nil || resp.ErrorCode == pb.ErrorCode_NOT_LEADER || resp.ErrorCode == pb.ErrorCode_FENCED_LEADER_EPOCH {
			time.Sleep(p.cfg.RetryBackoff)
			p.RefreshMetadata()
			continue
		}

		if resp.ErrorCode != pb.ErrorCode_OK {
			return partitionID, -1, fmt.Errorf("produce error code %v: %s", resp.ErrorCode, resp.ErrorMessage)
		}

		return partitionID, resp.BaseOffset, nil
	}

	return 0, -1, fmt.Errorf("produce failed after %d retries", p.cfg.MaxRetries)
}

package broker

import (
	"context"
	"fmt"
	"log"
	"net"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	pb "github.com/vipin-yadav/kafka-lite/pkg/proto/eventlog"
	"github.com/vipin-yadav/kafka-lite/pkg/storage"
)

type PartitionRole int

const (
	RoleNone PartitionRole = iota
	RoleLeader
	RoleFollower
)

type LocalPartition struct {
	mu           sync.RWMutex
	Topic        string
	PartitionID  int32
	Role         PartitionRole
	LeaderID     string
	LeaderEpoch  int64
	Log          *storage.PartitionLog
	ISR          []string
	FollowerAcks map[string]int64 // followerID -> last acked offset
	LeaderClient pb.BrokerServiceClient
	leaderConn   *grpc.ClientConn
	cancelFollower context.CancelFunc
}

type BrokerConfig struct {
	BrokerID        string
	Host            string
	Port            int32
	DataDir         string
	CoordinatorAddr string
	StorageConfig   storage.PartitionConfig
	SyncInterval    time.Duration
}

type BrokerServer struct {
	pb.UnimplementedBrokerServiceServer
	mu           sync.RWMutex
	config       BrokerConfig
	partitions   map[string]map[int32]*LocalPartition // topic -> partitionID -> LocalPartition
	coordConn    *grpc.ClientConn
	coordClient  pb.OwnershipServiceClient
	grpcServer   *grpc.Server
	listener     net.Listener
	stopChan     chan struct{}
	running      int32
}

func NewBrokerServer(cfg BrokerConfig) (*BrokerServer, error) {
	if cfg.SyncInterval <= 0 {
		cfg.SyncInterval = 100 * time.Millisecond
	}

	bDir := filepath.Join(cfg.DataDir, cfg.BrokerID)
	if err := os.MkdirAll(bDir, 0755); err != nil {
		return nil, err
	}

	b := &BrokerServer{
		config:     cfg,
		partitions: make(map[string]map[int32]*LocalPartition),
		stopChan:   make(chan struct{}),
	}

	return b, nil
}

func (b *BrokerServer) Start() error {
	lis, err := net.Listen("tcp", fmt.Sprintf("%s:%d", b.config.Host, b.config.Port))
	if err != nil {
		return fmt.Errorf("failed to listen on %s:%d: %w", b.config.Host, b.config.Port, err)
	}
	b.listener = lis

	// Connect to coordinator
	conn, err := grpc.Dial(b.config.CoordinatorAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return fmt.Errorf("failed to connect to coordinator at %s: %w", b.config.CoordinatorAddr, err)
	}
	b.coordConn = conn
	b.coordClient = pb.NewOwnershipServiceClient(conn)

	// Register with coordinator
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	_, err = b.coordClient.RegisterBroker(ctx, &pb.RegisterBrokerRequest{
		Broker: &pb.BrokerEndpoint{
			BrokerId: b.config.BrokerID,
			Host:     b.config.Host,
			Port:     b.config.Port,
		},
	})
	if err != nil {
		return fmt.Errorf("failed to register with coordinator: %w", err)
	}

	b.grpcServer = grpc.NewServer()
	pb.RegisterBrokerServiceServer(b.grpcServer, b)

	atomic.StoreInt32(&b.running, 1)

	go func() {
		if err := b.grpcServer.Serve(b.listener); err != nil && atomic.LoadInt32(&b.running) == 1 {
			log.Printf("[%s] gRPC serve error: %v", b.config.BrokerID, err)
		}
	}()

	go b.runHeartbeatAndSyncLoop()

	log.Printf("[%s] Broker online on %s:%d (data: %s)", b.config.BrokerID, b.config.Host, b.config.Port, b.config.DataDir)
	return nil
}

func (b *BrokerServer) Stop() {
	if atomic.CompareAndSwapInt32(&b.running, 1, 0) {
		close(b.stopChan)
		if b.grpcServer != nil {
			b.grpcServer.GracefulStop()
		}
		if b.listener != nil {
			b.listener.Close()
		}
		if b.coordConn != nil {
			b.coordConn.Close()
		}

		b.mu.Lock()
		defer b.mu.Unlock()
		for _, parts := range b.partitions {
			for _, lp := range parts {
				if lp.cancelFollower != nil {
					lp.cancelFollower()
				}
				if lp.leaderConn != nil {
					lp.leaderConn.Close()
				}
				if lp.Log != nil {
					lp.Log.Close()
				}
			}
		}
		log.Printf("[%s] Broker stopped", b.config.BrokerID)
	}
}

func (b *BrokerServer) runHeartbeatAndSyncLoop() {
	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()

	for {
		select {
		case <-b.stopChan:
			return
		case <-ticker.C:
			// 1. Send Heartbeat to Coordinator
			ctx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
			_, err := b.coordClient.BrokerHeartbeat(ctx, &pb.BrokerHeartbeatRequest{BrokerId: b.config.BrokerID})
			cancel()
			if err != nil {
				log.Printf("[%s] Failed to send heartbeat to coordinator: %v", b.config.BrokerID, err)
				continue
			}

			// 2. Refresh cluster metadata to sync roles
			b.syncMetadata()
		}
	}
}

func (b *BrokerServer) syncMetadata() {
	ctx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
	defer cancel()

	meta, err := b.coordClient.GetClusterMetadata(ctx, &pb.ClusterMetadataRequest{})
	if err != nil || meta.ErrorCode != pb.ErrorCode_OK {
		return
	}

	brokerEndpoints := make(map[string]*pb.BrokerEndpoint)
	for _, ep := range meta.Brokers {
		brokerEndpoints[ep.BrokerId] = ep
	}

	for _, tm := range meta.Topics {
		for _, pm := range tm.Partitions {
			b.applyPartitionRole(tm.Topic, pm, brokerEndpoints)
		}
	}
}

func (b *BrokerServer) getOrCreateLocalPartition(topic string, partID int32) (*LocalPartition, error) {
	b.mu.Lock()
	defer b.mu.Unlock()

	if _, exists := b.partitions[topic]; !exists {
		b.partitions[topic] = make(map[int32]*LocalPartition)
	}

	lp, exists := b.partitions[topic][partID]
	if exists {
		return lp, nil
	}

	partDir := filepath.Join(b.config.DataDir, b.config.BrokerID, "topics", topic, fmt.Sprintf("partition-%d", partID))
	pLog, err := storage.OpenPartitionLog(partDir, b.config.StorageConfig)
	if err != nil {
		return nil, fmt.Errorf("failed to open partition log at %s: %w", partDir, err)
	}

	lp = &LocalPartition{
		Topic:        topic,
		PartitionID:  partID,
		Role:         RoleNone,
		Log:          pLog,
		FollowerAcks: make(map[string]int64),
	}
	b.partitions[topic][partID] = lp
	return lp, nil
}

func (b *BrokerServer) applyPartitionRole(topic string, pm *pb.PartitionMetadata, endpoints map[string]*pb.BrokerEndpoint) {
	isReplica := false
	for _, r := range pm.Replicas {
		if r == b.config.BrokerID {
			isReplica = true
			break
		}
	}
	if !isReplica {
		return
	}

	lp, err := b.getOrCreateLocalPartition(topic, pm.PartitionId)
	if err != nil {
		log.Printf("[%s] Error opening partition %s-p%d: %v", b.config.BrokerID, topic, pm.PartitionId, err)
		return
	}

	lp.mu.Lock()
	defer lp.mu.Unlock()

	lp.ISR = pm.Isr

	// Check if this broker is the leader
	if pm.LeaderId == b.config.BrokerID {
		if lp.Role != RoleLeader || lp.LeaderEpoch != pm.LeaderEpoch {
			log.Printf("[%s] Assuming LEADER role for %s-p%d (Epoch %d)",
				b.config.BrokerID, topic, pm.PartitionId, pm.LeaderEpoch)
			lp.Role = RoleLeader
			lp.LeaderID = b.config.BrokerID
			lp.LeaderEpoch = pm.LeaderEpoch
			if lp.cancelFollower != nil {
				lp.cancelFollower()
				lp.cancelFollower = nil
			}
			if lp.leaderConn != nil {
				lp.leaderConn.Close()
				lp.leaderConn = nil
				lp.LeaderClient = nil
			}
			// When solo in ISR, high watermark advances directly to LEO-1
			if len(lp.ISR) <= 1 {
				lp.Log.SetHighWatermark(lp.Log.LogEndOffset() - 1)
			}
		}
	} else {
		// Follower role
		if lp.Role != RoleFollower || lp.LeaderID != pm.LeaderId || lp.LeaderEpoch != pm.LeaderEpoch {
			log.Printf("[%s] Assuming FOLLOWER role for %s-p%d (Leader: %s, Epoch %d)",
				b.config.BrokerID, topic, pm.PartitionId, pm.LeaderId, pm.LeaderEpoch)
			lp.Role = RoleFollower
			lp.LeaderID = pm.LeaderId
			lp.LeaderEpoch = pm.LeaderEpoch

			if lp.cancelFollower != nil {
				lp.cancelFollower()
			}
			if lp.leaderConn != nil {
				lp.leaderConn.Close()
			}

			// Connect to leader
			leaderEP, epExists := endpoints[pm.LeaderId]
			if epExists {
				conn, err := grpc.Dial(fmt.Sprintf("%s:%d", leaderEP.Host, leaderEP.Port),
					grpc.WithTransportCredentials(insecure.NewCredentials()))
				if err == nil {
					lp.leaderConn = conn
					lp.LeaderClient = pb.NewBrokerServiceClient(conn)

					fCtx, fCancel := context.WithCancel(context.Background())
					lp.cancelFollower = fCancel
					go b.runFollowerSyncLoop(fCtx, lp)
				}
			}
		}
	}
}

func (b *BrokerServer) runFollowerSyncLoop(ctx context.Context, lp *LocalPartition) {
	ticker := time.NewTicker(b.config.SyncInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			lp.mu.RLock()
			client := lp.LeaderClient
			topic := lp.Topic
			partID := lp.PartitionID
			epoch := lp.LeaderEpoch
			fetchOffset := lp.Log.LogEndOffset()
			lp.mu.RUnlock()

			if client == nil {
				continue
			}

			// 1. Fetch uncommitted records from leader
			resp, err := client.SyncReplica(ctx, &pb.SyncReplicaRequest{
				Topic:         topic,
				Partition:     partID,
				FollowerId:    b.config.BrokerID,
				FetchOffset:   fetchOffset,
				FollowerEpoch: epoch,
			})
			if err != nil || resp.ErrorCode != pb.ErrorCode_OK {
				continue
			}

			// Append fetched records locally
			if len(resp.Records) > 0 {
				var toAppend []*pb.Record
				for _, r := range resp.Records {
					toAppend = append(toAppend, &pb.Record{
						Key:       r.Key,
						Value:     r.Value,
						Timestamp: r.Timestamp,
					})
				}
				lp.Log.Append(toAppend)
			}

			// Update high watermark from leader
			lp.Log.SetHighWatermark(resp.HighWatermark)

			// 2. Send Ack back to leader so leader can advance watermark
			latestOffset := lp.Log.LogEndOffset() - 1
			ackResp, err := client.AckReplica(ctx, &pb.AckReplicaRequest{
				Topic:         topic,
				Partition:     partID,
				FollowerId:    b.config.BrokerID,
				AckedOffset:   latestOffset,
				FollowerEpoch: epoch,
			})
			if err == nil && ackResp.ErrorCode == pb.ErrorCode_OK {
				lp.Log.SetHighWatermark(ackResp.HighWatermark)
			}
		}
	}
}

// -------------------------------------------------------------
// BrokerService gRPC API Implementation
// -------------------------------------------------------------

func (b *BrokerServer) Produce(ctx context.Context, req *pb.ProduceRequest) (*pb.ProduceResponse, error) {
	lp, err := b.getOrCreateLocalPartition(req.Topic, req.Partition)
	if err != nil {
		return &pb.ProduceResponse{
			ErrorCode:    pb.ErrorCode_UNKNOWN_TOPIC_OR_PARTITION,
			ErrorMessage: err.Error(),
		}, nil
	}

	lp.mu.Lock()
	defer lp.mu.Unlock()

	// 1. Check Leader Role
	if lp.Role != RoleLeader {
		return &pb.ProduceResponse{
			ErrorCode:    pb.ErrorCode_NOT_LEADER,
			ErrorMessage: fmt.Sprintf("broker %s is not leader for %s-p%d", b.config.BrokerID, req.Topic, req.Partition),
			CurrentEpoch: lp.LeaderEpoch,
		}, nil
	}

	// 2. Epoch Fencing Check!
	if req.LeaderEpoch < lp.LeaderEpoch {
		return &pb.ProduceResponse{
			ErrorCode:    pb.ErrorCode_FENCED_LEADER_EPOCH,
			ErrorMessage: fmt.Sprintf("stale leader epoch %d, current is %d", req.LeaderEpoch, lp.LeaderEpoch),
			CurrentEpoch: lp.LeaderEpoch,
		}, nil
	}

	// 3. Append to log
	baseOffset, count, err := lp.Log.Append(req.Records)
	if err != nil {
		return &pb.ProduceResponse{
			ErrorCode:    pb.ErrorCode_INTERNAL_ERROR,
			ErrorMessage: err.Error(),
			CurrentEpoch: lp.LeaderEpoch,
		}, nil
	}

	// 4. Update watermark if single-node ISR or synchronously committed
	if len(lp.ISR) <= 1 {
		lp.Log.SetHighWatermark(baseOffset + int64(count) - 1)
	}

	return &pb.ProduceResponse{
		ErrorCode:    pb.ErrorCode_OK,
		BaseOffset:   baseOffset,
		Count:        count,
		CurrentEpoch: lp.LeaderEpoch,
	}, nil
}

func (b *BrokerServer) Fetch(ctx context.Context, req *pb.FetchRequest) (*pb.FetchResponse, error) {
	lp, err := b.getOrCreateLocalPartition(req.Topic, req.Partition)
	if err != nil {
		return &pb.FetchResponse{
			ErrorCode:    pb.ErrorCode_UNKNOWN_TOPIC_OR_PARTITION,
			ErrorMessage: err.Error(),
		}, nil
	}

	lp.mu.RLock()
	defer lp.mu.RUnlock()

	// Consumers only fetch up to HighWatermark (allowUncommitted = false)
	records, hw, err := lp.Log.Read(req.FetchOffset, req.MaxBytes, false)
	if err != nil {
		return &pb.FetchResponse{
			ErrorCode:    pb.ErrorCode_INTERNAL_ERROR,
			ErrorMessage: err.Error(),
			HighWatermark: hw,
			CurrentEpoch: lp.LeaderEpoch,
		}, nil
	}

	return &pb.FetchResponse{
		ErrorCode:     pb.ErrorCode_OK,
		HighWatermark: hw,
		Records:       records,
		CurrentEpoch:  lp.LeaderEpoch,
	}, nil
}

func (b *BrokerServer) SyncReplica(ctx context.Context, req *pb.SyncReplicaRequest) (*pb.SyncReplicaResponse, error) {
	lp, err := b.getOrCreateLocalPartition(req.Topic, req.Partition)
	if err != nil {
		return &pb.SyncReplicaResponse{ErrorCode: pb.ErrorCode_UNKNOWN_TOPIC_OR_PARTITION}, nil
	}

	lp.mu.RLock()
	defer lp.mu.RUnlock()

	if lp.Role != RoleLeader {
		return &pb.SyncReplicaResponse{ErrorCode: pb.ErrorCode_NOT_LEADER}, nil
	}

	if req.FollowerEpoch < lp.LeaderEpoch {
		return &pb.SyncReplicaResponse{
			ErrorCode:   pb.ErrorCode_FENCED_LEADER_EPOCH,
			LeaderEpoch: lp.LeaderEpoch,
		}, nil
	}

	// Replication fetcher reads uncommitted records (allowUncommitted = true)
	records, hw, err := lp.Log.Read(req.FetchOffset, 4*1024*1024, true)
	if err != nil {
		return &pb.SyncReplicaResponse{ErrorCode: pb.ErrorCode_INTERNAL_ERROR}, nil
	}

	return &pb.SyncReplicaResponse{
		ErrorCode:     pb.ErrorCode_OK,
		LeaderEpoch:   lp.LeaderEpoch,
		HighWatermark: hw,
		Records:       records,
	}, nil
}

func (b *BrokerServer) AckReplica(ctx context.Context, req *pb.AckReplicaRequest) (*pb.AckReplicaResponse, error) {
	lp, err := b.getOrCreateLocalPartition(req.Topic, req.Partition)
	if err != nil {
		return &pb.AckReplicaResponse{ErrorCode: pb.ErrorCode_UNKNOWN_TOPIC_OR_PARTITION}, nil
	}

	lp.mu.Lock()
	defer lp.mu.Unlock()

	if lp.Role != RoleLeader {
		return &pb.AckReplicaResponse{ErrorCode: pb.ErrorCode_NOT_LEADER}, nil
	}

	lp.FollowerAcks[req.FollowerId] = req.AckedOffset

	// Calculate new High Watermark across ISR:
	// A message is committed when all live ISR replicas have it.
	leaderLEO := lp.Log.LogEndOffset()
	minOffset := leaderLEO - 1

	for _, followerID := range lp.ISR {
		if followerID == b.config.BrokerID {
			continue
		}
		fOffset, exists := lp.FollowerAcks[followerID]
		if !exists || fOffset < minOffset {
			minOffset = fOffset
		}
	}

	if minOffset > lp.Log.HighWatermark() {
		lp.Log.SetHighWatermark(minOffset)
	}

	return &pb.AckReplicaResponse{
		ErrorCode:     pb.ErrorCode_OK,
		HighWatermark: lp.Log.HighWatermark(),
		LeaderEpoch:   lp.LeaderEpoch,
	}, nil
}

package consensus

import (
	"context"
	"fmt"
	"log"
	"sort"
	"sync"
	"time"

	pb "github.com/vipin-yadav/kafka-lite/pkg/proto/eventlog"
)

type BrokerInfo struct {
	Endpoint      *pb.BrokerEndpoint
	LastHeartbeat time.Time
	IsAlive       bool
}

type PartitionState struct {
	Topic           string
	PartitionID     int32
	LeaderID        string
	LeaderEpoch     int64
	LeaseExpiration time.Time
	Replicas        []string
	ISR             []string
}

type GroupMember struct {
	MemberID      string
	LastHeartbeat time.Time
	Topics        []string
	Assignments   map[string][]int32 // topic -> partitions
}

type ConsumerGroup struct {
	GroupID      string
	GenerationID int32
	Members      map[string]*GroupMember
	Offsets      map[string]int64 // "topic:partition" -> offset
	RebalanceReq bool
}

type CoordinatorConfig struct {
	HeartbeatTimeout  time.Duration // Broker inactivity timeout (e.g. 1500ms)
	LeaseDuration     time.Duration // Partition leader lease length (e.g. 2000ms)
	GroupTimeout      time.Duration // Consumer inactivity timeout (e.g. 3000ms)
	MonitorInterval   time.Duration // Background tick (e.g. 200ms)
}

func DefaultCoordinatorConfig() CoordinatorConfig {
	return CoordinatorConfig{
		HeartbeatTimeout: 2 * time.Second,
		LeaseDuration:    2 * time.Second,
		GroupTimeout:     3 * time.Second,
		MonitorInterval:  200 * time.Millisecond,
	}
}

type Coordinator struct {
	pb.UnimplementedOwnershipServiceServer
	mu       sync.RWMutex
	config   CoordinatorConfig
	brokers  map[string]*BrokerInfo
	topics   map[string]map[int32]*PartitionState
	groups   map[string]*ConsumerGroup
	stopChan chan struct{}
}

func NewCoordinator(config CoordinatorConfig) *Coordinator {
	c := &Coordinator{
		config:   config,
		brokers:  make(map[string]*BrokerInfo),
		topics:   make(map[string]map[int32]*PartitionState),
		groups:   make(map[string]*ConsumerGroup),
		stopChan: make(chan struct{}),
	}
	go c.runMonitorLoop()
	return c
}

func (c *Coordinator) Stop() {
	close(c.stopChan)
}

func (c *Coordinator) runMonitorLoop() {
	ticker := time.NewTicker(c.config.MonitorInterval)
	defer ticker.Stop()

	for {
		select {
		case <-c.stopChan:
			return
		case <-ticker.C:
			c.checkHeartbeatsAndLeases()
		}
	}
}

func (c *Coordinator) checkHeartbeatsAndLeases() {
	c.mu.Lock()
	defer c.mu.Unlock()

	now := time.Now()

	// 1. Check broker health
	for brokerID, info := range c.brokers {
		if info.IsAlive && now.Sub(info.LastHeartbeat) > c.config.HeartbeatTimeout {
			info.IsAlive = false
			log.Printf("[Coordinator] Broker %s heartbeat expired, marked dead", brokerID)
			c.handleBrokerFailure(brokerID)
		}
	}

	// 2. Check partition leases and trigger failover if leader lease expired
	for topic, parts := range c.topics {
		for partID, state := range parts {
			if state.LeaderID != "" {
				leaderInfo, exists := c.brokers[state.LeaderID]
				if !exists || !leaderInfo.IsAlive || now.After(state.LeaseExpiration) {
					log.Printf("[Coordinator] Leader %s lease expired for %s-p%d. Initiating failover.",
						state.LeaderID, topic, partID)
					c.electNewLeader(state)
				}
			} else {
				c.electNewLeader(state)
			}
		}
	}

	// 3. Check consumer group member timeouts
	for groupID, group := range c.groups {
		needsRebalance := false
		for memberID, member := range group.Members {
			if now.Sub(member.LastHeartbeat) > c.config.GroupTimeout {
				log.Printf("[Coordinator] Consumer %s in group %s timed out, removing", memberID, groupID)
				delete(group.Members, memberID)
				needsRebalance = true
			}
		}
		if needsRebalance {
			c.rebalanceGroup(group)
		}
	}
}

func (c *Coordinator) handleBrokerFailure(deadBrokerID string) {
	for topic, parts := range c.topics {
		for partID, state := range parts {
			// Remove from ISR if dead
			var newISR []string
			for _, r := range state.ISR {
				if r != deadBrokerID {
					newISR = append(newISR, r)
				}
			}
			state.ISR = newISR

			if state.LeaderID == deadBrokerID {
				log.Printf("[Coordinator] Active leader %s died for %s-p%d, electing replacement",
					deadBrokerID, topic, partID)
				c.electNewLeader(state)
			}
		}
	}
}

func (c *Coordinator) electNewLeader(state *PartitionState) {
	state.LeaderID = ""

	// Prefer candidates from ISR
	var candidates []string
	for _, r := range state.ISR {
		if b, exists := c.brokers[r]; exists && b.IsAlive {
			candidates = append(candidates, r)
		}
	}

	// If no ISR candidate is alive, try other replicas
	if len(candidates) == 0 {
		for _, r := range state.Replicas {
			if b, exists := c.brokers[r]; exists && b.IsAlive {
				candidates = append(candidates, r)
			}
		}
	}

	if len(candidates) > 0 {
		newLeader := candidates[0]
		state.LeaderID = newLeader
		state.LeaderEpoch++ // Epoch Fencing increment!
		state.LeaseExpiration = time.Now().Add(c.config.LeaseDuration)

		// Ensure new leader is in ISR
		found := false
		for _, r := range state.ISR {
			if r == newLeader {
				found = true
				break
			}
		}
		if !found {
			state.ISR = append(state.ISR, newLeader)
		}

		log.Printf("[Coordinator] Promoted %s as new leader for %s-p%d with Epoch %d (Lease %v)",
			newLeader, state.Topic, state.PartitionID, state.LeaderEpoch, c.config.LeaseDuration)
	} else {
		log.Printf("[Coordinator] Warning: No alive replicas available for %s-p%d",
			state.Topic, state.PartitionID)
	}
}

// -------------------------------------------------------------
// OwnershipService gRPC Implementation
// -------------------------------------------------------------

func (c *Coordinator) RegisterBroker(ctx context.Context, req *pb.RegisterBrokerRequest) (*pb.RegisterBrokerResponse, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	b := req.Broker
	c.brokers[b.BrokerId] = &BrokerInfo{
		Endpoint:      b,
		LastHeartbeat: time.Now(),
		IsAlive:       true,
	}
	log.Printf("[Coordinator] Registered broker %s at %s:%d", b.BrokerId, b.Host, b.Port)
	return &pb.RegisterBrokerResponse{ErrorCode: pb.ErrorCode_OK}, nil
}

func (c *Coordinator) BrokerHeartbeat(ctx context.Context, req *pb.BrokerHeartbeatRequest) (*pb.BrokerHeartbeatResponse, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	b, exists := c.brokers[req.BrokerId]
	if !exists {
		return &pb.BrokerHeartbeatResponse{ErrorCode: pb.ErrorCode_NOT_LEADER}, nil
	}

	b.LastHeartbeat = time.Now()
	b.IsAlive = true

	// Also renew leases for partitions this broker is leading
	for _, parts := range c.topics {
		for _, state := range parts {
			if state.LeaderID == req.BrokerId {
				state.LeaseExpiration = time.Now().Add(c.config.LeaseDuration)
			}
		}
	}

	return &pb.BrokerHeartbeatResponse{ErrorCode: pb.ErrorCode_OK}, nil
}

func (c *Coordinator) CreateTopic(ctx context.Context, req *pb.CreateTopicRequest) (*pb.CreateTopicResponse, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if _, exists := c.topics[req.Topic]; exists {
		return &pb.CreateTopicResponse{ErrorCode: pb.ErrorCode_OK}, nil
	}

	var liveBrokers []string
	for id, b := range c.brokers {
		if b.IsAlive {
			liveBrokers = append(liveBrokers, id)
		}
	}
	sort.Strings(liveBrokers)

	if len(liveBrokers) == 0 {
		return &pb.CreateTopicResponse{
			ErrorCode:    pb.ErrorCode_INTERNAL_ERROR,
			ErrorMessage: "no live brokers available to host topic",
		}, nil
	}

	numParts := req.NumPartitions
	if numParts <= 0 {
		numParts = 1
	}

	rf := int(req.ReplicationFactor)
	if rf <= 0 || rf > len(liveBrokers) {
		rf = len(liveBrokers)
	}

	parts := make(map[int32]*PartitionState)
	for p := int32(0); p < numParts; p++ {
		// Round-robin placement matching Kafka replica placement
		var replicas []string
		for r := 0; r < rf; r++ {
			bIdx := (int(p) + r) % len(liveBrokers)
			replicas = append(replicas, liveBrokers[bIdx])
		}

		leaderID := replicas[0]
		parts[p] = &PartitionState{
			Topic:           req.Topic,
			PartitionID:     p,
			LeaderID:        leaderID,
			LeaderEpoch:     1, // initial epoch
			LeaseExpiration: time.Now().Add(c.config.LeaseDuration),
			Replicas:        replicas,
			ISR:             append([]string(nil), replicas...),
		}
	}

	c.topics[req.Topic] = parts
	log.Printf("[Coordinator] Created topic %s with %d partitions (RF: %d)", req.Topic, numParts, rf)
	return &pb.CreateTopicResponse{ErrorCode: pb.ErrorCode_OK}, nil
}

func (c *Coordinator) GetClusterMetadata(ctx context.Context, req *pb.ClusterMetadataRequest) (*pb.ClusterMetadataResponse, error) {
	c.mu.RLock()
	defer c.mu.RUnlock()

	var brokerEndpoints []*pb.BrokerEndpoint
	for _, b := range c.brokers {
		if b.IsAlive {
			brokerEndpoints = append(brokerEndpoints, b.Endpoint)
		}
	}

	var topicMetas []*pb.TopicMetadata
	for topicName, parts := range c.topics {
		var partMetas []*pb.PartitionMetadata
		for pID, state := range parts {
			partMetas = append(partMetas, &pb.PartitionMetadata{
				PartitionId: pID,
				LeaderId:    state.LeaderID,
				LeaderEpoch: state.LeaderEpoch,
				Replicas:    state.Replicas,
				Isr:         state.ISR,
			})
		}
		sort.Slice(partMetas, func(i, j int) bool {
			return partMetas[i].PartitionId < partMetas[j].PartitionId
		})
		topicMetas = append(topicMetas, &pb.TopicMetadata{
			Topic:      topicName,
			Partitions: partMetas,
		})
	}

	return &pb.ClusterMetadataResponse{
		ErrorCode: pb.ErrorCode_OK,
		Brokers:   brokerEndpoints,
		Topics:    topicMetas,
	}, nil
}

func (c *Coordinator) AcquireLease(ctx context.Context, req *pb.AcquireLeaseRequest) (*pb.AcquireLeaseResponse, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	parts, topicExists := c.topics[req.Topic]
	if !topicExists {
		return &pb.AcquireLeaseResponse{ErrorCode: pb.ErrorCode_UNKNOWN_TOPIC_OR_PARTITION}, nil
	}
	state, partExists := parts[req.Partition]
	if !partExists {
		return &pb.AcquireLeaseResponse{ErrorCode: pb.ErrorCode_UNKNOWN_TOPIC_OR_PARTITION}, nil
	}

	now := time.Now()
	// Can acquire if:
	// 1. Current lease expired or unassigned
	// 2. Caller is already leader with matching or higher epoch
	if state.LeaderID == "" || now.After(state.LeaseExpiration) {
		state.LeaderID = req.BrokerId
		state.LeaderEpoch++
		state.LeaseExpiration = now.Add(c.config.LeaseDuration)
		return &pb.AcquireLeaseResponse{
			ErrorCode:        pb.ErrorCode_OK,
			Granted:          true,
			GrantedEpoch:     state.LeaderEpoch,
			LeaseDurationMs:  c.config.LeaseDuration.Milliseconds(),
		}, nil
	}

	if state.LeaderID == req.BrokerId {
		state.LeaseExpiration = now.Add(c.config.LeaseDuration)
		return &pb.AcquireLeaseResponse{
			ErrorCode:        pb.ErrorCode_OK,
			Granted:          true,
			GrantedEpoch:     state.LeaderEpoch,
			LeaseDurationMs:  c.config.LeaseDuration.Milliseconds(),
		}, nil
	}

	return &pb.AcquireLeaseResponse{
		ErrorCode:        pb.ErrorCode_OK,
		Granted:          false,
		GrantedEpoch:     state.LeaderEpoch,
		ErrorMessage:     fmt.Sprintf("lease held by broker %s until %v", state.LeaderID, state.LeaseExpiration),
	}, nil
}

// -------------------------------------------------------------
// Consumer Group Coordination Implementation
// -------------------------------------------------------------

func (c *Coordinator) JoinGroup(ctx context.Context, req *pb.JoinGroupRequest) (*pb.JoinGroupResponse, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	group, exists := c.groups[req.GroupId]
	if !exists {
		group = &ConsumerGroup{
			GroupID:      req.GroupId,
			GenerationID: 1,
			Members:      make(map[string]*GroupMember),
			Offsets:      make(map[string]int64),
		}
		c.groups[req.GroupId] = group
	}

	memberID := req.MemberId
	if memberID == "" {
		memberID = fmt.Sprintf("consumer-%s-%d", req.GroupId, time.Now().UnixNano()%10000)
	}

	group.Members[memberID] = &GroupMember{
		MemberID:      memberID,
		LastHeartbeat: time.Now(),
		Topics:        req.Topics,
		Assignments:   make(map[string][]int32),
	}

	c.rebalanceGroup(group)

	var assignments []*pb.PartitionAssignment
	for t, pList := range group.Members[memberID].Assignments {
		assignments = append(assignments, &pb.PartitionAssignment{
			Topic:      t,
			Partitions: pList,
		})
	}

	return &pb.JoinGroupResponse{
		ErrorCode:    pb.ErrorCode_OK,
		MemberId:     memberID,
		GenerationId: group.GenerationID,
		Assignments:  assignments,
	}, nil
}

func (c *Coordinator) rebalanceGroup(group *ConsumerGroup) {
	group.GenerationID++
	var memberIDs []string
	for mID := range group.Members {
		memberIDs = append(memberIDs, mID)
	}
	sort.Strings(memberIDs)

	if len(memberIDs) == 0 {
		return
	}

	for _, m := range group.Members {
		m.Assignments = make(map[string][]int32)
	}

	// Partition assignment across group members (Round-robin)
	for topicName, parts := range c.topics {
		var partIDs []int32
		for pID := range parts {
			partIDs = append(partIDs, pID)
		}
		sort.Slice(partIDs, func(i, j int) bool { return partIDs[i] < partIDs[j] })

		for i, pID := range partIDs {
			assignedMemberID := memberIDs[i%len(memberIDs)]
			m := group.Members[assignedMemberID]
			m.Assignments[topicName] = append(m.Assignments[topicName], pID)
		}
	}

	log.Printf("[Coordinator] Rebalanced group %s (Generation %d) across %d members",
		group.GroupID, group.GenerationID, len(memberIDs))
}

func (c *Coordinator) HeartbeatGroup(ctx context.Context, req *pb.HeartbeatGroupRequest) (*pb.HeartbeatGroupResponse, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	group, exists := c.groups[req.GroupId]
	if !exists {
		return &pb.HeartbeatGroupResponse{ErrorCode: pb.ErrorCode_CONSUMER_REBALANCE_IN_PROGRESS, NeedsRebalance: true}, nil
	}

	member, memberExists := group.Members[req.MemberId]
	if !memberExists {
		return &pb.HeartbeatGroupResponse{ErrorCode: pb.ErrorCode_CONSUMER_REBALANCE_IN_PROGRESS, NeedsRebalance: true}, nil
	}

	member.LastHeartbeat = time.Now()

	if req.GenerationId != group.GenerationID {
		return &pb.HeartbeatGroupResponse{
			ErrorCode:      pb.ErrorCode_CONSUMER_REBALANCE_IN_PROGRESS,
			NeedsRebalance: true,
		}, nil
	}

	return &pb.HeartbeatGroupResponse{ErrorCode: pb.ErrorCode_OK, NeedsRebalance: false}, nil
}

func (c *Coordinator) LeaveGroup(ctx context.Context, req *pb.LeaveGroupRequest) (*pb.LeaveGroupResponse, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	group, exists := c.groups[req.GroupId]
	if exists {
		delete(group.Members, req.MemberId)
		c.rebalanceGroup(group)
	}

	return &pb.LeaveGroupResponse{ErrorCode: pb.ErrorCode_OK}, nil
}

func (c *Coordinator) CommitOffset(ctx context.Context, req *pb.CommitOffsetRequest) (*pb.CommitOffsetResponse, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	group, exists := c.groups[req.GroupId]
	if !exists {
		group = &ConsumerGroup{
			GroupID:      req.GroupId,
			GenerationID: 1,
			Members:      make(map[string]*GroupMember),
			Offsets:      make(map[string]int64),
		}
		c.groups[req.GroupId] = group
	}

	key := fmt.Sprintf("%s:%d", req.Topic, req.Partition)
	group.Offsets[key] = req.Offset
	return &pb.CommitOffsetResponse{ErrorCode: pb.ErrorCode_OK}, nil
}

func (c *Coordinator) FetchOffset(ctx context.Context, req *pb.FetchOffsetRequest) (*pb.FetchOffsetResponse, error) {
	c.mu.RLock()
	defer c.mu.RUnlock()

	group, exists := c.groups[req.GroupId]
	if !exists {
		return &pb.FetchOffsetResponse{ErrorCode: pb.ErrorCode_OK, CommittedOffset: -1}, nil
	}

	key := fmt.Sprintf("%s:%d", req.Topic, req.Partition)
	offset, offsetExists := group.Offsets[key]
	if !offsetExists {
		return &pb.FetchOffsetResponse{ErrorCode: pb.ErrorCode_OK, CommittedOffset: -1}, nil
	}

	return &pb.FetchOffsetResponse{ErrorCode: pb.ErrorCode_OK, CommittedOffset: offset}, nil
}

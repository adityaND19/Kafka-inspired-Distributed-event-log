#!/usr/bin/env python3
import sys
import os
import time
import subprocess

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))
from tests.client import KafkaLiteClient
import tests.pb.eventlog_pb2 as pb
import tests.pb.eventlog_pb2_grpc as pb_grpc

def run():
    print("\n=======================================================")
    print("TEST 3: CONSUMER RECOVERY & GROUP REBALANCING")
    print("=======================================================")

    # 1. Reset cluster
    subprocess.run(["python3", "scripts/cluster.py", "stop"], check=False, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    subprocess.run(["rm", "-rf", "data"], check=False)
    subprocess.run(["python3", "scripts/cluster.py", "start"], check=True)
    time.sleep(1.0)

    client = KafkaLiteClient("127.0.0.1:8000")
    group_id = "analytics-group"
    topic = "rebalance-topic"

    # 2. Create topic with 2 partitions
    print(f"[1/5] Creating topic '{topic}' with 2 partitions, RF=2...")
    client.create_topic(topic, num_partitions=2, replication_factor=2)
    time.sleep(0.5)

    # 3. Produce 30 records to each partition
    print("[2/5] Producing 30 records to P0 and 30 records to P1...")
    meta = client.get_metadata()
    tm = meta.topics[0]
    p0_meta = next(p for p in tm.partitions if p.partition_id == 0)
    p1_meta = next(p for p in tm.partitions if p.partition_id == 1)

    b0_ep = next(b for b in meta.brokers if b.broker_id == p0_meta.leader_id)
    b1_ep = next(b for b in meta.brokers if b.broker_id == p1_meta.leader_id)

    b0_client = client.get_broker_client(b0_ep.host, b0_ep.port)
    b1_client = client.get_broker_client(b1_ep.host, b1_ep.port)

    # Write directly to ensure exact partition placement
    for i in range(30):
        b0_client.Produce(pb.ProduceRequest(
            topic=topic, partition=0, leader_epoch=p0_meta.leader_epoch,
            records=[pb.Record(key=b"k0", value=f"msg-p0-{i:02d}".encode())]
        ))
        b1_client.Produce(pb.ProduceRequest(
            topic=topic, partition=1, leader_epoch=p1_meta.leader_epoch,
            records=[pb.Record(key=b"k1", value=f"msg-p1-{i:02d}".encode())]
        ))

    # 4. Consumer 1 joins
    print("[3/5] Consumer 1 joins group -> receives both partitions [0, 1]...")
    j1 = client.coord_client.JoinGroup(pb.JoinGroupRequest(
        group_id=group_id, member_id="consumer-1", topics=[topic]
    ))
    assigned_p1 = [p for a in j1.assignments for p in a.partitions]
    print(f"      Consumer 1 assignments: {assigned_p1}")
    assert set(assigned_p1) == {0, 1}

    # Consumer 2 joins -> triggers automatic rebalance!
    print("      Consumer 2 joins group -> triggers rebalance...")
    j2 = client.coord_client.JoinGroup(pb.JoinGroupRequest(
        group_id=group_id, member_id="consumer-2", topics=[topic]
    ))
    # Consumer 1 refreshes join
    j1_rebal = client.coord_client.JoinGroup(pb.JoinGroupRequest(
        group_id=group_id, member_id="consumer-1", topics=[topic]
    ))

    assigned_c1 = [p for a in j1_rebal.assignments for p in a.partitions]
    assigned_c2 = [p for a in j2.assignments for p in a.partitions]
    print(f"      ✓ Rebalanced! C1 owns {assigned_c1}, C2 owns {assigned_c2}")
    assert len(assigned_c1) == 1 and len(assigned_c2) == 1
    assert set(assigned_c1 + assigned_c2) == {0, 1}

    c1_part = assigned_c1[0] # e.g. partition 0

    # 5. Consumer 1 consumes up to offset 14 and commits offset 14
    print(f"[4/5] Consumer 1 reads records 0..14 from Partition {c1_part} and commits offset 14...")
    commit_resp = client.coord_client.CommitOffset(pb.CommitOffsetRequest(
        group_id=group_id, topic=topic, partition=c1_part, offset=14, member_id="consumer-1"
    ))
    assert commit_resp.error_code == pb.ErrorCode.OK

    # 6. Consumer 1 crashes / leaves
    print("[5/5] Consumer 1 leaves / crashes -> coordinator triggers rebalance...")
    client.coord_client.LeaveGroup(pb.LeaveGroupRequest(group_id=group_id, member_id="consumer-1"))

    # Consumer 2 rejoins and gets both partitions
    j2_after = client.coord_client.JoinGroup(pb.JoinGroupRequest(
        group_id=group_id, member_id="consumer-2", topics=[topic]
    ))
    assigned_after = [p for a in j2_after.assignments for p in a.partitions]
    print(f"      Consumer 2 reassigned partitions: {assigned_after}")
    assert set(assigned_after) == {0, 1}

    # Consumer 2 fetches durable committed offset for c1_part
    off_resp = client.coord_client.FetchOffset(pb.FetchOffsetRequest(
        group_id=group_id, topic=topic, partition=c1_part
    ))
    print(f"      Durable committed offset for Partition {c1_part}: {off_resp.committed_offset}")
    assert off_resp.committed_offset == 14, f"Expected committed offset 14, got {off_resp.committed_offset}"

    # Read next batch starting at committed_offset + 1 (15)
    records, hw = client.fetch_partition(topic, c1_part, offset=off_resp.committed_offset + 1)
    print(f"      Consumer 2 resumed read at offset {off_resp.committed_offset + 1}: fetched {len(records)} records (up to HW {hw})")
    assert len(records) == 15 # 15..29 = 15 records
    assert records[0].offset == 15
    assert records[-1].offset == 29

    print("\n>>> [PASS] Consumer Recovery & Rebalancing Verified: Seamless offset resumption!\n")
    client.close()

if __name__ == "__main__":
    run()

#!/usr/bin/env python3
import sys
import os
import time
import subprocess

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))
from tests.client import KafkaLiteClient
import tests.pb.eventlog_pb2 as pb

def run():
    print("\n=======================================================")
    print("TEST 1: DURABILITY & LEADER FAILOVER (Zero Data Loss)")
    print("=======================================================")

    # 1. Reset cluster
    subprocess.run(["python3", "scripts/cluster.py", "stop"], check=False, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    subprocess.run(["rm", "-rf", "data"], check=False)
    subprocess.run(["python3", "scripts/cluster.py", "start"], check=True)
    time.sleep(1.0)

    client = KafkaLiteClient("127.0.0.1:8000")

    # 2. Create topic with 1 partition and RF=2
    topic = "durability-topic"
    print(f"[1/5] Creating topic '{topic}' with 1 partition, RF=2...")
    client.create_topic(topic, num_partitions=1, replication_factor=2)
    time.sleep(0.5)

    meta = client.get_metadata()
    p0 = meta.topics[0].partitions[0]
    initial_leader = p0.leader_id
    initial_epoch = p0.leader_epoch
    replicas = list(p0.replicas)
    expected_new_leader = [r for r in replicas if r != initial_leader][0]

    print(f"      Initial Leader for P0: {initial_leader} (Epoch {initial_epoch})")
    print(f"      Replicas: {replicas}")

    # 3. Produce a sequence of 100 numbered records
    num_records = 100
    print(f"[2/5] Producing stream of {num_records} sequentially numbered messages...")
    for i in range(num_records):
        key = b"constant-key" # all go to P0
        val = f"record-payload-seq-{i:04d}".encode("utf-8")
        client.produce(topic, key, val)

    print(f"      Successfully produced {num_records} records to {initial_leader}.")

    # Allow a brief moment for follower replication to sync
    time.sleep(0.5)

    # 4. Abruptly kill the active leader
    print(f"[3/5] Abruptly killing active leader '{initial_leader}' via SIGKILL...")
    subprocess.run(["python3", "scripts/cluster.py", "kill", initial_leader], check=True)

    # 5. Wait for lease expiry and leader failover
    print("[4/5] Waiting for consensus lease expiry (2000ms) and follower promotion...")
    new_leader = None
    new_epoch = None
    for _ in range(35):
        time.sleep(0.2)
        try:
            m = client.get_metadata()
            p = m.topics[0].partitions[0]
            if p.leader_id and p.leader_id != initial_leader:
                new_leader = p.leader_id
                new_epoch = p.leader_epoch
                break
        except Exception:
            pass

    assert new_leader is not None, "Failover timed out! No new leader elected."
    assert new_epoch > initial_epoch, f"Expected epoch increment (initial: {initial_epoch}, new: {new_epoch})"
    print(f"      ✓ Failover successful! New Leader: {new_leader} (Epoch: {new_epoch})")

    # 6. Read back from new leader and verify durability
    print(f"[5/5] Fetching records from new leader '{new_leader}' up to High Watermark...")
    records, hw = client.fetch_partition(topic, 0, offset=0, max_bytes=10*1024*1024)

    print(f"      Records recovered: {len(records)} | High Watermark on new leader: {hw}")
    assert len(records) == num_records, f"DATA LOSS DETECTED! Expected {num_records} records, got {len(records)}"

    for i, rec in enumerate(records):
        assert rec.offset == i, f"Offset gap! Expected {i}, got {rec.offset}"
        expected_val = f"record-payload-seq-{i:04d}".encode("utf-8")
        assert rec.value == expected_val, f"Payload mismatch at offset {i}"

    print(f"\n>>> [PASS] Durability Verified: All {num_records} committed records survived leader crash with zero data loss!\n")
    client.close()

if __name__ == "__main__":
    run()

#!/usr/bin/env python3
import sys
import os
import time
import signal
import subprocess
import grpc

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))
from tests.client import KafkaLiteClient
import tests.pb.eventlog_pb2 as pb
import tests.pb.eventlog_pb2_grpc as pb_grpc

def run():
    print("\n=======================================================")
    print("TEST 2: SINGLE OWNERSHIP & EPOCH FENCING (No Split-Brain)")
    print("=======================================================")

    # 1. Reset cluster
    subprocess.run(["python3", "scripts/cluster.py", "stop"], check=False, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    subprocess.run(["rm", "-rf", "data"], check=False)
    subprocess.run(["python3", "scripts/cluster.py", "start"], check=True)
    time.sleep(1.0)

    client = KafkaLiteClient("127.0.0.1:8000")

    # 2. Create topic
    topic = "fencing-topic"
    print(f"[1/4] Creating topic '{topic}' with 1 partition, RF=2...")
    client.create_topic(topic, num_partitions=1, replication_factor=2)
    time.sleep(0.5)

    meta = client.get_metadata()
    p0 = meta.topics[0].partitions[0]
    initial_leader = p0.leader_id
    old_epoch = p0.leader_epoch
    print(f"      Active Leader: {initial_leader} (Epoch: {old_epoch})")

    # 3. Simulate network freeze on initial leader using SIGSTOP (zombie leader)
    from scripts.cluster import load_state
    state = load_state()
    leader_pid = state[initial_leader]
    print(f"[2/4] Freezing '{initial_leader}' (PID {leader_pid}) with SIGSTOP to simulate network isolation...")
    os.kill(leader_pid, signal.SIGSTOP)

    # 4. Wait for lease expiry and promotion of new leader with higher epoch
    print("      Waiting for coordinator to detect silence, expire lease, and increment epoch...")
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

    assert new_leader is not None, "New leader was not elected after freeze!"
    assert new_epoch > old_epoch, f"Epoch did not increment! (old: {old_epoch}, new: {new_epoch})"
    print(f"      ✓ New Leader promoted: {new_leader} (Incremented Epoch: {new_epoch})")

    # 5. Revive old leader using SIGCONT
    print(f"[3/4] Reviving zombie '{initial_leader}' via SIGCONT...")
    os.kill(leader_pid, signal.SIGCONT)
    time.sleep(0.1)

    # 6. Attempt write with old stale epoch to old leader
    print(f"[4/4] Sending write stamped with STALE Epoch {old_epoch} to revived '{initial_leader}'...")
    old_broker_ep = next((b for b in meta.brokers if b.broker_id == initial_leader), None)
    old_channel = grpc.insecure_channel(f"{old_broker_ep.host}:{old_broker_ep.port}")
    old_stub = pb_grpc.BrokerServiceStub(old_channel)

    stale_req = pb.ProduceRequest(
        topic=topic,
        partition=0,
        leader_epoch=old_epoch, # STALE EPOCH!
        records=[pb.Record(key=b"split", value=b"illegal-split-brain-write")]
    )
    resp = old_stub.Produce(stale_req, timeout=2.0)
    print(f"      Response from zombie leader: ErrorCode={pb.ErrorCode.Name(resp.error_code)}: {resp.error_message}")

    # Must be rejected because epoch is fenced or broker is no longer valid leader!
    assert resp.error_code in (pb.ErrorCode.FENCED_LEADER_EPOCH, pb.ErrorCode.NOT_LEADER), \
        f"SPLIT BRAIN BUG! Stale write was accepted with code {resp.error_code}"

    # Verify write with new epoch to new leader succeeds
    new_broker_ep = next((b for b in meta.brokers if b.broker_id == new_leader), None)
    new_channel = grpc.insecure_channel(f"{new_broker_ep.host}:{new_broker_ep.port}")
    new_stub = pb_grpc.BrokerServiceStub(new_channel)

    valid_req = pb.ProduceRequest(
        topic=topic,
        partition=0,
        leader_epoch=new_epoch, # VALID NEW EPOCH
        records=[pb.Record(key=b"valid", value=b"legitimate-write-to-new-leader")]
    )
    valid_resp = new_stub.Produce(valid_req, timeout=2.0)
    assert valid_resp.error_code == pb.ErrorCode.OK, f"Valid produce failed: {valid_resp.error_message}"
    print(f"      ✓ Legitimate write to active leader '{new_leader}' (Epoch {new_epoch}) accepted: Offset {valid_resp.base_offset}")

    print("\n>>> [PASS] Single Ownership & Epoch Fencing Verified: Split-brain prevented!\n")
    client.close()
    old_channel.close()
    new_channel.close()

if __name__ == "__main__":
    run()

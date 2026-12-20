#!/usr/bin/env python3
import sys
import os
import time
import json
import subprocess
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))
from tests.client import KafkaLiteClient
import tests.pb.eventlog_pb2 as pb

def benchmark_by_payload_size(client, total_records=1200, batch_size=50):
    topic = "bench-payload-sizes"
    client.create_topic(topic, num_partitions=3, replication_factor=2)
    time.sleep(0.5)

    sizes = [256, 1024, 4096]
    results = []

    print("\n--- 1. Throughput Benchmark by Payload Size (3 Partitions, Batch=50) ---")
    for size in sizes:
        payload = b"X" * size
        num_batches = total_records // batch_size

        # Produce Benchmark (rotate keys across partitions)
        start_time = time.perf_counter()
        for b_idx in range(num_batches):
            key = f"bench-key-{b_idx % 9}".encode()
            batch = [(key, payload) for _ in range(batch_size)]
            client.produce_batch(topic, batch)
        duration = time.perf_counter() - start_time

        rec_per_sec = total_records / duration
        mb_per_sec = (total_records * size) / (1024 * 1024 * duration)

        # Wait briefly for replication HW update
        time.sleep(0.2)

        # Fetch Benchmark
        fetch_start = time.perf_counter()
        meta = client.get_metadata(force_refresh=True)
        tm = next(t for t in meta.topics if t.topic == topic)
        total_fetched = 0
        for pm in tm.partitions:
            recs, _ = client.fetch_partition(topic, pm.partition_id, offset=0, max_bytes=16*1024*1024)
            total_fetched += len(recs)
        fetch_duration = time.perf_counter() - fetch_start
        fetch_rec_per_sec = total_fetched / max(fetch_duration, 0.0001)
        fetch_mb_per_sec = (total_fetched * size) / (1024 * 1024 * max(fetch_duration, 0.0001))

        results.append({
            "size": size,
            "produce_rec_sec": round(rec_per_sec, 1),
            "produce_mb_sec": round(mb_per_sec, 2),
            "fetch_rec_sec": round(fetch_rec_per_sec, 1),
            "fetch_mb_sec": round(fetch_mb_per_sec, 2),
        })

        print(f"Payload: {size:4d} B | Produce: {rec_per_sec:8.1f} rec/s ({mb_per_sec:6.2f} MB/s) | Fetch: {fetch_rec_per_sec:9.1f} rec/s ({fetch_mb_per_sec:6.2f} MB/s)")

    return results

def benchmark_by_partition_count(client, total_records=1200, batch_size=50, payload_size=1024):
    partition_counts = [1, 3, 6]
    results = []
    payload = b"Y" * payload_size

    print("\n--- 2. Throughput Benchmark by Partition Count (1KB Payload, Batch=50) ---")
    for p_count in partition_counts:
        topic = f"bench-parts-{p_count}"
        client.create_topic(topic, num_partitions=p_count, replication_factor=2)
        time.sleep(0.4)

        num_batches = total_records // batch_size
        start_time = time.perf_counter()
        for b_idx in range(num_batches):
            key = f"pkey-{b_idx % (p_count * 3)}".encode()
            batch = [(key, payload) for _ in range(batch_size)]
            client.produce_batch(topic, batch)
        duration = time.perf_counter() - start_time

        rec_per_sec = total_records / duration
        mb_per_sec = (total_records * payload_size) / (1024 * 1024 * duration)

        time.sleep(0.2)
        fetch_start = time.perf_counter()
        meta = client.get_metadata(force_refresh=True)
        tm = next(t for t in meta.topics if t.topic == topic)
        total_fetched = 0
        for pm in tm.partitions:
            recs, _ = client.fetch_partition(topic, pm.partition_id, offset=0, max_bytes=16*1024*1024)
            total_fetched += len(recs)
        fetch_duration = time.perf_counter() - fetch_start
        fetch_rec_per_sec = total_fetched / max(fetch_duration, 0.0001)
        fetch_mb_per_sec = (total_fetched * payload_size) / (1024 * 1024 * max(fetch_duration, 0.0001))

        results.append({
            "partitions": p_count,
            "produce_rec_sec": round(rec_per_sec, 1),
            "produce_mb_sec": round(mb_per_sec, 2),
            "fetch_rec_sec": round(fetch_rec_per_sec, 1),
            "fetch_mb_sec": round(fetch_mb_per_sec, 2),
        })
        print(f"Partitions: {p_count:2d} | Produce: {rec_per_sec:8.1f} rec/s ({mb_per_sec:6.2f} MB/s) | Fetch: {fetch_rec_per_sec:9.1f} rec/s ({fetch_mb_per_sec:6.2f} MB/s)")

    return results

def benchmark_recovery_times(client):
    print("\n--- 3. Recovery & Rebalance Time Benchmarks ---")
    topic = "bench-recovery"
    client.create_topic(topic, num_partitions=1, replication_factor=2)
    time.sleep(0.5)

    # A. Leader Failover Recovery Time
    trials = 2
    failover_times = []
    for t in range(trials):
        meta = client.get_metadata(force_refresh=True)
        tm = next(m for m in meta.topics if m.topic == topic)
        leader_id = tm.partitions[0].leader_id
        client.produce(topic, b"pre", b"warmup")

        t0 = time.perf_counter()
        subprocess.run(["python3", "scripts/cluster.py", "kill", leader_id], check=True, stdout=subprocess.DEVNULL)

        recovered = False
        while time.perf_counter() - t0 < 8.0:
            try:
                client.produce(topic, b"probe", b"test", retries=1)
                t1 = time.perf_counter()
                rec_ms = (t1 - t0) * 1000.0
                failover_times.append(rec_ms)
                print(f"Leader Failover Trial {t+1} ({leader_id}): {rec_ms:.1f} ms")
                recovered = True
                break
            except Exception:
                time.sleep(0.05)

        assert recovered, "Recovery timed out!"
        subprocess.run(["python3", "scripts/cluster.py", "start_node", leader_id], check=True, stdout=subprocess.DEVNULL)
        time.sleep(1.2)

    mean_failover = sum(failover_times) / len(failover_times)

    # B. Consumer Rebalance & Restart Resume Time
    rebalance_topic = "bench-rebalance-topic"
    client.create_topic(rebalance_topic, num_partitions=2, replication_factor=2)
    time.sleep(0.4)
    client.produce(rebalance_topic, b"k0", b"msg0")
    client.produce(rebalance_topic, b"k1", b"msg1")
    time.sleep(0.3)

    rebalance_times = []
    group_id = "bench-group"
    for r in range(3):
        c1_id = f"bench-c1-{r}"
        c2_id = f"bench-c2-{r}"
        client.coord_client.JoinGroup(pb.JoinGroupRequest(group_id=group_id, member_id=c1_id, topics=[rebalance_topic]))
        client.coord_client.JoinGroup(pb.JoinGroupRequest(group_id=group_id, member_id=c2_id, topics=[rebalance_topic]))
        client.coord_client.CommitOffset(pb.CommitOffsetRequest(group_id=group_id, topic=rebalance_topic, partition=0, offset=0, member_id=c1_id))

        rt0 = time.perf_counter()
        client.coord_client.LeaveGroup(pb.LeaveGroupRequest(group_id=group_id, member_id=c1_id))
        client.coord_client.JoinGroup(pb.JoinGroupRequest(group_id=group_id, member_id=c2_id, topics=[rebalance_topic]))
        off_resp = client.coord_client.FetchOffset(pb.FetchOffsetRequest(group_id=group_id, topic=rebalance_topic, partition=0))
        client.fetch_partition(rebalance_topic, 0, offset=off_resp.committed_offset + 1)
        rt1 = time.perf_counter()
        reb_ms = (rt1 - rt0) * 1000.0
        rebalance_times.append(reb_ms)
        client.coord_client.LeaveGroup(pb.LeaveGroupRequest(group_id=group_id, member_id=c2_id))

    mean_rebalance = sum(rebalance_times) / len(rebalance_times)
    print(f"✓ Mean Leader Failover Recovery Time : {mean_failover:.1f} ms")
    print(f"✓ Mean Consumer Rebalance + Resume   : {mean_rebalance:.1f} ms")

    return {
        "mean_failover_ms": round(mean_failover, 1),
        "failover_trials_ms": [round(x, 1) for x in failover_times],
        "mean_rebalance_ms": round(mean_rebalance, 1),
        "rebalance_trials_ms": [round(x, 1) for x in rebalance_times],
    }

def plot_benchmark_chart(size_results, part_results, rec_results):
    plt.rcParams.update({'font.size': 10})
    fig, ((ax1, ax2), (ax3, ax4)) = plt.subplots(2, 2, figsize=(13, 9))
    fig.suptitle("Kafka-Lite Performance & Fault-Recovery Evaluation", fontsize=14, fontweight="bold", y=0.98)

    # 1. Produce Throughput by Payload Size (rec/s and MB/s)
    sizes = [f"{r['size']}B" for r in size_results]
    prod_rec = [r["produce_rec_sec"] for r in size_results]
    prod_mb = [r["produce_mb_sec"] for r in size_results]
    x = range(len(sizes))
    bars1 = ax1.bar(x, prod_rec, width=0.45, color="#2563eb", edgecolor="#1e40af")
    ax1.set_title("Produce Throughput by Payload Size (with fsync)")
    ax1.set_xticks(x)
    ax1.set_xticklabels(sizes)
    ax1.set_ylabel("Throughput (records/sec)")
    ax1.set_ylim(0, max(prod_rec) * 1.25)
    ax1.grid(axis="y", linestyle="--", alpha=0.5)
    for bar, mb in zip(bars1, prod_mb):
        h = bar.get_height()
        ax1.text(bar.get_x() + bar.get_width()/2, h + max(prod_rec)*0.03, f"{h:.0f} rec/s\n({mb:.2f} MB/s)", ha="center", va="bottom", fontsize=8.5, fontweight="bold")

    # 2. Fetch Throughput by Payload Size (MB/s)
    fetch_mb = [r["fetch_mb_sec"] for r in size_results]
    fetch_rec = [r["fetch_rec_sec"] for r in size_results]
    bars2 = ax2.bar(x, fetch_mb, width=0.45, color="#10b981", edgecolor="#047857")
    ax2.set_title("Fetch Throughput by Payload Size (Indexed Reads)")
    ax2.set_xticks(x)
    ax2.set_xticklabels(sizes)
    ax2.set_ylabel("Throughput (MB/sec)")
    ax2.set_ylim(0, max(fetch_mb) * 1.25)
    ax2.grid(axis="y", linestyle="--", alpha=0.5)
    for bar, rec in zip(bars2, fetch_rec):
        h = bar.get_height()
        ax2.text(bar.get_x() + bar.get_width()/2, h + max(fetch_mb)*0.03, f"{h:.1f} MB/s\n({rec/1000:.1f}k rec/s)", ha="center", va="bottom", fontsize=8.5, fontweight="bold")

    # 3. Throughput Scaling across Partition Counts (1KB Payload)
    parts = [f"{r['partitions']} Part(s)" for r in part_results]
    p_prod_rec = [r["produce_rec_sec"] for r in part_results]
    p_prod_mb = [r["produce_mb_sec"] for r in part_results]
    xp = range(len(parts))
    bars3 = ax3.bar(xp, p_prod_rec, width=0.45, color="#6366f1", edgecolor="#4338ca")
    ax3.set_title("Produce Scaling across Partition Counts (1KB Payload)")
    ax3.set_xticks(xp)
    ax3.set_xticklabels(parts)
    ax3.set_ylabel("Throughput (records/sec)")
    ax3.set_ylim(0, max(p_prod_rec) * 1.25)
    ax3.grid(axis="y", linestyle="--", alpha=0.5)
    for bar, mb in zip(bars3, p_prod_mb):
        h = bar.get_height()
        ax3.text(bar.get_x() + bar.get_width()/2, h + max(p_prod_rec)*0.03, f"{h:.0f} rec/s\n({mb:.2f} MB/s)", ha="center", va="bottom", fontsize=8.5, fontweight="bold")

    # 4. Recovery Times (Leader Failover vs Consumer Rebalance)
    labels = ["Leader Failover\n(2000ms Lease TTL)", "Consumer Rebalance\n& Offset Resume"]
    vals = [rec_results["mean_failover_ms"], rec_results["mean_rebalance_ms"]]
    bars4 = ax4.bar([0, 1], vals, width=0.45, color=["#f59e0b", "#8b5cf6"], edgecolor=["#b45309", "#5b21b6"])
    ax4.set_title("Cluster Fault-Recovery & Rebalance Latency")
    ax4.set_xticks([0, 1])
    ax4.set_xticklabels(labels)
    ax4.set_ylabel("Time (ms)")
    ax4.set_ylim(0, max(vals) * 1.25)
    ax4.grid(axis="y", linestyle="--", alpha=0.5)
    for bar in bars4:
        h = bar.get_height()
        ax4.text(bar.get_x() + bar.get_width()/2, h + max(vals)*0.03, f"{h:.1f} ms", ha="center", va="bottom", fontsize=9.5, fontweight="bold")

    plt.tight_layout(rect=[0, 0, 1, 0.95])
    chart_path = os.path.join(os.path.dirname(__file__), "benchmark_results.png")
    plt.savefig(chart_path, dpi=180)
    plt.close(fig)
    print(f"\n✓ Generated benchmark visualization chart: {chart_path}")

def run():
    print("=======================================================")
    print("TEST 4: PERFORMANCE & RECOVERY TIME BENCHMARK")
    print("=======================================================")

    subprocess.run(["python3", "scripts/cluster.py", "stop"], check=False, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    subprocess.run(["rm", "-rf", "data"], check=False)
    subprocess.run(["python3", "scripts/cluster.py", "start"], check=True)
    time.sleep(1.0)

    client = KafkaLiteClient("127.0.0.1:8000")

    size_results = benchmark_by_payload_size(client)
    part_results = benchmark_by_partition_count(client)
    rec_results = benchmark_recovery_times(client)

    summary = {
        "by_payload_size": size_results,
        "by_partition_count": part_results,
        "recovery": rec_results,
    }
    summary_path = os.path.join(os.path.dirname(__file__), "benchmark_summary.json")
    with open(summary_path, "w") as f:
        json.dump(summary, f, indent=2)

    plot_benchmark_chart(size_results, part_results, rec_results)

    print("\n>>> [PASS] Performance & Recovery Evaluation Completed Successfully!\n")
    client.close()

if __name__ == "__main__":
    run()

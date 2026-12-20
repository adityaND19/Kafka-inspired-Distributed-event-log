import sys
import os
import time
import grpc

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), 'pb')))
import eventlog_pb2 as pb
import eventlog_pb2_grpc as pb_grpc

def fnv1a_32(data: bytes) -> int:
    h = 0x811c9dc5
    for b in data:
        h = ((h ^ b) * 0x01000193) & 0xFFFFFFFF
    return h

class KafkaLiteClient:
    def __init__(self, coordinator_addr="localhost:8000"):
        self.coordinator_addr = coordinator_addr
        self.coord_channel = grpc.insecure_channel(coordinator_addr)
        self.coord_client = pb_grpc.OwnershipServiceStub(self.coord_channel)
        self.broker_channels = {}
        self.broker_clients = {}
        self._meta_cache = None
        self._last_meta_time = 0

    def close(self):
        self.coord_channel.close()
        for ch in self.broker_channels.values():
            ch.close()

    def get_broker_client(self, host: str, port: int) -> pb_grpc.BrokerServiceStub:
        addr = f"{host}:{port}"
        if addr not in self.broker_clients:
            ch = grpc.insecure_channel(addr)
            self.broker_channels[addr] = ch
            self.broker_clients[addr] = pb_grpc.BrokerServiceStub(ch)
        return self.broker_clients[addr]

    def get_metadata(self, force_refresh=False):
        now = time.time()
        if force_refresh or not self._meta_cache or (now - self._last_meta_time > 2.0):
            req = pb.ClusterMetadataRequest()
            self._meta_cache = self.coord_client.GetClusterMetadata(req)
            self._last_meta_time = now
        return self._meta_cache

    def create_topic(self, topic: str, num_partitions: int = 3, replication_factor: int = 2):
        req = pb.CreateTopicRequest(
            topic=topic,
            num_partitions=num_partitions,
            replication_factor=replication_factor
        )
        resp = self.coord_client.CreateTopic(req)
        self.get_metadata(force_refresh=True)
        return resp

    def produce(self, topic: str, key: bytes, value: bytes, retries=5):
        return self.produce_batch(topic, [(key, value)], retries=retries)

    def produce_batch(self, topic: str, records_data: list, retries=5):
        if not records_data:
            return 0, 0

        first_key = records_data[0][0]

        for attempt in range(retries):
            meta = self.get_metadata(force_refresh=(attempt > 0))
            target_topic = next((t for t in meta.topics if t.topic == topic), None)
            if not target_topic or not target_topic.partitions:
                time.sleep(0.1)
                continue

            num_parts = len(target_topic.partitions)
            p_id = fnv1a_32(first_key) % num_parts if num_parts > 1 and first_key else 0
            p_meta = next((p for p in target_topic.partitions if p.partition_id == p_id), None)
            if not p_meta or not p_meta.leader_id:
                time.sleep(0.1)
                continue

            broker_ep = next((b for b in meta.brokers if b.broker_id == p_meta.leader_id), None)
            if not broker_ep:
                time.sleep(0.1)
                continue

            client = self.get_broker_client(broker_ep.host, broker_ep.port)
            try:
                now_ns = int(time.time() * 1e9)
                recs = [pb.Record(key=k, value=v, timestamp=now_ns) for k, v in records_data]
                req = pb.ProduceRequest(
                    topic=topic,
                    partition=p_id,
                    leader_epoch=p_meta.leader_epoch,
                    records=recs
                )
                resp = client.Produce(req, timeout=3.0)
                if resp.error_code == pb.ErrorCode.OK:
                    return p_id, resp.base_offset
                elif resp.error_code in (pb.ErrorCode.NOT_LEADER, pb.ErrorCode.FENCED_LEADER_EPOCH):
                    self.get_metadata(force_refresh=True)
                    time.sleep(0.1)
                    continue
                else:
                    raise RuntimeError(f"Produce failed: {resp.error_code} - {resp.error_message}")
            except grpc.RpcError:
                self.get_metadata(force_refresh=True)
                time.sleep(0.1)
                continue

        raise TimeoutError(f"Failed to produce message after {retries} retries")

    def fetch_partition(self, topic: str, partition_id: int, offset: int = 0, max_bytes: int = 1048576):
        meta = self.get_metadata()
        target_topic = next((t for t in meta.topics if t.topic == topic), None)
        if not target_topic:
            return [], 0
        p_meta = next((p for p in target_topic.partitions if p.partition_id == partition_id), None)
        if not p_meta or not p_meta.leader_id:
            return [], 0

        broker_ep = next((b for b in meta.brokers if b.broker_id == p_meta.leader_id), None)
        if not broker_ep:
            return [], 0

        client = self.get_broker_client(broker_ep.host, broker_ep.port)
        req = pb.FetchRequest(
            topic=topic,
            partition=partition_id,
            fetch_offset=offset,
            max_bytes=max_bytes,
            leader_epoch=p_meta.leader_epoch
        )
        resp = client.Fetch(req, timeout=3.0)
        return resp.records, resp.high_watermark

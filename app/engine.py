"""ECMP 桶表引擎：五元组哈希、流钉桶、带约束的权重调整与自动重试切表。

核心规则：
- 64 个 ECMP 桶，交换机按 IPv4 五元组哈希定桶，同桶共用一个上联出口；
- 一条流的桶与出口在首包时确定并钉住，续包始终走首包出口，与后续切表无关；
- 带包长的试包进入**该出口独立的 FIFO**：各出口每毫秒发送 100 字节，
  单包耗时向上取整；未发完的包按整包计入出口 3000 字节容量，放不下就尾丢；
- 结束流后，队列里的包仍从原出口继续发完；
- 权重调整只能迁移当前**没有活动流、也没有未发完包**的空桶；
- 必须一次凑齐所有上联的目标份额才原子切表，否则维持现行表并登记等待；
- 桶占用发生变化（流结束 / 空桶迎来新流 / 同一时刻的一批包发完）后，
  若存在等待中的调整则自动重试；同一时刻发完的包全部释放后才重试一次；
- 新的有效目标会替换等待中的调整，旧目标立即失效；
- 仿真时间只通过 ``advance_time`` 推进，时间推进是确定性的：
  一次快进与逐步推进同一时段得到完全相同的发完与切表时刻。
"""

from __future__ import annotations

import hashlib
import threading
import time
from dataclasses import dataclass, field
from typing import Dict, List, Optional, Tuple

BUCKET_COUNT = 64
UPLINKS: Tuple[str, ...] = ("uplink1", "uplink2", "uplink3")
EVENT_LIMIT = 100

# 突发队列参数：每个上联独立 FIFO
UPLINK_RATE_BYTES_PER_MS = 100
UPLINK_CAPACITY_BYTES = 3000
PACKET_MIN_BYTES = 1
PACKET_MAX_BYTES = 1500
PACKET_EVENT_LIMIT = 2000

# 五元组规范化键：(src_ip, dst_ip, src_port, dst_port, protocol)
FlowKey = Tuple[str, str, int, int, int]


def make_flow_key(
    src_ip: str, dst_ip: str, src_port: int, dst_port: int, protocol: int
) -> FlowKey:
    return (str(src_ip), str(dst_ip), int(src_port), int(dst_port), int(protocol))


def hash_bucket(key: FlowKey) -> int:
    """按 IPv4 五元组做稳定哈希，取模落入 64 个桶。"""
    src_ip, dst_ip, src_port, dst_port, protocol = key
    raw = f"{protocol}:{src_ip}:{src_port}->{dst_ip}:{dst_port}".encode("utf-8")
    digest = hashlib.sha256(raw).hexdigest()
    return int(digest, 16) % BUCKET_COUNT


def packet_transmit_duration_ms(length: int) -> int:
    """单包发送耗时：按每毫秒 100 字节、向上取整到整毫秒。"""
    return (length + UPLINK_RATE_BYTES_PER_MS - 1) // UPLINK_RATE_BYTES_PER_MS


def validate_packet_length(length: int) -> int:
    """包长必须是 1～1500 的整数（拒绝布尔值）。"""
    if (
        isinstance(length, bool)
        or not isinstance(length, int)
        or length < PACKET_MIN_BYTES
        or length > PACKET_MAX_BYTES
    ):
        raise InvalidPacketLengthError(
            f"包长必须是 {PACKET_MIN_BYTES}～{PACKET_MAX_BYTES} 的整数"
        )
    return length


@dataclass
class FlowRecord:
    key: FlowKey
    bucket: int
    uplink: str
    created_at: float
    packets: int = 1
    last_seen: float = 0.0

    def as_dict(self) -> dict:
        src_ip, dst_ip, src_port, dst_port, protocol = self.key
        return {
            "src_ip": src_ip,
            "dst_ip": dst_ip,
            "src_port": src_port,
            "dst_port": dst_port,
            "protocol": protocol,
            "bucket": self.bucket,
            "uplink": self.uplink,
            "packets": self.packets,
            "created_at": self.created_at,
            "last_seen": self.last_seen,
        }


@dataclass
class PacketRecord:
    packet_id: int
    key: FlowKey
    bucket: int
    uplink: str
    length: int
    enqueued_at_ms: int
    # pending：已入队且尚未发完；finished：已发完；tail_dropped：入队即尾丢
    status: str = "pending"
    start_at_ms: Optional[int] = None
    finish_at_ms: Optional[int] = None
    dropped_at_ms: Optional[int] = None

    def as_dict(self) -> dict:
        src_ip, dst_ip, src_port, dst_port, protocol = self.key
        return {
            "packet_id": self.packet_id,
            "src_ip": src_ip,
            "dst_ip": dst_ip,
            "src_port": src_port,
            "dst_port": dst_port,
            "protocol": protocol,
            "bucket": self.bucket,
            "uplink": self.uplink,
            "length": self.length,
            "enqueued_at_ms": self.enqueued_at_ms,
            "start_at_ms": self.start_at_ms,
            "finish_at_ms": self.finish_at_ms,
            "dropped_at_ms": self.dropped_at_ms,
            "status": self.status,
        }


@dataclass
class UplinkQueue:
    """一个上联出口的发送队列（整包计入容量，按整毫秒串行发送）。"""

    unfinished_bytes: int = 0
    pending_packets: int = 0
    next_free_at_ms: int = 0


class FlowNotFoundError(KeyError):
    """续包 / 结束了一条不存在的流。"""


class InvalidPacketLengthError(ValueError):
    """包长不在 1～1500 字节范围内。"""


class ECMPEngine:
    def __init__(self) -> None:
        self._lock = threading.RLock()
        # 初始按轮询分配：64 = 22 + 21 + 21
        self.table: List[str] = [
            UPLINKS[i % len(UPLINKS)] for i in range(BUCKET_COUNT)
        ]
        self.flows: Dict[FlowKey, FlowRecord] = {}
        # 等待中的调整目标；None 表示没有待处理调整
        self.pending: Optional[dict] = None
        self.events: List[dict] = []

        # 仿真时钟与突发队列（只在 advance_time 里推进）
        self.sim_time_ms: int = 0
        self._packet_seq: int = 0
        self.packets: List[PacketRecord] = []
        self._active_packets: Dict[int, PacketRecord] = {}
        self._queues: Dict[str, UplinkQueue] = {
            uplink: UplinkQueue() for uplink in UPLINKS
        }
        self.packet_events: List[dict] = []

    # ------------------------------------------------------------------ 事件
    def _log(self, event_type: str, message: str, detail: Optional[dict] = None) -> None:
        self.events.append(
            {
                "time": time.time(),
                "sim_ms": self.sim_time_ms,
                "type": event_type,
                "message": message,
                "detail": detail or {},
            }
        )
        if len(self.events) > EVENT_LIMIT:
            del self.events[: len(self.events) - EVENT_LIMIT]

    def _log_packet(self, packet: PacketRecord, event: str, at_ms: int) -> None:
        self.packet_events.append(
            {
                "packet_id": packet.packet_id,
                "event": event,  # enqueued / tail_dropped / finished
                "sim_ms": at_ms,
                "bucket": packet.bucket,
                "uplink": packet.uplink,
                "length": packet.length,
                "enqueued_at_ms": packet.enqueued_at_ms,
                "finish_at_ms": packet.finish_at_ms,
                "dropped_at_ms": packet.dropped_at_ms,
            }
        )
        if len(self.packet_events) > PACKET_EVENT_LIMIT:
            del self.packet_events[: len(self.packet_events) - PACKET_EVENT_LIMIT]

    # ------------------------------------------------------------- 占用统计
    def _flow_occupancy_locked(self) -> List[int]:
        occupancy = [0] * BUCKET_COUNT
        for record in self.flows.values():
            occupancy[record.bucket] += 1
        return occupancy

    def _pending_packet_occupancy_locked(self) -> List[int]:
        occupancy = [0] * BUCKET_COUNT
        for packet in self._active_packets.values():
            occupancy[packet.bucket] += 1
        return occupancy

    def _occupancy_locked(self) -> List[int]:
        """桶占用 = 活动流 + 未发完的包（结束流后仍在队列里的包也算）。"""
        flow_occ = self._flow_occupancy_locked()
        packet_occ = self._pending_packet_occupancy_locked()
        return [flow_occ[i] + packet_occ[i] for i in range(BUCKET_COUNT)]

    def _current_counts_locked(self) -> Dict[str, int]:
        counts = {u: 0 for u in UPLINKS}
        for uplink in self.table:
            counts[uplink] += 1
        return counts

    # ----------------------------------------------------------- 突发包队列
    def _enqueue_packet_locked(self, flow: FlowRecord, length: int) -> dict:
        """把带包长的试包放进流钉住出口的 FIFO；返回包记录（可能已尾丢）。"""
        length = validate_packet_length(length)

        now = self.sim_time_ms
        queue = self._queues[flow.uplink]
        self._packet_seq += 1
        packet = PacketRecord(
            packet_id=self._packet_seq,
            key=flow.key,
            bucket=flow.bucket,
            uplink=flow.uplink,
            length=length,
            enqueued_at_ms=now,
        )

        # 未发完的包按整包计入 3000 字节容量；装不下就从队尾丢掉。
        if queue.unfinished_bytes + length > UPLINK_CAPACITY_BYTES:
            packet.status = "tail_dropped"
            packet.dropped_at_ms = now
            self.packets.append(packet)
            self._log_packet(packet, "tail_dropped", now)
            self._log(
                "packet_tail_dropped",
                f"包长 {length} 字节在 {flow.uplink} 尾丢："
                f"未发完 {queue.unfinished_bytes}/{UPLINK_CAPACITY_BYTES} 字节",
                {
                    "packet_id": packet.packet_id,
                    "bucket": flow.bucket,
                    "uplink": flow.uplink,
                    "length": length,
                    "unfinished_bytes": queue.unfinished_bytes,
                    "capacity_bytes": UPLINK_CAPACITY_BYTES,
                },
            )
            return packet.as_dict()

        duration = packet_transmit_duration_ms(length)
        start_at = max(now, queue.next_free_at_ms)
        finish_at = start_at + duration
        packet.status = "pending"
        packet.start_at_ms = start_at
        packet.finish_at_ms = finish_at

        queue.unfinished_bytes += length
        queue.pending_packets += 1
        queue.next_free_at_ms = finish_at
        self.packets.append(packet)
        self._active_packets[packet.packet_id] = packet
        self._log_packet(packet, "enqueued", now)
        self._log(
            "packet_enqueued",
            f"包长 {length} 字节进入 {flow.uplink} 队列（桶 {flow.bucket}），"
            f"预计 t={finish_at}ms 发完",
            {
                "packet_id": packet.packet_id,
                "bucket": flow.bucket,
                "uplink": flow.uplink,
                "length": length,
                "start_at_ms": start_at,
                "finish_at_ms": finish_at,
                "unfinished_bytes": queue.unfinished_bytes,
            },
        )
        return packet.as_dict()

    # ----------------------------------------------------------- 试算新表
    def _compute_plan_locked(self, targets: Dict[str, int]) -> dict:
        """根据目标份额计算迁移方案；不修改任何状态。

        可行性条件：每个需要让出桶的上联，其名下当前的空桶（无活动流且无
        未发完包）数都不少于让出席位。
        """
        current = self._current_counts_locked()
        occupancy = self._occupancy_locked()

        needs_out = {u: max(0, current[u] - targets[u]) for u in UPLINKS}
        needs_in = {u: max(0, targets[u] - current[u]) for u in UPLINKS}

        empty_buckets: Dict[str, List[int]] = {u: [] for u in UPLINKS}
        for bucket, uplink in enumerate(self.table):
            if occupancy[bucket] == 0:
                empty_buckets[uplink].append(bucket)

        shortfall = {
            u: max(0, needs_out[u] - len(empty_buckets[u])) for u in UPLINKS
        }
        feasible = all(value == 0 for value in shortfall.values())

        per_uplink = []
        for u in UPLINKS:
            per_uplink.append(
                {
                    "uplink": u,
                    "current": current[u],
                    "target": targets[u],
                    "need_out": needs_out[u],
                    "empty_available": len(empty_buckets[u]),
                    "shortfall": shortfall[u],
                    "need_in": needs_in[u],
                }
            )

        migrations: List[dict] = []
        if feasible:
            # 从每个让出席位的上联按桶号从小到大取空桶，保证结果确定可复现
            freed: List[int] = []
            for u in UPLINKS:
                chosen = sorted(empty_buckets[u])[: needs_out[u]]
                for bucket in chosen:
                    freed.append(bucket)
                    migrations.append(
                        {"bucket": bucket, "from_uplink": u, "to_uplink": None}
                    )
            # 按桶号顺序交给需要迁入的上联，依次填满各自份额
            freed.sort()
            migration_by_bucket = {m["bucket"]: m for m in migrations}
            cursor = 0
            for u in UPLINKS:
                for _ in range(needs_in[u]):
                    bucket = freed[cursor]
                    cursor += 1
                    migration_by_bucket[bucket]["to_uplink"] = u
            assert cursor == len(freed)

        return {
            "feasible": feasible,
            "targets": dict(targets),
            "current": current,
            "per_uplink": per_uplink,
            "shortfall": shortfall,
            "total_shortfall": sum(shortfall.values()),
            "migrations": migrations,
        }

    def _try_apply_pending_locked(self) -> Optional[dict]:
        """存在等待中的调整时重试；可行则原子切表并清空等待。"""
        if self.pending is None:
            return None
        targets = self.pending["targets"]
        plan = self._compute_plan_locked(targets)
        if not plan["feasible"]:
            self.pending["last_attempt_at"] = time.time()
            self.pending["last_attempt_at_ms"] = self.sim_time_ms
            return plan

        for migration in plan["migrations"]:
            self.table[migration["bucket"]] = migration["to_uplink"]
        self.pending = None
        self._log(
            "adjustment_applied",
            "目标份额已一次凑齐，桶表切换完成",
            {
                "targets": targets,
                "migrations": plan["migrations"],
                "at_ms": self.sim_time_ms,
            },
        )
        plan["applied"] = True
        return plan

    # ------------------------------------------------------------- 对外操作
    def dry_run(self, targets: Dict[str, int]) -> dict:
        with self._lock:
            plan = self._compute_plan_locked(targets)
            plan["applied"] = False
            return plan

    def submit_adjustment(self, targets: Dict[str, int]) -> dict:
        """提交新目标。有效目标立即替换旧的等待项，并立刻尝试切表。"""
        with self._lock:
            replaced = self.pending is not None
            self.pending = {
                "targets": dict(targets),
                "submitted_at": time.time(),
                "submitted_at_ms": self.sim_time_ms,
            }
            if replaced:
                self._log(
                    "adjustment_replaced",
                    "新的有效目标已替换等待中的调整，旧目标失效",
                    {"targets": dict(targets)},
                )
            else:
                self._log(
                    "adjustment_submitted",
                    "收到权重调整目标",
                    {"targets": dict(targets)},
                )
            plan = self._try_apply_pending_locked()
            assert plan is not None
            return {
                "applied": plan["feasible"],
                "replaced_pending": replaced,
                "plan": plan,
            }

    def send_first_packet(
        self, key: FlowKey, packet_length: Optional[int] = None
    ) -> dict:
        """首包：新流按现行表定桶并钉住；已存在的流返回其钉住信息。"""
        with self._lock:
            now = time.time()
            existing = self.flows.get(key)
            if existing is not None:
                existing.packets += 1
                existing.last_seen = now
                result = {
                    "kind": "first_packet",
                    "reused_existing_flow": True,
                    "flow": existing.as_dict(),
                }
                if packet_length is not None:
                    result["packet"] = self._enqueue_packet_locked(
                        existing, packet_length
                    )
                return result

            bucket = hash_bucket(key)
            uplink = self.table[bucket]
            was_empty = self._occupancy_locked()[bucket] == 0
            record = FlowRecord(
                key=key,
                bucket=bucket,
                uplink=uplink,
                created_at=now,
                packets=1,
                last_seen=now,
            )
            self.flows[key] = record
            self._log(
                "flow_created",
                f"新流进入桶 {bucket}，出口 {uplink}",
                {"bucket": bucket, "uplink": uplink},
            )

            result = {
                "kind": "first_packet",
                "reused_existing_flow": False,
                "flow": record.as_dict(),
            }
            if packet_length is not None:
                result["packet"] = self._enqueue_packet_locked(record, packet_length)

            retry_plan = None
            if was_empty and self.pending is not None:
                # 占用变化：空桶被占，等待中的方案可能因此凑不齐，需自动重试复核
                retry_plan = self._try_apply_pending_locked()
            result["retry_result"] = self._retry_summary(retry_plan)
            return result

    def send_continuation_packet(
        self, key: FlowKey, packet_length: Optional[int] = None
    ) -> dict:
        """续包：流必须已存在；始终返回首包钉住的桶与出口。"""
        with self._lock:
            record = self.flows.get(key)
            if record is None:
                raise FlowNotFoundError(key)
            record.packets += 1
            record.last_seen = time.time()
            result = {
                "kind": "continuation_packet",
                "flow": record.as_dict(),
            }
            if packet_length is not None:
                # 带包长的续包同样按首包钉住的出口入队
                result["packet"] = self._enqueue_packet_locked(record, packet_length)
            return result

    def end_flow(self, key: FlowKey) -> dict:
        """结束指定流；流结束后队列里的包仍从原出口发完。

        只有桶真正变空（无活动流且无未发完包）才立即自动重试；若仍有包在
        队列中，则等这些包发完后再由 ``advance_time`` 触发重试。
        """
        with self._lock:
            record = self.flows.pop(key, None)
            if record is None:
                raise FlowNotFoundError(key)
            bucket = record.bucket
            occupancy = self._occupancy_locked()
            became_empty = occupancy[bucket] == 0
            pending_in_bucket = self._pending_packet_occupancy_locked()[bucket]
            self._log(
                "flow_ended",
                f"流结束，离开桶 {bucket}（出口 {record.uplink}）",
                {
                    "bucket": bucket,
                    "became_empty": became_empty,
                    "unfinished_packets_in_bucket": pending_in_bucket,
                },
            )
            retry_plan = None
            if became_empty and self.pending is not None:
                retry_plan = self._try_apply_pending_locked()
            return {
                "kind": "flow_ended",
                "ended_flow": record.as_dict(),
                "bucket_became_empty": became_empty,
                "unfinished_packets_in_bucket": pending_in_bucket,
                "retry_result": self._retry_summary(retry_plan),
            }

    # --------------------------------------------------------------- 时间推进
    def advance_time(self, ms: int) -> dict:
        """按毫秒推进仿真时钟，并按时刻处理队列发包与等待调整的重试。

        处理顺序严格按时刻分组：先把同一时刻发完的包全部释放，再对该批造成
        的占用变化重试一次等待中的调整。实现只依赖仿真时钟与队列状态，不读
        墙钟，因此一次快进与逐毫秒分步推进同一时段结果完全一致。
        """
        if isinstance(ms, bool) or not isinstance(ms, int) or ms < 0:
            raise ValueError("推进毫秒数必须是非负整数")
        with self._lock:
            from_ms = self.sim_time_ms
            target_ms = from_ms + ms
            completions: List[dict] = []
            applied_at_ms: Optional[int] = None
            last_retry: Optional[dict] = None

            while True:
                due = [
                    packet
                    for packet in self._active_packets.values()
                    if packet.finish_at_ms is not None
                    and packet.finish_at_ms <= target_ms
                ]
                if not due:
                    break

                batch_ms = min(packet.finish_at_ms for packet in due)
                self.sim_time_ms = batch_ms
                batch = sorted(
                    (
                        packet
                        for packet in self._active_packets.values()
                        if packet.finish_at_ms == batch_ms
                    ),
                    key=lambda packet: packet.packet_id,
                )

                # 同一时刻发完的包全部释放后再触发重试
                for packet in batch:
                    queue = self._queues[packet.uplink]
                    packet.status = "finished"
                    queue.unfinished_bytes -= packet.length
                    queue.pending_packets -= 1
                    self._active_packets.pop(packet.packet_id, None)
                    self._log_packet(packet, "finished", batch_ms)
                    completions.append(packet.as_dict())

                if self.pending is not None:
                    plan = self._try_apply_pending_locked()
                    last_retry = self._retry_summary(plan)
                    if plan is not None and plan["feasible"]:
                        applied_at_ms = batch_ms

            self.sim_time_ms = target_ms
            return {
                "advanced_ms": ms,
                "from_ms": from_ms,
                "to_ms": target_ms,
                "sim_time_ms": target_ms,
                "completions": completions,
                "completed_count": len(completions),
                "applied_at_ms": applied_at_ms,
                "retry_result": last_retry,
            }

    @staticmethod
    def _retry_summary(plan: Optional[dict]) -> Optional[dict]:
        if plan is None:
            return None
        return {
            "applied": plan["feasible"],
            "total_shortfall": plan["total_shortfall"],
            "shortfall": plan["shortfall"],
            "migrations": plan["migrations"],
        }

    # ---------------------------------------------------------------- 快照
    def snapshot(self) -> dict:
        with self._lock:
            flow_occ = self._flow_occupancy_locked()
            packet_occ = self._pending_packet_occupancy_locked()
            occupancy = [flow_occ[i] + packet_occ[i] for i in range(BUCKET_COUNT)]
            buckets = [
                {
                    "index": i,
                    "uplink": self.table[i],
                    "active_flows": flow_occ[i],
                    "unfinished_packets": packet_occ[i],
                    "occupied": occupancy[i] > 0,
                }
                for i in range(BUCKET_COUNT)
            ]
            flows = [record.as_dict() for record in self.flows.values()]
            counts = self._current_counts_locked()

            queues = []
            for uplink in UPLINKS:
                queue = self._queues[uplink]
                queues.append(
                    {
                        "uplink": uplink,
                        "unfinished_bytes": queue.unfinished_bytes,
                        "capacity_bytes": UPLINK_CAPACITY_BYTES,
                        "unfinished_packets": queue.pending_packets,
                        "next_free_at_ms": (
                            queue.next_free_at_ms if queue.pending_packets > 0 else None
                        ),
                        "rate_bytes_per_ms": UPLINK_RATE_BYTES_PER_MS,
                    }
                )

            pending_view = None
            if self.pending is not None:
                plan = self._compute_plan_locked(self.pending["targets"])
                pending_view = {
                    "targets": self.pending["targets"],
                    "submitted_at": self.pending["submitted_at"],
                    "submitted_at_ms": self.pending.get("submitted_at_ms"),
                    "last_attempt_at": self.pending.get("last_attempt_at"),
                    "last_attempt_at_ms": self.pending.get("last_attempt_at_ms"),
                    "feasible": plan["feasible"],
                    "total_shortfall": plan["total_shortfall"],
                    "per_uplink": plan["per_uplink"],
                }

            return {
                "bucket_count": BUCKET_COUNT,
                "uplinks": list(UPLINKS),
                "counts": counts,
                "buckets": buckets,
                "active_flows": flows,
                "pending": pending_view,
                "sim_time_ms": self.sim_time_ms,
                "packet_settings": {
                    "min_bytes": PACKET_MIN_BYTES,
                    "max_bytes": PACKET_MAX_BYTES,
                    "capacity_bytes": UPLINK_CAPACITY_BYTES,
                    "rate_bytes_per_ms": UPLINK_RATE_BYTES_PER_MS,
                },
                "queues": queues,
                "packets": [packet.as_dict() for packet in self.packets],
                "packet_events": list(reversed(self.packet_events)),
                "events": list(reversed(self.events)),
            }

"""突发试包与仿真时钟的规则单测。"""

import pytest

from app.engine import (
    BUCKET_COUNT,
    PACKET_MAX_BYTES,
    PACKET_MIN_BYTES,
    UPLINK_CAPACITY_BYTES,
    ECMPEngine,
    InvalidPacketLengthError,
    hash_bucket,
    make_flow_key,
    packet_transmit_duration_ms,
)


def key(i, dst_port=443):
    return make_flow_key("10.0.0.1", "10.1.0.1", 20000 + i, dst_port, 6)


def keys_for_buckets(buckets, want):
    """穷举五元组，找出哈希桶落在 buckets 中的流键（每个桶一个）。"""
    found = {}
    i = 0
    while len(found) < want:
        k = key(i)
        b = hash_bucket(k)
        if b in buckets and b not in found:
            found[b] = k
        i += 1
        if i > 100000:
            raise RuntimeError("穷举不到足够的哈希桶")
    return found


def bucket_key(bucket, start=0):
    """找到一个哈希桶恰好为指定桶号的流键。"""
    i = start
    while True:
        k = key(i)
        if hash_bucket(k) == bucket:
            return k
        i += 1
        if i > 200000:
            raise RuntimeError(f"穷举不到桶 {bucket}")


@pytest.fixture()
def engine():
    return ECMPEngine()


def test_packet_duration_rounds_up():
    assert packet_transmit_duration_ms(1) == 1
    assert packet_transmit_duration_ms(100) == 1
    assert packet_transmit_duration_ms(101) == 2
    assert packet_transmit_duration_ms(1500) == 15
    assert packet_transmit_duration_ms(PACKET_MAX_BYTES) == 15


@pytest.mark.parametrize("length", [0, -1, 1501, 1.5, True])
def test_invalid_packet_length_rejected(engine, length):
    with pytest.raises(InvalidPacketLengthError):
        engine.send_first_packet(key(1), length)


def test_packet_without_length_does_not_enqueue(engine):
    out = engine.send_first_packet(key(1))
    assert "packet" not in out
    assert engine.snapshot()["packets"] == []
    assert engine.snapshot()["queues"][0]["unfinished_bytes"] == 0


def test_packet_enters_pinned_uplink_fifo_and_finishes_at_expected_time(engine):
    k = key(1)
    first = engine.send_first_packet(k, 1500)
    bucket = first["flow"]["bucket"]
    uplink = first["flow"]["uplink"]
    packet = first["packet"]
    assert packet["uplink"] == uplink
    assert packet["bucket"] == bucket
    assert packet["enqueued_at_ms"] == 0
    assert packet["start_at_ms"] == 0
    assert packet["finish_at_ms"] == 15
    assert packet["status"] == "pending"

    snap = engine.snapshot()
    queue = next(q for q in snap["queues"] if q["uplink"] == uplink)
    assert queue["unfinished_bytes"] == 1500
    assert queue["unfinished_packets"] == 1
    assert queue["next_free_at_ms"] == 15

    result = engine.advance_time(15)
    assert result["completed_count"] == 1
    assert result["completions"][0]["packet_id"] == packet["packet_id"]
    assert result["completions"][0]["finish_at_ms"] == 15
    snap = engine.snapshot()
    assert next(q for q in snap["queues"] if q["uplink"] == uplink)["unfinished_bytes"] == 0
    assert snap["packets"][0]["status"] == "finished"
    # 仿真时钟推进到目标时刻
    assert snap["sim_time_ms"] == 15


def test_queues_are_independent_per_uplink(engine):
    # 找两条分别钉在不同上联的流
    k1 = bucket_key(0)
    u1 = engine.table[0]
    k2 = None
    for b in range(BUCKET_COUNT):
        if engine.table[b] != u1:
            k2 = bucket_key(b)
            break
    assert k2 is not None

    p1 = engine.send_first_packet(k1, 1500)["packet"]
    p2 = engine.send_first_packet(k2, 1500)["packet"]
    assert p1["uplink"] != p2["uplink"]
    # 两个出口独立串行，均从 t=0 开始，因此同在 t=15ms 发完
    assert p1["finish_at_ms"] == 15
    assert p2["finish_at_ms"] == 15


def test_same_uplink_packets_are_serialized(engine):
    k = key(1)
    created = engine.send_first_packet(k, 500)
    p1 = created["packet"]
    p2 = engine.send_continuation_packet(k, 500)["packet"]
    p3 = engine.send_first_packet(k, 500)["packet"]  # 既有流再来一个带长首包
    assert p1["finish_at_ms"] == 5
    assert p2["start_at_ms"] == 5 and p2["finish_at_ms"] == 10
    assert p3["start_at_ms"] == 10 and p3["finish_at_ms"] == 15


def test_capacity_counts_unfinished_whole_packets_and_tail_drops(engine):
    k = key(1)
    engine.send_first_packet(k, 1500)
    engine.send_first_packet(k, 1500)  # 恰好 3000，仍放得下
    snap = engine.snapshot()
    queue = next(q for q in snap["queues"] if q["uplink"] == snap["active_flows"][0]["uplink"])
    assert queue["unfinished_bytes"] == UPLINK_CAPACITY_BYTES

    third = engine.send_first_packet(k, 1)["packet"]
    assert third["status"] == "tail_dropped"
    assert third["dropped_at_ms"] == 0
    # 尾丢包不占容量
    queue = next(q for q in engine.snapshot()["queues"] if q["uplink"] == queue["uplink"])
    assert queue["unfinished_bytes"] == UPLINK_CAPACITY_BYTES
    # 发完一个 1500 后又有空间
    engine.advance_time(15)
    fourth = engine.send_first_packet(k, 1500)["packet"]
    assert fourth["status"] == "pending"


def test_pending_packet_makes_bucket_unavailable_for_migration(engine):
    # 占满 uplink1 名下全部 22 个桶，目标要求 uplink1 让出全部 22 个桶
    u1_buckets = sorted(b for b, u in enumerate(engine.table) if u == "uplink1")
    flows = keys_for_buckets(set(u1_buckets), 22)
    for k in flows.values():
        engine.send_first_packet(k)

    targets = {"uplink1": 0, "uplink2": 32, "uplink3": 32}
    # 其中桶 b0 的流先发 1 字节试包（耗时 1ms），再结束全部 22 条流：
    # b0 仍被未发完的包占着，其余 21 个桶已空。
    engine.send_continuation_packet(flows[u1_buckets[0]], 1)
    for k in flows.values():
        engine.end_flow(k)

    plan = engine.dry_run(targets)
    row = next(r for r in plan["per_uplink"] if r["uplink"] == "uplink1")
    assert row["need_out"] == 22
    assert row["empty_available"] == 21 and row["shortfall"] == 1
    assert plan["feasible"] is False

    # 包发完后桶才真正空出来
    engine.advance_time(1)
    plan = engine.dry_run(targets)
    assert plan["feasible"] is True


def test_end_flow_keeps_packets_then_retry_after_completion(engine):
    """队满尾丢与结束流后排空切表的组合场景。"""
    u1_buckets = sorted(b for b, u in enumerate(engine.table) if u == "uplink1")
    occupied = u1_buckets[:13]
    flows = keys_for_buckets(set(occupied), 13)
    for k in flows.values():
        engine.send_first_packet(k)

    # 目标要求 uplink1 让出 12 个桶；当前 22-13 = 9 个空桶，缺口 3
    targets = {"uplink1": 10, "uplink2": 30, "uplink3": 24}
    result = engine.submit_adjustment(targets)
    assert result["applied"] is False
    assert engine.snapshot()["pending"]["total_shortfall"] == 3

    # 其中 1 个桶的流先发 1500 字节试包（耗时 15ms），再结束流：桶仍被包占用
    packet_bucket = occupied[12]
    packet = engine.send_continuation_packet(flows[packet_bucket], 1500)["packet"]
    assert packet["finish_at_ms"] == 15
    out = engine.end_flow(flows[packet_bucket])
    assert out["bucket_became_empty"] is False
    assert out["unfinished_packets_in_bucket"] == 1

    # 另外两个桶正常结束，释放后仍差 1 个
    for bucket in occupied[0:2]:
        out = engine.end_flow(flows[bucket])
        assert out["bucket_became_empty"] is True
        assert out["retry_result"]["applied"] is False
    assert engine.snapshot()["pending"]["total_shortfall"] == 1

    # 包发完的时刻正好释放最后一个桶，自动切表
    before = engine.snapshot()["counts"]
    assert before["uplink1"] == 22
    advanced = engine.advance_time(16)
    assert advanced["completed_count"] == 1
    assert advanced["applied_at_ms"] == 15
    snap = engine.snapshot()
    assert snap["pending"] is None
    assert snap["counts"] == {"uplink1": 10, "uplink2": 30, "uplink3": 24}
    assert snap["packets"][0]["status"] == "finished"
    migrations = engine.events[-1]["detail"]["migrations"]
    assert engine.events[-1]["type"] == "adjustment_applied"
    assert engine.events[-1]["detail"]["at_ms"] == 15
    assert len(migrations) == 12


def test_same_time_completions_all_release_then_retry_once(engine):
    # 目标要求 u1 让出全部 22 个、u2 让出全部 21 个桶；这两个上联全被占满。
    # 其中 u1 的 1 个桶与 u2 的 1 个桶各有一个 1500 字节包，恰在 t=15ms 同时发完。
    u1_buckets = sorted(b for b, u in enumerate(engine.table) if u == "uplink1")
    u2_buckets = sorted(b for b, u in enumerate(engine.table) if u == "uplink2")
    targets = {"uplink1": 0, "uplink2": 0, "uplink3": 64}

    flows = keys_for_buckets(set(u1_buckets) | set(u2_buckets), len(u1_buckets) + len(u2_buckets))
    for k in flows.values():
        engine.send_first_packet(k)
    engine.submit_adjustment(targets)
    pending = engine.snapshot()["pending"]
    assert pending["total_shortfall"] == len(u1_buckets) + len(u2_buckets)

    # 两个桶的流各放一个 1500 字节包（同为 t=15ms 发完），再结束全部流
    engine.send_continuation_packet(flows[u1_buckets[0]], 1500)
    engine.send_continuation_packet(flows[u2_buckets[0]], 1500)
    for k in flows.values():
        engine.end_flow(k)
    assert engine.snapshot()["pending"]["total_shortfall"] == 2

    advanced = engine.advance_time(20)
    # 同一时刻的两个包都释放后才切表，切表时刻就是 15ms
    assert advanced["completed_count"] == 2
    assert {p["uplink"] for p in advanced["completions"]} == {"uplink1", "uplink2"}
    assert advanced["applied_at_ms"] == 15
    snap = engine.snapshot()
    assert snap["pending"] is None
    assert snap["counts"] == targets
    applied_events = [e for e in snap["events"] if e["type"] == "adjustment_applied"]
    assert len(applied_events) == 1
    assert applied_events[0]["detail"]["at_ms"] == 15


def _setup_pending_with_queued_packet():
    engine = ECMPEngine()
    # 目标要求 uplink1 让出全部 22 个桶，先把 22 个桶全部占住。
    # 其中 21 个桶通过结束流立刻空出，最后 1 个桶等队列里的包发完（t=8ms）才释放。
    u1_buckets = sorted(b for b, u in enumerate(engine.table) if u == "uplink1")
    flows = keys_for_buckets(set(u1_buckets), 22)
    for k in flows.values():
        engine.send_first_packet(k)
    engine.submit_adjustment({"uplink1": 0, "uplink2": 32, "uplink3": 32})
    assert engine.snapshot()["pending"]["total_shortfall"] == 22
    engine.send_continuation_packet(flows[u1_buckets[0]], 750)
    for k in flows.values():
        engine.end_flow(k)
    assert engine.snapshot()["pending"]["total_shortfall"] == 1
    return engine


def test_fast_forward_matches_stepwise():
    """没有新操作插入时，一次快进与逐毫秒分步结果一致。"""
    fast = _setup_pending_with_queued_packet()
    step = _setup_pending_with_queued_packet()

    fast_result = fast.advance_time(20)
    step_completions = []
    step_applied = None
    for _ in range(20):
        r = step.advance_time(1)
        step_completions.extend(r["completions"])
        if r["applied_at_ms"] is not None:
            step_applied = r["applied_at_ms"]

    assert fast.sim_time_ms == step.sim_time_ms == 20
    assert fast_result["completions"] == step_completions
    assert fast_result["applied_at_ms"] == step_applied == 8
    assert fast.table == step.table
    assert fast.snapshot()["counts"] == step.snapshot()["counts"]
    assert fast.snapshot()["packets"] == step.snapshot()["packets"]
    assert fast.snapshot()["packet_events"] == step.snapshot()["packet_events"]

    # 不跨过任何时刻的推进（0ms）不改变状态
    assert fast.advance_time(0)["completed_count"] == 0
    assert fast.snapshot()["sim_time_ms"] == 20


def test_pinned_uplink_survives_table_switch_for_later_packets(engine):
    k = bucket_key(0)
    first = engine.send_first_packet(k, 500)
    old_uplink = first["flow"]["uplink"]
    # 让桶 0 所在上联让出 1 个桶：桶 0 有活动流，不会迁移
    targets = {"uplink1": 21, "uplink2": 21, "uplink3": 22}
    result = engine.submit_adjustment(targets)
    assert result["applied"] is True
    assert engine.table[0] == old_uplink
    # 续包（哪怕带包长）仍从首包钉住的出口入队，并按该出口队列排队
    cont = engine.send_continuation_packet(k, 500)["packet"]
    assert cont["uplink"] == old_uplink
    assert cont["start_at_ms"] == first["packet"]["finish_at_ms"]

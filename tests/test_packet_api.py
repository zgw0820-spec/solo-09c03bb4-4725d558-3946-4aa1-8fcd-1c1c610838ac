"""突发试包与仿真时钟的 HTTP 集成测。"""

import pytest
from fastapi.testclient import TestClient

import app.main as main_module
from app.engine import ECMPEngine
from app.main import app

client = TestClient(app)


@pytest.fixture(autouse=True)
def fresh_engine():
    """每个用例使用干净的引擎，避免仿真时钟与队列跨用例污染。"""
    main_module.engine = ECMPEngine()
    yield
    main_module.engine = ECMPEngine()


def tuple_payload(i, dst_port=443, packet_length=None):
    payload = {
        "src_ip": "10.0.0.1",
        "dst_ip": "10.1.0.1",
        "src_port": 40000 + i,
        "dst_port": dst_port,
        "protocol": 6,
    }
    if packet_length is not None:
        payload["packet_length"] = packet_length
    return payload


def flow_key_of(payload):
    return (
        payload["src_ip"],
        payload["dst_ip"],
        payload["src_port"],
        payload["dst_port"],
        payload["protocol"],
    )


def test_advance_validates_ms():
    assert client.post("/api/time/advance", json={"ms": -1}).status_code == 422
    assert client.post("/api/time/advance", json={"ms": True}).status_code == 422
    assert client.post("/api/time/advance", json={"ms": 1.5}).status_code == 422
    assert client.post("/api/time/advance", json={"ms": "x"}).status_code == 422


def test_packet_length_validation():
    base = tuple_payload(1)
    for length in (0, 1501):
        bad = dict(base, packet_length=length)
        assert client.post("/api/flows/first-packet", json=bad).status_code == 422
    assert client.post(
        "/api/flows/first-packet", json=dict(base, packet_length=True)
    ).status_code == 422
    # 留空照常试流，不进队列
    ok = client.post("/api/flows/first-packet", json=base)
    assert ok.status_code == 200
    assert "packet" not in ok.json()
    assert client.get("/api/state").json()["packets"] == []


def test_packet_flow_over_http():
    payload = tuple_payload(2, packet_length=1500)
    first = client.post("/api/flows/first-packet", json=payload).json()
    packet = first["packet"]
    assert packet["status"] == "pending"
    assert packet["uplink"] == first["flow"]["uplink"]
    assert packet["finish_at_ms"] == 15

    cont = client.post("/api/flows/continuation-packet", json=payload).json()
    assert cont["packet"]["start_at_ms"] == 15
    assert cont["packet"]["finish_at_ms"] == 30

    state = client.get("/api/state").json()
    assert state["sim_time_ms"] == 0
    queue = next(q for q in state["queues"] if q["uplink"] == packet["uplink"])
    assert queue["unfinished_bytes"] == 3000

    adv = client.post("/api/time/advance", json={"ms": 15}).json()
    assert adv["completed_count"] == 1
    assert adv["completions"][0]["finish_at_ms"] == 15
    assert client.get("/api/state").json()["sim_time_ms"] == 15

    # 结束流后，队列里的剩余包仍从原出口发完
    end = client.post("/api/flows/end", json=payload).json()
    assert end["bucket_became_empty"] is False
    assert end["unfinished_packets_in_bucket"] == 1
    adv = client.post("/api/time/advance", json={"ms": 15}).json()
    assert adv["completed_count"] == 1
    assert adv["completions"][0]["finish_at_ms"] == 30
    state = client.get("/api/state").json()
    assert state["buckets"][packet["bucket"]]["occupied"] is False


def test_tail_drop_and_queue_full():
    payload = tuple_payload(3, packet_length=1500)
    client.post("/api/flows/first-packet", json=payload)
    client.post("/api/flows/continuation-packet", json=payload)
    third = client.post("/api/flows/continuation-packet", json=payload).json()
    assert third["packet"]["status"] == "tail_dropped"
    state = client.get("/api/state").json()
    queue = next(q for q in state["queues"] if q["uplink"] == third["packet"]["uplink"])
    assert queue["unfinished_bytes"] == 3000
    events = [e for e in state["packet_events"] if e["event"] == "tail_dropped"]
    assert len(events) == 1 and events[0]["sim_ms"] == 0
    # 发完一批后再入队就能成功
    client.post("/api/time/advance", json={"ms": 15})
    fourth = client.post("/api/flows/continuation-packet", json=payload).json()
    assert fourth["packet"]["status"] == "pending"


@pytest.mark.parametrize("step_ms", [1, 5, 30])
def test_fast_forward_matches_stepwise_with_pending_adjustment(step_ms):
    """一次快进与按 step_ms 分步推进，发完与切表时刻一致（无新操作插入）。"""
    engine = main_module.engine
    payload = tuple_payload(4, packet_length=1500)

    def run(total_ms, step):
        main_module.engine = ECMPEngine()
        e = main_module.engine
        e.send_first_packet(flow_key_of(payload), 1500)
        e.submit_adjustment({"uplink1": 22, "uplink2": 20, "uplink3": 22})
        e.end_flow(flow_key_of(payload))
        completions, applied = [], None
        elapsed = 0
        while elapsed < total_ms:
            n = min(step, total_ms - elapsed)
            result = e.advance_time(n)
            completions.extend(result["completions"])
            if result["applied_at_ms"] is not None:
                applied = result["applied_at_ms"]
            elapsed += n
        return completions, applied, e.sim_time_ms, e.table

    fast = run(30, 30)
    stepwise = run(30, step_ms)
    assert fast == stepwise
    assert fast[0][0]["finish_at_ms"] == 15
    assert fast[2] == 30
    engine = main_module.engine
    assert engine is not None

"""API 级自测：/docs 中的 /diagnose 路由、响应模型与 422 校验。"""

from fastapi.testclient import TestClient

from app.main import app

client = TestClient(app)


def body(**overrides):
    base = {
        "threshold": 1000,
        "silence": 10,
        "alert_duration": 20,
        "end": 100,
        "packets": [
            {"id": "a", "egress": "A", "queue": 0, "enqueue_time": 0,
             "next_hop_egress": "B", "next_hop_queue": 0},
            {"id": "b", "egress": "B", "queue": 0, "enqueue_time": 0,
             "next_hop_egress": "C", "next_hop_queue": 0},
            {"id": "c", "egress": "C", "queue": 0, "enqueue_time": 0,
             "next_hop_egress": "A", "next_hop_queue": 0},
        ],
        "pauses": [
            {"egress": "A", "queue": 0, "time": 0, "duration": 200},
            {"egress": "B", "queue": 0, "time": 0, "duration": 200},
            {"egress": "C", "queue": 0, "time": 0, "duration": 200},
        ],
    }
    base.update(overrides)
    return base


def test_openapi_contains_diagnose():
    spec = client.get("/openapi.json").json()
    assert "/diagnose" in spec["paths"]
    assert "/simulate" in spec["paths"]  # 原有接口保持不变


def test_diagnose_full_flow_alert():
    r = client.post("/diagnose", json=body())
    assert r.status_code == 200
    data = r.json()
    assert data["triggered"] is True
    assert data["alerts"][0]["first_alert_time"] == 20
    assert [(n["egress"], n["queue"]) for n in data["alerts"][0]["cycle"]] == [
        ("A", 0), ("B", 0), ("C", 0),
    ]
    assert len(data["final_waiting_edges"]) == 3
    assert data["end"] == 100 and data["alert_duration"] == 20


def test_diagnose_no_alert_case():
    # t=10 对 A 解停，闭环在满 20ms 告警时长前断裂，不告警。
    r = client.post(
        "/diagnose",
        json=body(
            end=90,
            pauses=[
                {"egress": "A", "queue": 0, "time": 0, "duration": 50},
                {"egress": "B", "queue": 0, "time": 0, "duration": 50},
                {"egress": "C", "queue": 0, "time": 0, "duration": 50},
                {"egress": "A", "queue": 0, "time": 10, "duration": 0},
            ],
        ),
    )
    assert r.status_code == 200
    d = r.json()
    assert d["triggered"] is False
    assert d["alerts"] == []
    assert "未触发告警" in d["message"]


def test_diagnose_rejects_float_time():
    r = client.post("/diagnose", json=body(alert_duration=20.5))
    assert r.status_code == 422


def test_diagnose_rejects_self_next_hop():
    bad = body()
    bad["packets"][0]["next_hop_egress"] = "A"
    bad["packets"][0]["next_hop_queue"] = 0
    r = client.post("/diagnose", json=bad)
    assert r.status_code == 422


def test_index_advertises_diagnose_example():
    payload = client.get("/").json()
    assert "diagnose_example_payload" in payload

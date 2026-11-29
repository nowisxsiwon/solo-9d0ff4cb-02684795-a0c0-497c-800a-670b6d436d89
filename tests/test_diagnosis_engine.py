"""诊断引擎自测：等待图构建、闭环连续计时、告警到点与长空档事件跳变。"""

import pytest

from app.diagnosis_engine import diagnose
from app.diagnosis_models import DiagnosisRequest


def build(threshold, silence, alert_duration, end, packets=(), pauses=()):
    return DiagnosisRequest.model_validate(
        {
            "threshold": threshold,
            "silence": silence,
            "alert_duration": alert_duration,
            "end": end,
            "packets": list(packets),
            "pauses": list(pauses),
        }
    )


def pk(pid, egress, queue, t, nh_egress=None, nh_queue=None):
    item = {"id": pid, "egress": egress, "queue": queue, "enqueue_time": t}
    if nh_egress is not None:
        item["next_hop_egress"] = nh_egress
        item["next_hop_queue"] = nh_queue
    return item


def pz(egress, queue, time, duration):
    return {"egress": egress, "queue": queue, "time": time, "duration": duration}


# 三出口闭环的标准构造：A.0 -> B.0 -> C.0 -> A.0
def cycle_packets(t=0):
    return [
        pk("a", "A", 0, t, "B", 0),
        pk("b", "B", 0, t, "C", 0),
        pk("c", "C", 0, t, "A", 0),
    ]


def cycle_pauses(t=0, duration=1000):
    return [
        pz("A", 0, t, duration),
        pz("B", 0, t, duration),
        pz("C", 0, t, duration),
    ]


def test_cycle_alert_fires_when_continuous_for_alert_duration():
    """闭环自 t=0 连续存在，告警时长 20，应在 t=20 首次告警，环按等待方向排列。"""
    res = diagnose(build(1000, 10, 20, 100, cycle_packets(0), cycle_pauses(0, 200)))
    assert res["triggered"] is True
    assert len(res["alerts"]) == 1
    alert = res["alerts"][0]
    assert alert["first_alert_time"] == 20
    assert alert["formed_at"] == 0
    # 规范化后从最小节点 A 起，按等待方向 A->B->C->(A)。
    assert [(n["egress"], n["queue"]) for n in alert["cycle"]] == [
        ("A", 0),
        ("B", 0),
        ("C", 0),
    ]
    # 终点当刻闭环仍成立，边与最终闭环都应保留。
    assert res["final_cycles"] == [
        [{"egress": "A", "queue": 0}, {"egress": "B", "queue": 0},
         {"egress": "C", "queue": 0}]
    ]
    assert len(res["final_waiting_edges"]) == 3


def test_no_alert_when_cycle_breaks_before_duration():
    """闭环在满告警时长前被一次解停打破，不告警；之后不再恢复则最终无闭环。"""
    # t=10 对 A 解停：a 发出，A.0->B.0 边消失，闭环断裂；B、C 暂停持续到终点之后。
    pauses = cycle_pauses(0, 200) + [pz("A", 0, 10, 0)]
    res = diagnose(build(1000, 10, 20, 100, cycle_packets(0), pauses))
    assert res["triggered"] is False
    assert res["alerts"] == []
    assert res["final_cycles"] == []
    # A 的报文已发出，B、C 仍暂停待发但不再成环（两条悬空边）。
    assert len(res["final_waiting_edges"]) == 2
    assert "未触发告警" in res["message"]


def test_cycle_reforms_resets_timer():
    """闭环断裂后重新形成：连续计时清零重算，首次告警按新的形成时刻起算。"""
    # t=0 成环；t=10 解停 A（断裂，a 发出）；t=30 新报文 a2 入队并重新暂停 A，闭环重建；
    # 告警时长 20 => 重建后 t=50 才告警（而非 t=20）。
    packets = cycle_packets(0) + [pk("a2", "A", 0, 30, "B", 0)]
    pauses = cycle_pauses(0, 1000) + [
        pz("A", 0, 10, 0),
        pz("A", 0, 30, 1000),
    ]
    res = diagnose(build(1000, 10, 20, 100, packets, pauses))
    assert res["triggered"] is True
    assert len(res["alerts"]) == 1
    assert res["alerts"][0]["formed_at"] == 30
    assert res["alerts"][0]["first_alert_time"] == 50


def test_alert_inside_long_gap_via_event_jump():
    """长空档按事件跳过：空档内部达到告警时长也要记下，不逐毫秒扫描。"""
    # 全部事件集中在 t=0，下一输入在 t=9_999_999；闭环 t=0 形成，t=20 必须在空档内告警。
    packets = cycle_packets(0) + [pk("late", "A", 1, 9_999_999)]
    pauses = cycle_pauses(0, 10_000_000)
    res = diagnose(build(1_000_000, 0, 20, 10_000_000, packets, pauses))
    assert len(res["alerts"]) == 1
    assert res["alerts"][0]["first_alert_time"] == 20


def test_watchdog_isolation_breaks_cycle_and_drops_packets():
    """看门狗隔离先于告警发生：隔离丢包使等待边消失，闭环不告警。"""
    # 阈值 10、告警 20：t=10 三个队列同时隔离，积压全丢，闭环在 t=10 断裂。
    res = diagnose(build(10, 5, 20, 100, cycle_packets(0), cycle_pauses(0, 50)))
    assert res["triggered"] is False
    assert res["alerts"] == []
    assert res["final_cycles"] == []
    # 报文作为隔离积压被丢弃后退出等待关系，终点不存在任何等待边。
    assert res["final_waiting_edges"] == []
    assert "未触发告警" in res["message"]


def test_packets_without_next_hop_do_not_form_edges():
    """未注明下一跳的报文即使因暂停待发也不形成等待关系。"""
    packets = [
        pk("a", "A", 0, 0),  # 无下一跳
        pk("b", "B", 0, 0, "C", 0),
        pk("c", "C", 0, 0, "B", 0),  # B<->C 两节点互等
    ]
    pauses = [pz("A", 0, 0, 200), pz("B", 0, 0, 200), pz("C", 0, 0, 200)]
    res = diagnose(build(1000, 10, 20, 100, packets, pauses))
    assert res["triggered"] is True
    # 只有 B、C 构成闭环；A 不出现在任何边或环里。
    ring = {(n["egress"], n["queue"]) for n in res["alerts"][0]["cycle"]}
    assert ring == {("B", 0), ("C", 0)}
    srcs = {e["from_egress"] for e in res["final_waiting_edges"]}
    assert "A" not in srcs


def test_self_loop_is_a_valid_cycle():
    """自环（队列等待同出口另一队列，报文绕回自身节点的退化情形由校验禁止；
    这里构造单节点自等待需借助同节点下一跳——模型禁止指向自身，故验证校验拦截）。"""
    with pytest.raises(Exception):
        DiagnosisRequest.model_validate(
            {
                "threshold": 100,
                "silence": 10,
                "alert_duration": 20,
                "end": 100,
                "packets": [pk("a", "A", 0, 0, "A", 0)],
                "pauses": [pz("A", 0, 0, 50)],
            }
        )


def test_cycle_still_present_at_end_but_not_mature_no_alert():
    """终点当刻闭环仍成立但未满告警时长：不告警，并在 message 说明。"""
    # t=80 才成环，end=90，只持续 10 < 20。
    res = diagnose(build(1000, 10, 20, 90, cycle_packets(80), cycle_pauses(80, 50)))
    assert res["triggered"] is False
    assert res["alerts"] == []
    assert len(res["final_cycles"]) == 1
    assert "未连续存在满" in res["message"]


def test_alert_exactly_at_end_is_reported():
    """到点时刻恰好等于演练终点：闭环仍成立，应在终点当刻告警。"""
    # t=70 成环，alert=20，end=90 => t=90 到点且仍成立。
    res = diagnose(build(1000, 10, 20, 90, cycle_packets(70), cycle_pauses(70, 50)))
    assert res["triggered"] is True
    assert res["alerts"][0]["first_alert_time"] == 90


def test_maturity_after_end_not_alerted():
    """预计到点晚于演练终点：不告警。"""
    # t=80 成环，alert=20，到点 t=100 > end=95。
    res = diagnose(build(1000, 10, 20, 95, cycle_packets(80), cycle_pauses(80, 50)))
    assert res["triggered"] is False
    assert res["alerts"] == []
    assert len(res["final_cycles"]) == 1


def test_dispatched_and_dropped_packets_leave_waiting():
    """发出的报文退出等待：解停后报文发出，对应边消失；悬空边不构成环。"""
    # t=0 三节点成环；t=15 解停 B，b 发出；B.0->C.0 边消失，A、C 边悬空。
    pauses = cycle_pauses(0, 200) + [pz("B", 0, 15, 0)]
    res = diagnose(build(1000, 10, 20, 100, cycle_packets(0), pauses))
    assert res["triggered"] is False
    edge_pairs = {(e["from_egress"], e["to_egress"]) for e in res["final_waiting_edges"]}
    assert edge_pairs == {("A", "B"), ("C", "A")}  # B->C 随 b 发出而消失


def test_integer_millisecond_enforced():
    """时间字段必须是整数毫秒，浮点一律拒绝。"""
    with pytest.raises(Exception):
        DiagnosisRequest.model_validate(
            {
                "threshold": 100,
                "silence": 10,
                "alert_duration": 20,
                "end": 100.5,
                "packets": [],
                "pauses": [],
            }
        )


def test_input_after_end_and_duplicate_id_rejected():
    with pytest.raises(Exception):
        DiagnosisRequest.model_validate(
            {
                "threshold": 100, "silence": 10, "alert_duration": 20, "end": 10,
                "packets": [pk("a", "A", 0, 11, "B", 0)],
                "pauses": [],
            }
        )
    with pytest.raises(Exception):
        DiagnosisRequest.model_validate(
            {
                "threshold": 100, "silence": 10, "alert_duration": 20, "end": 10,
                "packets": [
                    pk("a", "A", 0, 1, "B", 0),
                    pk("a", "A", 1, 2, "B", 1),
                ],
                "pauses": [],
            }
        )


def test_conflicting_next_hop_in_same_queue_rejected():
    """同一出口队列的待发报文注明不同下一跳：语义冲突，拒绝。"""
    with pytest.raises(Exception):
        DiagnosisRequest.model_validate(
            {
                "threshold": 100, "silence": 10, "alert_duration": 20, "end": 100,
                "packets": [
                    pk("a1", "A", 0, 0, "B", 0),
                    pk("a2", "A", 0, 1, "C", 0),
                ],
                "pauses": [pz("A", 0, 0, 50)],
            }
        )


def test_same_moment_unpause_beats_isolation_in_diagnosis():
    """原口径保留：暂停到期恰好等于阈值时刻时先解停，不隔离，报文发出、闭环不成立。"""
    # 阈值 10，暂停 duration=10 => t=10 解停与阈值撞车，解停优先，a/b/c 同刻发出。
    res = diagnose(build(10, 5, 20, 50, cycle_packets(0), cycle_pauses(0, 10)))
    assert res["triggered"] is False
    assert res["final_waiting_edges"] == []
    assert res["final_cycles"] == []


def test_dangling_edge_to_unmodeled_target_is_safe():
    """下一跳指向从未出现过的出口队列：边悬空，不产生环也不报错。"""
    packets = [pk("a", "A", 0, 0, "Z", 9)]
    pauses = [pz("A", 0, 0, 200)]
    res = diagnose(build(1000, 10, 20, 100, packets, pauses))
    assert res["triggered"] is False
    assert res["final_cycles"] == []
    assert res["final_waiting_edges"] == [
        {"from_egress": "A", "from_queue": 0, "to_egress": "Z", "to_queue": 9}
    ]

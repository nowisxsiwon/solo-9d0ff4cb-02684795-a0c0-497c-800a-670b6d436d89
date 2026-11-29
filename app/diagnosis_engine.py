"""出口队列等待闭环诊断引擎（离散事件驱动，时间全部为整数毫秒）。

在单出口 PFC 看门狗演练规则（见 engine.py）之上做两件事：
1. 把「同一出口两条队列」泛化为任意「出口 × 队列」节点，处置规则保持原口径
   （同刻先输入、后判定隔离/恢复、再处置报文；暂停覆盖；隔离丢包与静默恢复）；
2. 每个事件时刻各出口队列处置完毕后构建等待图——只有「因暂停仍待发」且注明下一跳的
   报文才形成等待边；枚举图中的简单闭环，按闭环身份（规范化节点环）跟踪其连续存在
   时长，同一闭环连续存在满 alert_duration 且到点仍成立才产生首次告警。

长间隔按事件跳变：除输入事件与队列内部事件（暂停到期 / 达隔离阈值 / 静默期满）外，
把每个在跟闭环的「预计到点时刻 formed_at + alert_duration」也作为候选事件，
因此空档内部达到告警时长也会被记下，绝不逐毫秒扫描。
"""

from __future__ import annotations

from collections import deque
from dataclasses import dataclass, field

from .diagnosis_models import DiagnosisRequest, DiagPacketIn, DiagPauseIn


@dataclass
class DiagPacket:
    id: str
    enqueue_time: int
    next_hop: tuple[str, int] | None  # None 表示该报文不参与等待关系


@dataclass
class NodeState:
    egress: str
    queue: int
    # 待发积压（FIFO）。未暂停未隔离时不会停留。
    pending: deque[DiagPacket] = field(default_factory=deque)
    # 暂停到期时刻；None 表示当前未暂停。
    pause_until: int | None = None
    isolated: bool = False
    # 连续受暂停限制（有包待发且处于暂停中）的起始时刻；None 表示计时已清零。
    streak_start: int | None = None
    # 隔离后的静默期满时刻；仅在隔离态有意义。
    silence_until: int | None = None
    # 报文最终去向，便于自测核对（不进响应模型）。
    sent: list[tuple[str, int]] = field(default_factory=list)
    dropped: list[tuple[str, int, str]] = field(default_factory=list)
    isolation_times: list[int] = field(default_factory=list)
    recovery_times: list[int] = field(default_factory=list)
    # 本刻被「同刻暂停记录」拦下的报文 id：仅本刻评估期间暂缓发出，评估后清空。
    held: set[str] = field(default_factory=set)

    @property
    def key(self) -> tuple[str, int]:
        return (self.egress, self.queue)


def diagnose(req: DiagnosisRequest) -> dict:
    """执行等待闭环诊断，返回可直接装入 DiagnosisResponse 的字典。"""

    states: dict[tuple[str, int], NodeState] = {}

    def state_for(egress: str, queue: int) -> NodeState:
        key = (egress, queue)
        st = states.get(key)
        if st is None:
            st = NodeState(egress=egress, queue=queue)
            states[key] = st
        return st

    # 为暂停记录涉及、但没有任何报文的出口队列也建节点，保证状态完整。
    for z in req.packets:
        state_for(z.egress, z.queue)
    for z in req.pauses:
        state_for(z.egress, z.queue)

    # 全部输入按时刻归并；同刻按「先入队(0) 后暂停(1)」并保持各自列表顺序。
    inputs: list[tuple[int, int, object]] = []
    for p in req.packets:
        inputs.append((p.enqueue_time, 0, p))
    for z in req.pauses:
        inputs.append((z.time, 1, z))
    inputs.sort(key=lambda x: (x[0], x[1]))

    cur = -1  # 已处理到的时刻；-1 表示尚未开始

    # ---------- 基础动作（与单出口 engine.py 同口径，改为整数毫秒、无 EPS） ----------

    def expire_pause(q: NodeState, t: int) -> None:
        q.pause_until = None
        q.streak_start = None

    def isolate(q: NodeState, t: int) -> None:
        q.isolated = True
        q.streak_start = None
        while q.pending:
            pkt = q.pending.popleft()
            q.dropped.append((pkt.id, t, "isolation_backlog"))
        q.silence_until = t + req.silence
        q.isolation_times.append(t)

    def drop_isolated_arrivals(q: NodeState, t: int) -> None:
        while q.pending:
            pkt = q.pending.popleft()
            q.dropped.append((pkt.id, t, "isolated"))

    def recover(q: NodeState, t: int) -> None:
        q.isolated = False
        q.silence_until = None
        q.streak_start = None
        q.recovery_times.append(t)

    def dispatch(q: NodeState, t: int) -> None:
        """未暂停且未隔离：待发报文立即全部发出（同一出口，按入队顺序）。
        held 中的报文同刻才被暂停记录拦下，本刻不发，下一刻起正常处置。"""
        remaining: deque[DiagPacket] = deque()
        while q.pending:
            pkt = q.pending.popleft()
            if pkt.id in q.held:
                remaining.append(pkt)
            else:
                q.sent.append((pkt.id, t))
        q.pending = remaining

    def evaluate(q: NodeState, t: int) -> None:
        """时刻 t 的统一判定与处置：先解停，再隔离判定，再隔离丢包，再恢复，最后发出。"""
        # 1) 暂停自然到期优先（同刻解停与阈值撞车时不隔离）。
        if q.pause_until is not None and t >= q.pause_until:
            expire_pause(q, t)

        # 2) 隔离判定：非隔离、有积压、暂停中、连续受限满阈值。
        if (
            not q.isolated
            and q.pending
            and q.pause_until is not None
            and q.streak_start is not None
            and t - q.streak_start >= req.threshold
        ):
            isolate(q, t)

        # 3) 隔离期间残留/到达的报文一律丢弃。
        if q.isolated:
            drop_isolated_arrivals(q, t)

        # 4) 恢复判定：暂停已结束且静默期满。
        if (
            q.isolated
            and q.pause_until is None
            and q.silence_until is not None
            and t >= q.silence_until
        ):
            recover(q, t)

        # 5) 未暂停且未隔离：待发报文立即全部发出。
        if not q.isolated and q.pause_until is None:
            dispatch(q, t)

    def next_internal(q: NodeState) -> int | None:
        """该队列严格晚于 cur 的下一个内部事件时刻；无则 None。"""
        candidates: list[int] = []
        if not q.isolated:
            if q.pause_until is not None and q.pause_until > cur:
                candidates.append(q.pause_until)
            if q.pending and q.pause_until is not None and q.streak_start is not None:
                threshold_at = q.streak_start + req.threshold
                if threshold_at > cur and q.pause_until > cur:
                    candidates.append(threshold_at)
        else:
            if q.pause_until is not None and q.pause_until > cur:
                candidates.append(q.pause_until)
            if q.silence_until is not None and q.silence_until > cur:
                candidates.append(q.silence_until)
        return min(candidates) if candidates else None

    def apply_input(q: NodeState, item, t: int) -> None:
        """按输入顺序只更新队列/暂停状态，报文处置留给之后的统一判定。"""
        if isinstance(item, DiagPacketIn):
            pkt = DiagPacket(
                id=item.id,
                enqueue_time=t,
                next_hop=(
                    (item.next_hop_egress, item.next_hop_queue)
                    if item.next_hop_egress is not None
                    else None
                ),
            )
            q.pending.append(pkt)
            # 入队时队列已处于暂停：积压从空变非空（或计时尚未起算），
            # 连续受限计时从该包到达时刻起算。
            if (
                not q.isolated
                and q.pause_until is not None
                and q.streak_start is None
            ):
                q.streak_start = t
            return

        assert isinstance(item, DiagPauseIn)
        if item.duration > 0:
            q.pause_until = t + item.duration  # 覆盖剩余暂停时长
            if q.isolated:
                q.silence_until = t + req.silence  # 隔离期正时长暂停：静默重新起算
            elif q.pending and q.streak_start is None:
                q.streak_start = t
        else:
            q.pause_until = None  # 立即解除
            if not q.isolated:
                q.streak_start = None

    # ---------- 等待图与闭环 ----------

    def build_edges() -> dict[tuple[str, int], tuple[str, int]]:
        """处置完毕后构建等待边：仅「因暂停仍待发」且注明下一跳的报文形成边。

        同一出口队列的等待目标在请求校验中已保证一致；这里取队首带 next_hop 的
        待发报文所注明的下一跳。隔离队列的待发报文已被丢弃，不会形成边。
        """
        edges: dict[tuple[str, int], tuple[str, int]] = {}
        for q in states.values():
            if q.isolated or q.pause_until is None or not q.pending:
                continue
            for pkt in q.pending:
                if pkt.next_hop is not None:
                    edges[q.key] = pkt.next_hop
                    break
        return edges

    def find_cycles(
        edges: dict[tuple[str, int], tuple[str, int]],
    ) -> set[tuple[tuple[str, int], ...]]:
        """枚举等待图中的全部简单闭环（含自环），返回规范化的节点元组集合。

        每个节点出度至多为 1，沿边 DFS 即可；环规范化为从最小节点起按等待方向排列，
        使同一闭环在不同时刻具有相同身份。
        """
        cycles: set[tuple[tuple[str, int], ...]] = set()
        for start in edges:
            order: list[tuple[str, int]] = []
            index: dict[tuple[str, int], int] = {}
            node = start
            while node is not None and node not in index:
                index[node] = len(order)
                order.append(node)
                node = edges.get(node)  # 出边指向未建模节点时自然终止
            if node is not None and node in index:
                ring = order[index[node]:]
                # 规范化：旋转到最小节点开头（键含出口名与队列号，可直接比较）。
                k = min(range(len(ring)), key=lambda i: ring[i])
                canonical = tuple(ring[k:] + ring[:k])
                cycles.add(canonical)
        return cycles

    # 在跟闭环：闭环身份 -> 本次连续存在的起始时刻；已告警的闭环身份集合。
    tracking: dict[tuple[tuple[str, int], ...], int] = {}
    alerted: set[tuple[tuple[str, int], ...]] = set()
    alerts: list[dict] = []

    def reconcile(t: int) -> None:
        """处置完时刻 t 的报文后核对等待关系：更新闭环连续计时，到点仍成立则告警。"""
        cycles = find_cycles(build_edges())

        # 消失的闭环：退出跟踪（连续存在被打断；若再次出现则重新计时）。
        for identity in list(tracking):
            if identity not in cycles:
                del tracking[identity]

        # 新出现的闭环：从本刻开始连续计时。
        for identity in cycles:
            if identity not in tracking:
                tracking[identity] = t

        # 到点检查：连续存在满告警时长，且此刻闭环仍成立，才触发首次告警。
        for identity, formed_at in list(tracking.items()):
            if identity in alerted:
                continue
            if t - formed_at >= req.alert_duration and identity in cycles:
                alerted.add(identity)
                alerts.append(
                    {
                        "first_alert_time": t,
                        "formed_at": formed_at,
                        "cycle": [
                            {"egress": e, "queue": q} for (e, q) in identity
                        ],
                    }
                )

    # ---------- 主循环：输入 + 内部事件 + 闭环到点事件，合并跳变 ----------

    idx = 0
    while True:
        next_input_t = inputs[idx][0] if idx < len(inputs) else None
        internal_times = [
            nt for nt in (next_internal(q) for q in states.values()) if nt is not None
        ]
        next_internal_t = min(internal_times) if internal_times else None
        # 在跟且未告警闭环的预计告警到点时刻（空档内达到告警时长靠它跳变）。
        maturity_times = [
            formed_at + req.alert_duration
            for identity, formed_at in tracking.items()
            if identity not in alerted
        ]
        next_maturity_t = min(maturity_times) if maturity_times else None

        candidates: list[int] = []
        if next_input_t is not None and next_input_t <= req.end:
            candidates.append(next_input_t)
        if next_internal_t is not None and next_internal_t <= req.end:
            candidates.append(next_internal_t)
        if next_maturity_t is not None and next_maturity_t <= req.end:
            candidates.append(next_maturity_t)
        if not candidates:
            break
        nxt = min(candidates)
        cur = nxt

        if next_input_t is not None and nxt == next_input_t:
            # 同刻先按输入顺序应用全部入队/暂停记录。
            t = next_input_t
            paused_queues: set[tuple[str, int]] = set()
            while idx < len(inputs) and inputs[idx][0] == t:
                _, _, item = inputs[idx]
                q = state_for(item.egress, item.queue)
                apply_input(q, item, t)
                if isinstance(item, DiagPauseIn):
                    paused_queues.add(q.key)
                idx += 1
            # 同刻存在暂停记录、且批次结束后仍处于暂停的队列：
            # 本刻入队的报文视为先被暂停拦下，本刻不发出，保证暂停记录对同刻报文生效
            # （无论报文与暂停记录在输入序中的先后）。
            for key in paused_queues:
                q = states[key]
                if q.pause_until is not None:
                    q.held = {pkt.id for pkt in q.pending if pkt.enqueue_time == t}
                    if not q.isolated and q.streak_start is None and q.pending:
                        q.streak_start = t
            # 再由各出口队列按原有规则统一判定、处置报文。
            for q in states.values():
                evaluate(q, t)
            for q in states.values():
                q.held.clear()  # 标记只在本刻评估期间有效。
            # 最后检查等待关系与闭环到点。
            reconcile(t)
        else:
            # 纯内部事件（暂停到期 / 达阈值 / 静默期满）或闭环到点跳变：
            # 先让各队列处置，再核对等待关系；长空档在此直接跨越。
            for q in states.values():
                evaluate(q, cur)
            reconcile(cur)

    # ---------- 终点当刻的最终处置与核对（含 end 时刻输入，上面已处理同刻输入） ----------

    if cur < req.end:
        cur = req.end
        for q in states.values():
            evaluate(q, req.end)
        reconcile(req.end)

    final_edges = build_edges()
    final_cycles = [
        [{"egress": e, "queue": q} for (e, q) in identity]
        for identity in sorted(find_cycles(final_edges))
    ]
    final_waiting_edges = [
        {
            "from_egress": src[0],
            "from_queue": src[1],
            "to_egress": dst[0],
            "to_queue": dst[1],
        }
        for src, dst in sorted(final_edges.items())
    ]

    alerts.sort(key=lambda a: (a["first_alert_time"], _cycle_key(a["cycle"])))

    if alerts:
        message = (
            f"共 {len(alerts)} 个等待闭环在演练终点（t={req.end}）当刻及以前连续存在满 "
            f"{req.alert_duration} ms 并触发首次告警。"
        )
    elif tracking:
        message = (
            f"演练终点当刻仍有 {len(tracking)} 个等待闭环，但均未连续存在满 "
            f"{req.alert_duration} ms，未触发告警。"
        )
    else:
        message = (
            f"截至演练终点（t={req.end}）未观察到连续存在满 {req.alert_duration} ms "
            "的等待闭环，未触发告警。"
        )

    return {
        "end": req.end,
        "alert_duration": req.alert_duration,
        "triggered": bool(alerts),
        "alerts": alerts,
        "final_cycles": final_cycles,
        "final_waiting_edges": final_waiting_edges,
        "message": message,
    }


def _cycle_key(cycle: list[dict]) -> tuple:
    return tuple((node["egress"], node["queue"]) for node in cycle)

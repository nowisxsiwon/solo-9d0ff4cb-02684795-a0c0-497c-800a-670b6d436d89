"""出口队列等待闭环诊断的请求/响应模型（Pydantic v2）。

与单出口演练模型的区别：
- 时间一律为整数毫秒（浮点时间直接 422）；
- 报文与暂停记录按「出口 + 队列」定位，报文可注明下一跳出口和队列；
- 额外提交告警时长 alert_duration，等待闭环连续存在满该时长且到点仍成立才告警。
"""

from pydantic import BaseModel, Field, model_validator


class DiagPacketIn(BaseModel):
    """一个入队报文；注明 next_hop 后，它在「因暂停仍待发」时形成一条等待边。"""

    id: str = Field(..., min_length=1, description="报文唯一标识（全局，跨出口唯一）")
    egress: str = Field(..., min_length=1, description="所在出口标识")
    queue: int = Field(..., ge=0, description="所在出口内的队列编号（非负整数）")
    enqueue_time: int = Field(..., ge=0, description="入队时刻，整数毫秒")
    next_hop_egress: str | None = Field(
        default=None, description="下一跳出口标识；不填表示该报文不参与等待关系"
    )
    next_hop_queue: int | None = Field(
        default=None, ge=0, description="下一跳队列编号；与 next_hop_egress 同时出现或同时缺省"
    )

    @model_validator(mode="after")
    def _next_hop_pair(self) -> "DiagPacketIn":
        if (self.next_hop_egress is None) != (self.next_hop_queue is None):
            raise ValueError(
                f"报文 {self.id} 的 next_hop_egress 与 next_hop_queue 必须同时填写或同时缺省"
            )
        if (
            self.next_hop_egress is not None
            and self.next_hop_egress == self.egress
            and self.next_hop_queue == self.queue
        ):
            raise ValueError(f"报文 {self.id} 的下一跳不能指向自身所在出口队列")
        return self


class DiagPauseIn(BaseModel):
    """一次 PFC 暂停记录；duration=0 表示立即解除该队列暂停。"""

    egress: str = Field(..., min_length=1)
    queue: int = Field(..., ge=0)
    time: int = Field(..., ge=0, description="暂停记录到达时刻，整数毫秒")
    duration: int = Field(..., ge=0, description="暂停时长（毫秒）；新记录覆盖剩余时长，填 0 解除")


class DiagnosisRequest(BaseModel):
    """等待闭环诊断请求。"""

    threshold: int = Field(
        ..., gt=0, description="看门狗阻塞隔离阈值（毫秒）：连续受暂停限制满该时长才隔离"
    )
    silence: int = Field(
        ..., ge=0, description="看门狗恢复静默期（毫秒）：隔离后静默满该时长且无暂停才恢复"
    )
    alert_duration: int = Field(
        ..., gt=0, description="告警时长（毫秒）：同一闭环连续存在满该时长且到点仍成立才告警"
    )
    end: int = Field(..., gt=0, description="共同的演练终点（毫秒），处理到该刻为止（含该刻）")
    packets: list[DiagPacketIn] = Field(default_factory=list)
    pauses: list[DiagPauseIn] = Field(default_factory=list)

    @model_validator(mode="after")
    def _check_semantics(self) -> "DiagnosisRequest":
        seen: set[str] = set()
        # 每个出口队列内，带 next_hop 的待发报文下一跳必须一致（同队列只能等一个目标）。
        next_hop_by_node: dict[tuple[str, int], tuple[str, int]] = {}
        for p in self.packets:
            if p.id in seen:
                raise ValueError(f"报文 id 重复: {p.id}")
            seen.add(p.id)
            if p.enqueue_time > self.end:
                raise ValueError(
                    f"报文 {p.id} 的入队时刻 {p.enqueue_time} 晚于演练终点 {self.end}"
                )
            if p.next_hop_egress is not None:
                node = (p.egress, p.queue)
                target = (p.next_hop_egress, p.next_hop_queue)  # type: ignore[arg-type]
                old = next_hop_by_node.setdefault(node, target)
                if old != target:
                    raise ValueError(
                        f"出口 {p.egress} 队列 {p.queue} 的待发报文注明了互相冲突的下一跳"
                        f"（{old} 与 {target}）；同一队列的等待目标必须一致"
                    )
        for z in self.pauses:
            if z.time > self.end:
                raise ValueError(
                    f"出口 {z.egress} 队列 {z.queue} 在 {z.time} 的暂停记录晚于演练终点 {self.end}"
                )
        return self


class CycleNode(BaseModel):
    """闭环上的一个出口队列节点。"""

    egress: str
    queue: int


class CycleAlert(BaseModel):
    """一次等待闭环告警。"""

    first_alert_time: int = Field(..., description="首次告警时刻（整数毫秒），不晚于演练终点")
    cycle: list[CycleNode] = Field(
        ...,
        description=(
            "按等待方向排列的闭环节点：每个节点的报文在等待下一个节点的出口队列，"
            "末节点回到首节点"
        ),
    )
    formed_at: int = Field(..., description="该闭环本次连续存在的起始时刻")


class WaitingEdge(BaseModel):
    """一条等待关系边：from 出口队列中因暂停仍待发的报文在等待 to 出口队列。"""

    from_egress: str
    from_queue: int
    to_egress: str
    to_queue: int


class DiagnosisResponse(BaseModel):
    """等待闭环诊断响应。"""

    end: int
    alert_duration: int
    triggered: bool = Field(..., description="演练终点当刻及以前是否触发过告警")
    alerts: list[CycleAlert] = Field(
        ..., description="每个闭环的首次告警（按首次告警时刻、闭环身份排序）"
    )
    final_cycles: list[list[CycleNode]] = Field(
        ..., description="演练终点当刻仍成立的闭环（按等待方向）"
    )
    final_waiting_edges: list[WaitingEdge] = Field(
        ..., description="演练终点当刻仍存在的等待关系"
    )
    message: str = Field(..., description="结论的文字说明（未触发也会说明原因）")

"""FastAPI 入口：PFC 看门狗队列演练与出口等待闭环诊断。

启动后访问：
  - Swagger 试跑：/docs
  - 健康检查：  /health
  - 单出口演练：POST /simulate
  - 闭环诊断：  POST /diagnose
"""

from fastapi import FastAPI

from .diagnosis_engine import diagnose
from .diagnosis_models import DiagnosisRequest, DiagnosisResponse
from .engine import simulate
from .models import SimulationRequest, SimulationResponse

app = FastAPI(
    title="PFC 看门狗队列演练与等待闭环诊断",
    version="1.1.0",
    description=(
        "对出口优先级队列做离散事件演练：/simulate 在同一出口的两条队列上观察"
        "报文发出/丢弃/待发以及隔离、恢复时刻；/diagnose 面向多台交换机同时停发场景，"
        "提交各出口的入队和暂停日志、看门狗参数、共同的演练终点和告警时长（整数毫秒），"
        "基于「因暂停仍待发」报文的下一跳注释构建等待关系，找出连续存在满告警时长的等待闭环"
        "并返回首次告警时刻。长间隔一律按事件跳变推进，不逐毫秒扫描。"
    ),
)

EXAMPLE_PAYLOAD: dict = {
    "threshold": 10,
    "silence": 5,
    "end": 100,
    "packets": [
        {"id": "p0", "queue": 0, "enqueue_time": 0},
        {"id": "p1", "queue": 0, "enqueue_time": 4},
        {"id": "q0", "queue": 1, "enqueue_time": 2},
        {"id": "p2", "queue": 0, "enqueue_time": 15},
        {"id": "p3", "queue": 0, "enqueue_time": 30},
        {"id": "p4", "queue": 0, "enqueue_time": 40},
    ],
    "pauses": [
        {"queue": 0, "time": 0, "duration": 12},
        {"queue": 0, "time": 20, "duration": 3},
        {"queue": 0, "time": 30, "duration": 8},
    ],
}

# 三出口闭环：A.0 等 B.0、B.0 等 C.0、C.0 等 A.0，t=0 起同时暂停，
# 告警时长 20ms；看门狗阈值 1000ms、暂停持续到终点之后，保证闭环在告警前不被隔离打破。
DIAG_EXAMPLE_PAYLOAD: dict = {
    "threshold": 1000,
    "silence": 10,
    "alert_duration": 20,
    "end": 100,
    "packets": [
        {"id": "a1", "egress": "A", "queue": 0, "enqueue_time": 0,
         "next_hop_egress": "B", "next_hop_queue": 0},
        {"id": "b1", "egress": "B", "queue": 0, "enqueue_time": 0,
         "next_hop_egress": "C", "next_hop_queue": 0},
        {"id": "c1", "egress": "C", "queue": 0, "enqueue_time": 0,
         "next_hop_egress": "A", "next_hop_queue": 0},
    ],
    "pauses": [
        {"egress": "A", "queue": 0, "time": 0, "duration": 200},
        {"egress": "B", "queue": 0, "time": 0, "duration": 200},
        {"egress": "C", "queue": 0, "time": 0, "duration": 200},
    ],
}


@app.get("/health")
def health() -> dict:
    return {"status": "ok"}


@app.post("/simulate", response_model=SimulationResponse)
def run_simulation(req: SimulationRequest) -> dict:
    """执行一次完整演练并返回各队列的发出、丢弃、待发明细与状态变迁时刻。"""
    return simulate(req)


@app.post("/diagnose", response_model=DiagnosisResponse)
def run_diagnosis(req: DiagnosisRequest) -> dict:
    """多出口等待闭环诊断：返回演练终点当刻及以前的首次告警时刻与按等待方向排列的闭环。

    只有因暂停仍待发、且注明下一跳出口/队列的报文才形成等待关系；同一闭环连续存在满
    `alert_duration` 且到点仍成立才告警；未触发也会在 message 中说明。
    """
    return diagnose(req)


@app.get("/")
def index() -> dict:
    return {
        "service": "pfc-watchdog-drill",
        "docs": "/docs",
        "example_payload": EXAMPLE_PAYLOAD,
        "diagnose_example_payload": DIAG_EXAMPLE_PAYLOAD,
    }

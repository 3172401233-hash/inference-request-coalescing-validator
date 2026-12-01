"""请求合并验证器使用的纯数据模型。

本模块只描述数据结构，不包含任何网络、线程或推理引擎调用，
因此可以在普通 ``unittest`` 中确定性地复现并发时序。
"""

from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional


@dataclass(frozen=True)
class SamplingParams:
    """生成参数。

    温度、top_p、top_k、max_tokens 都必须参与请求指纹，
    否则不同采样配置会错误地共享同一个 in-flight 条目或缓存条目。
    """

    temperature: float = 1.0
    top_p: float = 1.0
    top_k: int = 0
    max_tokens: int = 16

    def as_tuple(self):
        return (
            round(float(self.temperature), 10),
            round(float(self.top_p), 10),
            int(self.top_k),
            int(self.max_tokens),
        )


@dataclass(frozen=True)
class RequestFingerprint:
    """完整请求指纹：模型 + 输入 + 全部采样参数。"""

    model: str
    prompt: str
    params: SamplingParams

    def identity(self):
        return (self.model, self.prompt, self.params.as_tuple())


@dataclass(frozen=True)
class Submit:
    kind = "submit"
    client_id: str
    fingerprint: RequestFingerprint


@dataclass(frozen=True)
class Cancel:
    kind = "cancel"
    client_id: str
    key: str


@dataclass(frozen=True)
class Complete:
    kind = "complete"
    key: str
    payload: Any


@dataclass(frozen=True)
class Timeout:
    kind = "timeout"
    key: str


Event = Any


@dataclass(frozen=True)
class Response:
    """单个客户端最终可观察到的响应。"""

    client_id: str
    status: str  # ok | cancelled | timeout | wrong_merge | cache_hit
    payload: Any = None
    key: Optional[str] = None


@dataclass
class InFlightEntry:
    """一个上游 in-flight 请求及其当前订阅者。"""

    key: str
    fingerprint: RequestFingerprint
    subscribers: List[str] = field(default_factory=list)
    origin: Optional[str] = None


@dataclass(frozen=True)
class CacheEntry:
    key: str
    fingerprint: RequestFingerprint
    payload: Any


@dataclass(frozen=True)
class RefEvent:
    """引用计数审计事件。

    acquire 表示订阅者持有 in-flight 条目；release 表示终态后释放。
    """

    seq: int
    client_id: str
    action: str  # acquire | release
    key: str


@dataclass(frozen=True)
class Finding:
    """一次错误合并、丢失订阅、缓存污染等诊断结论。"""

    code: str
    severity: str  # error | warning
    message: str
    recovery: str
    clients: List[str] = field(default_factory=list)
    keys: List[str] = field(default_factory=list)


@dataclass
class Report:
    """一次场景回放的完整结果。"""

    responses: Dict[str, Response]
    remaining_in_flight: Dict[str, InFlightEntry]
    cache: Dict[str, CacheEntry]
    ref_events: List[RefEvent]
    findings: List[Finding]
    observed_deliveries: List[Any] = field(default_factory=list)

    @property
    def ok(self):
        return not any(item.severity == "error" for item in self.findings)

    def render_text(self):
        lines = ["验证结果: " + ("通过" if self.ok else "发现错误")]
        lines.append("客户端响应:")
        for client_id in sorted(self.responses):
            response = self.responses[client_id]
            lines.append(
                "  - {0}: status={1}, key={2}, payload={3!r}".format(
                    client_id, response.status, response.key, response.payload
                )
            )
        if self.observed_deliveries:
            lines.append("实际观察到的投递:")
            for delivery in self.observed_deliveries:
                lines.append(
                    "  - {0}: status={1}, key={2}, payload={3!r}".format(
                        delivery.client_id,
                        delivery.status,
                        delivery.key,
                        delivery.payload,
                    )
                )
        lines.append("引用事件:")
        for event in self.ref_events:
            lines.append(
                "  - #{0} {1} {2} {3}".format(
                    event.seq, event.client_id, event.action, event.key
                )
            )
        lines.append("剩余 in-flight: {0}".format(sorted(self.remaining_in_flight)))
        lines.append("缓存键: {0}".format(sorted(self.cache)))
        if self.findings:
            lines.append("诊断与恢复动作:")
            for finding in self.findings:
                lines.append(
                    "  - [{0}/{1}] {2}".format(
                        finding.severity, finding.code, finding.message
                    )
                )
                lines.append("    恢复: {0}".format(finding.recovery))
        else:
            lines.append("诊断与恢复动作: 无")
        return "\n".join(lines)

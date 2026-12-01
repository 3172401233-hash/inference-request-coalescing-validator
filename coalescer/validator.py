"""把观察到的合并轨迹与正确语义进行对比并生成恢复动作。"""

from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional

from .engine import CoalescingEngine
from .keys import full_cache_key, legacy_cache_key
from .model import (
    CacheEntry,
    Finding,
    InFlightEntry,
    RefEvent,
    Report,
    Response,
)


RECOVER_WRONG_MERGE = (
    "将温度、top_p、top_k、max_tokens 加入完整指纹和缓存键；"
    "按完整键拆分 in-flight 条目，并让上游重新执行被错误合并的请求。"
)
RECOVER_LOST_SUBSCRIBER = (
    "取消时只从订阅集合移除当前 client_id，保留其余订阅者；"
    "为丢失的客户端建立独立 in-flight 请求并重放订阅。"
)
RECOVER_EMPTY_RESULT = (
    "取消与完成竞争时以订阅者快照投递结果，已取消者返回 cancelled，"
    "其余订阅者必须收到同一份结果；不得把空结果写入缓存。"
)
RECOVER_TERMINAL_RACE = (
    "保留首个终态结果并丢弃迟到的不同终态；若业务允许重试，"
    "应使用新请求和新 in-flight 条目，不能覆盖已向客户端发布的终态。"
)
RECOVER_DUPLICATE_RESULT = (
    "为 in-flight 条目增加 terminal 状态，首个完成结果投递后拒绝重复完成，"
    "重复结果只记录幂等告警并释放重复引用。"
)
RECOVER_REF_LEAK = (
    "在 ok、cancelled、timeout 三条终态路径统一调用 release；"
    "删除无订阅者的 in-flight 条目并补放缺失的 release 事件。"
)
RECOVER_CACHE_POLLUTION = (
    "使用包含全部采样参数的完整缓存键；删除被污染的旧键，"
    "按完整指纹重新计算并回填正确缓存。"
)
RECOVER_SNAPSHOT = (
    "拒绝或重建自相矛盾的 in-flight 快照：每个键只能对应一个完整指纹，"
    "且订阅者必须仍持有该条目引用。"
)


@dataclass
class ObservedDelivery:
    client_id: str
    status: str
    payload: Any = None
    key: Optional[str] = None


@dataclass
class ObservedScenario:
    """缺陷实现或外部系统观察到的轨迹。

    事件仍由正确引擎重放以得到期望基线；observed_* 字段表示待审计的实际行为。
    """

    events: List[Any]
    observed_deliveries: List[ObservedDelivery] = field(default_factory=list)
    observed_ref_events: List[RefEvent] = field(default_factory=list)
    observed_in_flight: Dict[str, InFlightEntry] = field(default_factory=dict)
    observed_cache: Dict[str, CacheEntry] = field(default_factory=dict)
    initial_cache: Dict[str, CacheEntry] = field(default_factory=dict)


def _finding(code, severity, message, recovery, clients=None, keys=None):
    return Finding(
        code=code,
        severity=severity,
        message=message,
        recovery=recovery,
        clients=list(clients or []),
        keys=list(keys or []),
    )


def _payload_identity(value):
    try:
        hash(value)
        return ("hashable", value)
    except TypeError:
        return ("repr", repr(value))


def detect_legacy_key_collisions(events):
    """检测旧键（漏掉温度和采样参数）导致的错误合并。"""

    fingerprints_by_legacy_key = {}
    clients_by_legacy_key = {}

    from .model import Submit

    for event in events:
        if not isinstance(event, Submit):
            continue
        legacy_key = legacy_cache_key(event.fingerprint)
        identity = event.fingerprint.identity()
        identities = fingerprints_by_legacy_key.setdefault(legacy_key, set())
        clients = clients_by_legacy_key.setdefault(legacy_key, [])
        identities.add(identity)
        clients.append(event.client_id)

    findings = []
    for legacy_key in sorted(fingerprints_by_legacy_key):
        if len(fingerprints_by_legacy_key[legacy_key]) > 1:
            findings.append(
                _finding(
                    "WRONG_MERGE",
                    "error",
                    "旧缓存键 {0!r} 合并了不同温度/采样参数的请求".format(legacy_key),
                    RECOVER_WRONG_MERGE,
                    clients=clients_by_legacy_key[legacy_key],
                    keys=[legacy_key],
                )
            )
    return findings


def _check_in_flight_snapshot(observed_in_flight):
    findings = []
    for key, entry in sorted(observed_in_flight.items()):
        if key != full_cache_key(entry.fingerprint):
            findings.append(
                _finding(
                    "SNAPSHOT_KEY_MISMATCH",
                    "error",
                    "in-flight 键与完整指纹不一致: {0!r}".format(key),
                    RECOVER_SNAPSHOT,
                    clients=list(entry.subscribers),
                    keys=[key],
                )
            )
        if not entry.subscribers:
            findings.append(
                _finding(
                    "EMPTY_IN_FLIGHT",
                    "error",
                    "in-flight 条目 {0!r} 已无订阅者却未被删除".format(key),
                    RECOVER_REF_LEAK,
                    keys=[key],
                )
            )
    return findings


def _check_cache(observed_cache):
    findings = []
    for key, entry in sorted(observed_cache.items()):
        expected_key = full_cache_key(entry.fingerprint)
        if key != expected_key:
            findings.append(
                _finding(
                    "CACHE_KEY_MISSING_PARAMS",
                    "error",
                    "缓存键 {0!r} 漏掉采样参数，完整键应为 {1!r}".format(
                        key, expected_key
                    ),
                    RECOVER_CACHE_POLLUTION,
                    keys=[key, expected_key],
                )
            )

    for key, entry in sorted(observed_cache.items()):
        legacy_key = legacy_cache_key(entry.fingerprint)
        correct_key = full_cache_key(entry.fingerprint)
        if key == legacy_key and legacy_key != correct_key:
            findings.append(
                _finding(
                    "CACHE_POLLUTION",
                    "error",
                    "旧键 {0!r} 会被其他温度/采样参数的请求错误复用".format(
                        legacy_key
                    ),
                    RECOVER_CACHE_POLLUTION,
                    keys=[legacy_key],
                )
            )
    return findings


def _check_cache_reuse(events, observed_cache):
    from .model import Submit

    findings = []
    for event in events:
        if not isinstance(event, Submit):
            continue
        legacy_key = legacy_cache_key(event.fingerprint)
        cached = observed_cache.get(legacy_key)
        if cached is None:
            continue
        if cached.fingerprint.identity() != event.fingerprint.identity():
            findings.append(
                _finding(
                    "WRONG_MERGE",
                    "error",
                    "客户端 {0!r} 通过漏参数旧键 {1!r} 复用了其他采样参数的缓存".format(
                        event.client_id, legacy_key
                    ),
                    RECOVER_WRONG_MERGE,
                    clients=[event.client_id],
                    keys=[legacy_key, full_cache_key(event.fingerprint)],
                )
            )
    return findings


def _check_deliveries(engine, scenario):
    observed = scenario.observed_deliveries
    findings = []
    counts = {}

    for delivery in observed:
        counts[delivery.client_id] = counts.get(delivery.client_id, 0) + 1

    for client_id, count in sorted(counts.items()):
        if count > 1:
            findings.append(
                _finding(
                    "DUPLICATE_RESULT",
                    "error",
                    "客户端 {0!r} 收到 {1} 次终态结果".format(client_id, count),
                    RECOVER_DUPLICATE_RESULT,
                    clients=[client_id],
                )
            )

    observed_by_client = {
        delivery.client_id: delivery for delivery in observed
    }

    for client_id, expected in sorted(engine.responses.items()):
        actual = observed_by_client.get(client_id)
        if actual is None:
            findings.append(
                _finding(
                    "LOST_SUBSCRIBER",
                    "error",
                    "客户端 {0!r} 仍是订阅者，但没有收到任何终态响应".format(client_id),
                    RECOVER_LOST_SUBSCRIBER,
                    clients=[client_id],
                    keys=[expected.key],
                )
            )
            continue

        if actual.status != expected.status:
            recovery = (
                RECOVER_EMPTY_RESULT
                if actual.status == "ok" and actual.payload is None
                else RECOVER_TERMINAL_RACE
                if expected.status == "timeout"
                else RECOVER_LOST_SUBSCRIBER
            )
            findings.append(
                _finding(
                    "WRONG_STATUS",
                    "error",
                    "客户端 {0!r} 期望状态 {1!r}，实际为 {2!r}".format(
                        client_id, expected.status, actual.status
                    ),
                    recovery,
                    clients=[client_id],
                    keys=[expected.key],
                )
            )
            continue

        if expected.status in ("ok", "cache_hit") and actual.status == "ok":
            if actual.payload is None and expected.payload is not None:
                findings.append(
                    _finding(
                        "WRONG_STATUS",
                        "error",
                        "客户端 {0!r} 应收到结果，实际收到空结果".format(
                            client_id
                        ),
                        RECOVER_EMPTY_RESULT,
                        clients=[client_id],
                        keys=[expected.key],
                    )
                )
            elif (
                _payload_identity(actual.payload)
                != _payload_identity(expected.payload)
            ):
                findings.append(
                    _finding(
                        "WRONG_PAYLOAD",
                        "error",
                        "客户端 {0!r} 收到其他请求参数对应的结果".format(client_id),
                        RECOVER_CACHE_POLLUTION,
                        clients=[client_id],
                        keys=[actual.key, expected.key],
                    )
                )
        elif actual.status == "ok":
            findings.append(
                _finding(
                    "WRONG_STATUS",
                    "error",
                    "客户端 {0!r} 期望状态 {1!r}，实际为 ok".format(
                        client_id, expected.status
                    ),
                    RECOVER_EMPTY_RESULT,
                    clients=[client_id],
                    keys=[actual.key],
                )
            )

    expected_clients = set(engine.responses)
    from .model import Submit

    submitted_fingerprints = {
        event.client_id: event.fingerprint
        for event in scenario.events
        if isinstance(event, Submit)
    }

    for delivery in observed:
        if delivery.client_id not in expected_clients:
            submitted_fingerprint = submitted_fingerprints.get(
                delivery.client_id
            )
            if submitted_fingerprint is not None:
                correct_key = full_cache_key(submitted_fingerprint)
                findings.append(
                    _finding(
                        "WRONG_PAYLOAD",
                        "error",
                        "客户端 {0!r} 的完整键 {1!r} 未完成，却收到 {2!r} 的结果".format(
                            delivery.client_id, correct_key, delivery.key
                        ),
                        RECOVER_WRONG_MERGE,
                        clients=[delivery.client_id],
                        keys=[delivery.key, correct_key],
                    )
                )
                continue
            findings.append(
                _finding(
                    "UNKNOWN_DELIVERY",
                    "warning",
                    "客户端 {0!r} 没有有效订阅却收到投递".format(delivery.client_id),
                    RECOVER_LOST_SUBSCRIBER,
                    clients=[delivery.client_id],
                    keys=[delivery.key],
                )
            )

    return findings


def _check_refs(engine, observed_ref_events):
    findings = []
    if not observed_ref_events:
        return findings

    expected_summary = engine.ref_summary()
    actual_summary = {}
    for event in observed_ref_events:
        state = actual_summary.setdefault(
            event.client_id,
            {"acquire": 0, "release": 0, "keys": set()},
        )
        if event.action not in ("acquire", "release"):
            continue
        state[event.action] += 1
        state["keys"].add(event.key)

    for client_id, expected in sorted(expected_summary.items()):
        actual = actual_summary.get(
            client_id,
            {"acquire": 0, "release": 0, "keys": set()},
        )
        if actual["acquire"] != expected["acquire"]:
            findings.append(
                _finding(
                    "REF_ACQUIRE_MISMATCH",
                    "error",
                    "客户端 {0!r} 引用 acquire 次数不匹配".format(client_id),
                    RECOVER_REF_LEAK,
                    clients=[client_id],
                    keys=sorted(expected["keys"] | actual["keys"]),
                )
            )
        if actual["release"] != expected["release"]:
            findings.append(
                _finding(
                    "REF_LEAK",
                    "error",
                    "客户端 {0!r} 存在未释放引用：acquire={1}, release={2}".format(
                        client_id, actual["acquire"], actual["release"]
                    ),
                    RECOVER_REF_LEAK,
                    clients=[client_id],
                    keys=sorted(expected["keys"] | actual["keys"]),
                )
            )
    return findings


def validate(scenario):
    # type: (ObservedScenario) -> Report
    engine = CoalescingEngine(initial_cache=scenario.initial_cache)
    engine.process(scenario.events)

    findings = []
    findings.extend(detect_legacy_key_collisions(scenario.events))
    findings.extend(_check_in_flight_snapshot(scenario.observed_in_flight))
    findings.extend(_check_cache(scenario.observed_cache))
    findings.extend(_check_cache_reuse(scenario.events, scenario.observed_cache))
    findings.extend(_check_deliveries(engine, scenario))
    findings.extend(_check_refs(engine, scenario.observed_ref_events))

    return Report(
        responses=dict(engine.responses),
        observed_deliveries=list(scenario.observed_deliveries),
        remaining_in_flight=dict(engine.in_flight),
        cache=dict(engine.cache),
        ref_events=list(engine.ref_events),
        findings=findings,
    )


def validate_correct(events, initial_cache=None):
    """直接重放事件并返回正确引擎的无缺陷基线报告。"""

    engine = CoalescingEngine(initial_cache=initial_cache)
    engine.process(events)
    return Report(
        responses=dict(engine.responses),
        observed_deliveries=[],
        remaining_in_flight=dict(engine.in_flight),
        cache=dict(engine.cache),
        ref_events=list(engine.ref_events),
        findings=[],
    )

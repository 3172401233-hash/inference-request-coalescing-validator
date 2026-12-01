"""正确的 in-flight 请求合并引擎（确定性单线程回放）。

引擎按事件顺序模拟并发到达，不启动线程，也不调用推理引擎。
合并规则：

1. 完整指纹生成的键相同才允许合并。
2. 每个订阅者独立 acquire/release，部分取消不影响其他订阅者。
3. 首个完成结果只投递一次；重复完成被拒绝并可由验证器诊断。
4. 终态后移除 in-flight 条目，确保所有引用都被释放。
"""

from typing import Any, Dict, List, Optional

from .keys import full_cache_key
from .model import (
    CacheEntry,
    Cancel,
    Complete,
    InFlightEntry,
    RefEvent,
    RequestFingerprint,
    Response,
    Submit,
    Timeout,
)


class CoalescingEngine:
    def __init__(self, initial_cache=None):
        self.in_flight = {}  # type: Dict[str, InFlightEntry]
        self.cache = dict(initial_cache or {})  # type: Dict[str, CacheEntry]
        self.responses = {}  # type: Dict[str, Response]
        self.ref_events = []  # type: List[RefEvent]
        self._ref_seq = 0
        self.result_origins = {}  # type: Dict[Any, str]

    def _record_ref(self, client_id, action, key):
        self._ref_seq += 1
        self.ref_events.append(
            RefEvent(
                seq=self._ref_seq,
                client_id=client_id,
                action=action,
                key=key,
            )
        )

    def submit(self, event):
        # type: (Submit) -> Response
        client_id = event.client_id
        fingerprint = event.fingerprint
        key = full_cache_key(fingerprint)

        cached = self.cache.get(key)
        if cached is not None:
            response = Response(
                client_id=client_id,
                status="cache_hit",
                payload=cached.payload,
                key=key,
            )
            self.responses[client_id] = response
            return response

        entry = self.in_flight.get(key)
        if entry is None:
            entry = InFlightEntry(
                key=key,
                fingerprint=fingerprint,
                subscribers=[],
                origin=client_id,
            )
            self.in_flight[key] = entry

        if entry.fingerprint.identity() != fingerprint.identity():
            raise AssertionError(
                "完整键冲突但指纹不一致: key={0}".format(key)
            )

        if client_id in entry.subscribers:
            return self.responses[client_id]

        entry.subscribers.append(client_id)
        self._record_ref(client_id, "acquire", key)

    def cancel(self, event):
        # type: (Cancel) -> Optional[Response]
        entry = self.in_flight.get(event.key)
        if entry is None or event.client_id not in entry.subscribers:
            return None

        entry.subscribers.remove(event.client_id)
        self._record_ref(event.client_id, "release", event.key)
        response = Response(
            client_id=event.client_id,
            status="cancelled",
            payload=None,
            key=event.key,
        )
        self.responses[event.client_id] = response

        if not entry.subscribers:
            del self.in_flight[event.key]
        return response

    def complete(self, event):
        # type: (Complete) -> List[Response]
        entry = self.in_flight.get(event.key)
        if entry is None:
            return []

        subscribers = list(entry.subscribers)
        origin = entry.origin
        del self.in_flight[event.key]

        delivered = []
        for client_id in subscribers:
            response = Response(
                client_id=client_id,
                status="ok",
                payload=event.payload,
                key=event.key,
            )
            self.responses[client_id] = response
            self._record_ref(client_id, "release", event.key)
            delivered.append(response)

        self.cache[event.key] = CacheEntry(
            key=event.key,
            fingerprint=entry.fingerprint,
            payload=event.payload,
        )
        self.result_origins[event.payload] = origin
        return delivered

    def timeout(self, event):
        # type: (Timeout) -> List[Response]
        entry = self.in_flight.get(event.key)
        if entry is None:
            return []

        subscribers = list(entry.subscribers)
        del self.in_flight[event.key]
        delivered = []
        for client_id in subscribers:
            response = Response(
                client_id=client_id,
                status="timeout",
                payload=None,
                key=event.key,
            )
            self.responses[client_id] = response
            self._record_ref(client_id, "release", event.key)
            delivered.append(response)
        return delivered

    def process(self, events):
        for event in events:
            if isinstance(event, Submit):
                self.submit(event)
            elif isinstance(event, Cancel):
                self.cancel(event)
            elif isinstance(event, Complete):
                self.complete(event)
            elif isinstance(event, Timeout):
                self.timeout(event)
            else:
                raise TypeError("未知事件类型: {0!r}".format(event))
        return self

    def ref_summary(self):
        summary = {}
        for event in self.ref_events:
            state = summary.setdefault(
                event.client_id,
                {"acquire": 0, "release": 0, "keys": set()},
            )
            state[event.action] += 1
            state["keys"].add(event.key)
        return summary

"""运行五个代表性场景，展示每个客户端响应、引用释放和恢复动作。

运行方式：``python demo.py``。该脚本不会调用任何推理引擎。
"""

from coalescer import (
    CacheEntry,
    Cancel,
    Complete,
    ObservedDelivery,
    ObservedScenario,
    RefEvent,
    RequestFingerprint,
    SamplingParams,
    Submit,
    Timeout,
    full_cache_key,
    legacy_cache_key,
    validate,
    validate_correct,
)


def fingerprint(temperature, max_tokens=16):
    return RequestFingerprint(
        model="demo-model",
        prompt="hello",
        params=SamplingParams(
            temperature=temperature,
            top_p=0.9,
            top_k=40,
            max_tokens=max_tokens,
        ),
    )


def scenario_correct_merge():
    fp = fingerprint(0.2)
    key = full_cache_key(fp)
    events = [
        Submit("client-a", fp),
        Submit("client-b", fp),
        Complete(key, "shared-result"),
    ]
    return validate_correct(events)


def scenario_partial_cancel():
    fp = fingerprint(0.3)
    key = full_cache_key(fp)
    events = [
        Submit("client-a", fp),
        Submit("client-b", fp),
        Cancel("client-a", key),
        Complete(key, "result-for-b"),
    ]
    observed = [
        ObservedDelivery("client-a", "cancelled", None, key),
        ObservedDelivery("client-b", "ok", None, key),
    ]
    observed_refs = [
        RefEvent(1, "client-a", "acquire", key),
        RefEvent(2, "client-b", "acquire", key),
        RefEvent(3, "client-a", "release", key),
    ]
    return validate(
        ObservedScenario(
            events=events,
            observed_deliveries=observed,
            observed_ref_events=observed_refs,
        )
    )


def scenario_wrong_merge():
    cold = fingerprint(0.0)
    hot = fingerprint(1.0)
    bad_key = legacy_cache_key(cold)
    events = [
        Submit("cold-client", cold),
        Submit("hot-client", hot),
        Complete(bad_key, "cold-result"),
    ]
    observed = [
        ObservedDelivery("cold-client", "ok", "cold-result", bad_key),
        ObservedDelivery("hot-client", "ok", "cold-result", bad_key),
    ]
    return validate(
        ObservedScenario(events=events, observed_deliveries=observed)
    )


def scenario_cache_pollution():
    cold = fingerprint(0.0)
    bad_key = legacy_cache_key(cold)
    observed_cache = {
        bad_key: CacheEntry(
            key=bad_key,
            fingerprint=cold,
            payload="cold-result",
        )
    }
    events = [Submit("later-hot-client", fingerprint(1.0))]
    observed = [
        ObservedDelivery("later-hot-client", "ok", "cold-result", bad_key)
    ]
    return validate(
        ObservedScenario(
            events=events,
            observed_deliveries=observed,
            observed_cache=observed_cache,
        )
    )


def scenario_timeout_and_duplicate():
    fp = fingerprint(0.5, max_tokens=8)
    key = full_cache_key(fp)
    events = [
        Submit("slow-client", fp),
        Timeout(key),
    ]
    observed = [
        ObservedDelivery("slow-client", "timeout", None, key),
        ObservedDelivery("slow-client", "ok", "late-result", key),
    ]
    return validate(
        ObservedScenario(events=events, observed_deliveries=observed)
    )


def main():
    scenarios = [
        ("正确合并", scenario_correct_merge()),
        ("部分订阅者取消导致空结果/引用泄漏", scenario_partial_cancel()),
        ("温度参数漏键导致错误合并", scenario_wrong_merge()),
        ("缓存污染", scenario_cache_pollution()),
        ("超时后重复结果", scenario_timeout_and_duplicate()),
    ]
    for index, (title, report) in enumerate(scenarios, start=1):
        print("=" * 72)
        print("场景 {0}: {1}".format(index, title))
        print(report.render_text())


if __name__ == "__main__":
    main()

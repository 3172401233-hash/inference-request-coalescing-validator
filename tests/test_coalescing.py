import unittest

from coalescer import (
    CacheEntry,
    Cancel,
    CoalescingEngine,
    Complete,
    InFlightEntry,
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


def make_fp(temperature=0.7, top_p=0.9, top_k=40, max_tokens=16, prompt="hi"):
    return RequestFingerprint(
        model="model-a",
        prompt=prompt,
        params=SamplingParams(
            temperature=temperature,
            top_p=top_p,
            top_k=top_k,
            max_tokens=max_tokens,
        ),
    )


def codes(report):
    return {finding.code for finding in report.findings}


class CorrectCoalescingTests(unittest.TestCase):
    def test_identical_requests_share_one_in_flight_entry(self):
        fp = make_fp(temperature=0.2)
        key = full_cache_key(fp)
        report = validate_correct(
            [
                Submit("c1", fp),
                Submit("c2", fp),
                Complete(key, "same-result"),
            ]
        )

        self.assertEqual(report.responses["c1"].status, "ok")
        self.assertEqual(report.responses["c2"].status, "ok")
        self.assertEqual(report.responses["c1"].payload, "same-result")
        self.assertEqual(report.responses["c2"].payload, "same-result")
        self.assertEqual(report.cache[key].payload, "same-result")
        self.assertEqual(report.remaining_in_flight, {})
        self.assertEqual(
            [event.action for event in report.ref_events],
            ["acquire", "acquire", "release", "release"],
        )

    def test_different_temperature_uses_different_key_and_in_flight_entry(self):
        cold = make_fp(temperature=0.0)
        hot = make_fp(temperature=1.0)
        cold_key = full_cache_key(cold)
        hot_key = full_cache_key(hot)

        self.assertNotEqual(cold_key, hot_key)
        report = validate_correct(
            [
                Submit("cold", cold),
                Submit("hot", hot),
                Complete(cold_key, "cold-result"),
                Complete(hot_key, "hot-result"),
            ]
        )

        self.assertEqual(report.responses["cold"].payload, "cold-result")
        self.assertEqual(report.responses["hot"].payload, "hot-result")
        self.assertEqual(set(report.cache), {cold_key, hot_key})

    def test_different_top_p_top_k_and_max_tokens_also_change_key(self):
        base = make_fp()
        self.assertNotEqual(
            full_cache_key(base), full_cache_key(make_fp(top_p=0.5))
        )
        self.assertNotEqual(
            full_cache_key(base), full_cache_key(make_fp(top_k=10))
        )
        self.assertNotEqual(
            full_cache_key(base), full_cache_key(make_fp(max_tokens=4))
        )

    def test_cache_hit_does_not_create_in_flight_reference(self):
        fp = make_fp()
        key = full_cache_key(fp)
        cached = CacheEntry(key=key, fingerprint=fp, payload="cached")
        report = validate_correct(
            [Submit("later", fp)], initial_cache={key: cached}
        )

        self.assertEqual(report.responses["later"].status, "cache_hit")
        self.assertEqual(report.responses["later"].payload, "cached")
        self.assertEqual(report.remaining_in_flight, {})
        self.assertEqual(report.ref_events, [])


class CancellationTests(unittest.TestCase):
    def test_partial_cancel_keeps_remaining_subscriber_and_result(self):
        fp = make_fp()
        key = full_cache_key(fp)
        report = validate_correct(
            [
                Submit("c1", fp),
                Submit("c2", fp),
                Cancel("c1", key),
                Complete(key, "result-for-c2"),
            ]
        )

        self.assertEqual(report.responses["c1"].status, "cancelled")
        self.assertIsNone(report.responses["c1"].payload)
        self.assertEqual(report.responses["c2"].status, "ok")
        self.assertEqual(report.responses["c2"].payload, "result-for-c2")
        self.assertNotIn(key, report.remaining_in_flight)

    def test_cancel_competition_empty_result_is_diagnosed(self):
        fp = make_fp()
        key = full_cache_key(fp)
        events = [
            Submit("c1", fp),
            Submit("c2", fp),
            Cancel("c1", key),
            Complete(key, "real-result"),
        ]
        observed = [
            ObservedDelivery("c1", "cancelled", None, key),
            ObservedDelivery("c2", "ok", None, key),
        ]
        observed_refs = [
            RefEvent(1, "c1", "acquire", key),
            RefEvent(2, "c2", "acquire", key),
            RefEvent(3, "c1", "release", key),
            RefEvent(4, "c2", "release", key),
        ]
        report = validate(
            ObservedScenario(
                events=events,
                observed_deliveries=observed,
                observed_ref_events=observed_refs,
            )
        )

        self.assertIn("WRONG_STATUS", codes(report))
        messages = " ".join(item.message for item in report.findings)
        self.assertIn("c2", messages)

    def test_last_cancel_removes_in_flight_entry_and_releases_refs(self):
        fp = make_fp()
        key = full_cache_key(fp)
        report = validate_correct(
            [
                Submit("only", fp),
                Cancel("only", key),
            ]
        )

        self.assertEqual(report.responses["only"].status, "cancelled")
        self.assertEqual(report.remaining_in_flight, {})
        self.assertEqual(
            [event.action for event in report.ref_events],
            ["acquire", "release"],
        )

    def test_lost_subscription_after_cancel_is_diagnosed(self):
        fp = make_fp()
        key = full_cache_key(fp)
        events = [
            Submit("c1", fp),
            Submit("c2", fp),
            Cancel("c1", key),
            Complete(key, "shared"),
        ]
        observed = [
            ObservedDelivery("c1", "cancelled", None, key),
        ]
        report = validate(
            ObservedScenario(events=events, observed_deliveries=observed)
        )

        self.assertIn("LOST_SUBSCRIBER", codes(report))
        finding = next(item for item in report.findings if item.code == "LOST_SUBSCRIBER")
        self.assertEqual(finding.clients, ["c2"])


class TimeoutAndDuplicateTests(unittest.TestCase):
    def test_timeout_delivers_timeout_to_all_subscribers_and_releases_refs(self):
        fp = make_fp()
        key = full_cache_key(fp)
        report = validate_correct(
            [
                Submit("c1", fp),
                Submit("c2", fp),
                Timeout(key),
            ]
        )

        self.assertEqual(report.responses["c1"].status, "timeout")
        self.assertEqual(report.responses["c2"].status, "timeout")
        self.assertEqual(report.remaining_in_flight, {})
        self.assertNotIn(key, report.cache)
        actions = [event.action for event in report.ref_events]
        self.assertEqual(actions, ["acquire", "acquire", "release", "release"])

    def test_duplicate_result_after_timeout_is_diagnosed(self):
        fp = make_fp()
        key = full_cache_key(fp)
        events = [Submit("c1", fp), Timeout(key)]
        observed = [
            ObservedDelivery("c1", "timeout", None, key),
            ObservedDelivery("c1", "ok", "late", key),
        ]
        report = validate(
            ObservedScenario(events=events, observed_deliveries=observed)
        )

        self.assertIn("DUPLICATE_RESULT", codes(report))
        self.assertIn("WRONG_STATUS", codes(report))

    def test_duplicate_complete_on_terminal_entry_is_ignored(self):
        fp = make_fp()
        key = full_cache_key(fp)
        engine = CoalescingEngine()
        engine.process(
            [
                Submit("c1", fp),
                Complete(key, "first"),
                Complete(key, "second"),
            ]
        )

        self.assertEqual(engine.responses["c1"].payload, "first")
        self.assertEqual(len(engine.ref_events), 2)
        self.assertEqual(engine.cache[key].payload, "first")


class ReferenceTests(unittest.TestCase):
    def test_missing_release_is_diagnosed_as_ref_leak(self):
        fp = make_fp()
        key = full_cache_key(fp)
        events = [
            Submit("c1", fp),
            Submit("c2", fp),
            Cancel("c1", key),
            Complete(key, "result"),
        ]
        observed_refs = [
            RefEvent(1, "c1", "acquire", key),
            RefEvent(2, "c2", "acquire", key),
            RefEvent(3, "c1", "release", key),
        ]
        report = validate(
            ObservedScenario(
                events=events,
                observed_ref_events=observed_refs,
                observed_deliveries=[
                    ObservedDelivery("c1", "cancelled", None, key),
                    ObservedDelivery("c2", "ok", "result", key),
                ],
            )
        )

        self.assertIn("REF_LEAK", codes(report))

    def test_empty_in_flight_snapshot_is_diagnosed(self):
        fp = make_fp()
        key = full_cache_key(fp)
        scenario = ObservedScenario(
            events=[Submit("c1", fp)],
            observed_in_flight={
                key: InFlightEntry(
                    key=key, fingerprint=fp, subscribers=[]
                )
            },
        )
        report = validate(scenario)
        self.assertIn("EMPTY_IN_FLIGHT", codes(report))


class WrongMergeAndCachePollutionTests(unittest.TestCase):
    def test_legacy_key_ignores_temperature_and_sampling_params(self):
        fp_a = make_fp(temperature=0.0, top_p=0.8, top_k=10, max_tokens=8)
        fp_b = make_fp(temperature=1.0, top_p=0.95, top_k=80, max_tokens=32)

        self.assertEqual(legacy_cache_key(fp_a), legacy_cache_key(fp_b))
        self.assertNotEqual(full_cache_key(fp_a), full_cache_key(fp_b))

    def test_wrong_merge_of_different_params_is_diagnosed(self):
        cold = make_fp(temperature=0.0)
        hot = make_fp(temperature=1.0)
        bad_key = legacy_cache_key(cold)
        events = [
            Submit("cold", cold),
            Submit("hot", hot),
            Complete(bad_key, "cold-result"),
        ]
        observed = [
            ObservedDelivery("cold", "ok", "cold-result", bad_key),
            ObservedDelivery("hot", "ok", "cold-result", bad_key),
        ]
        observed_refs = [
            RefEvent(1, "cold", "acquire", full_cache_key(cold)),
            RefEvent(2, "hot", "acquire", full_cache_key(hot)),
            RefEvent(3, "cold", "release", bad_key),
            RefEvent(4, "hot", "release", bad_key),
        ]
        report = validate(
            ObservedScenario(
                events=events,
                observed_deliveries=observed,
                observed_ref_events=observed_refs,
            )
        )

        self.assertIn("WRONG_MERGE", codes(report))
        self.assertIn("WRONG_PAYLOAD", codes(report))
        finding = next(item for item in report.findings if item.code == "WRONG_MERGE")
        self.assertEqual(finding.clients, ["cold", "hot"])
        self.assertIn("温度", finding.recovery)

    def test_cache_pollution_from_legacy_key_is_diagnosed(self):
        cold = make_fp(temperature=0.0)
        bad_key = legacy_cache_key(cold)
        observed_cache = {
            bad_key: CacheEntry(
                key=bad_key,
                fingerprint=cold,
                payload="cold-result",
            )
        }
        events = [Submit("hot", make_fp(temperature=1.0))]
        observed = [
            ObservedDelivery("hot", "ok", "cold-result", bad_key)
        ]
        report = validate(
            ObservedScenario(
                events=events,
                observed_deliveries=observed,
                observed_cache=observed_cache,
            )
        )

        self.assertIn("CACHE_KEY_MISSING_PARAMS", codes(report))
        self.assertIn("CACHE_POLLUTION", codes(report))
        self.assertIn("WRONG_MERGE", codes(report))

    def test_recovery_action_is_attached_to_every_error_finding(self):
        cold = make_fp(temperature=0.0)
        hot = make_fp(temperature=1.0)
        bad_key = legacy_cache_key(cold)
        report = validate(
            ObservedScenario(
                events=[
                    Submit("cold", cold),
                    Submit("hot", hot),
                    Complete(bad_key, "cold"),
                ],
                observed_deliveries=[
                    ObservedDelivery("cold", "ok", "cold", bad_key),
                    ObservedDelivery("hot", "ok", "cold", bad_key),
                ],
            )
        )

        errors = [item for item in report.findings if item.severity == "error"]
        self.assertTrue(errors)
        for finding in errors:
            self.assertTrue(finding.recovery.strip())


if __name__ == "__main__":
    unittest.main()

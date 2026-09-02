"""Regression tests for pricing, failure handling and effective dating.

Standard library only, in keeping with the rest of the package:

    python test_pricing.py

Every expected figure here is measured from `official_usage_events`, not copied
from a price page, and the sample size behind each is named in the test. Two rules
worth keeping in mind if you change them:

* A provider currently reconciling to the invoice (Topaz, Veo, Freepik, Tripo,
  Kling, Seedance) has tests asserting it does not move. Those are the regression
  guard, not decoration -- the August investigation found two separate fixes that
  each corrected one provider while quietly breaking another.
* A test that asserts a rate should say what evidence set it, so the next person
  re-measuring knows whether their new number disagrees with the invoice or just
  with this file.
"""

from __future__ import annotations

import json
import sqlite3
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

import auto_tracker as at  # noqa: E402
import pricing_rules as pr  # noqa: E402
import reconcile_official as rec  # noqa: E402
import tracker_db as db  # noqa: E402

CREDITS_PER_USD = 211.0
TABLE = db.load_pricing_table()

#: Rates are all measured post-2026-08-08, so tests date themselves into that era
#: unless they are specifically about the price change.
AUG = "2026-08-20T12:00:00+02:00"
JUL = "2026-07-20T12:00:00+02:00"


def usd(class_type, inputs, when=AUG):
    """USD the live estimator would book for this node."""
    return at._estimate_price_badge_credits(class_type, inputs, None, when=when) / CREDITS_PER_USD


class GeminiPricing(unittest.TestCase):
    """The largest August discrepancy: $429.01 tracked against $637.19 billed."""

    def test_flash_by_resolution(self):
        # Means over the 1120/1680/2520 output-token buckets, post-2026-08-08:
        # n = 1124 / 1150 / 514 official events, each with sd under 0.004.
        for resolution, expected in (("1K", 0.083062), ("2K", 0.124611), ("4K", 0.183589)):
            with self.subTest(resolution=resolution):
                self.assertAlmostEqual(
                    usd("GeminiNanoBanana2", {"resolution": resolution}), expected, places=5
                )

    def test_pro_by_resolution(self):
        # 3 Pro renders 1K and 2K at the same 1120 output tokens and charges the
        # same for both; 4K doubles. n = 1233 and 26.
        for resolution, expected in (("1K", 0.167130), ("2K", 0.167130), ("4K", 0.293620)):
            with self.subTest(resolution=resolution):
                self.assertAlmostEqual(
                    usd("GeminiImage2Node", {"model": "gemini-3-pro-image", "resolution": resolution}),
                    expected,
                    places=5,
                )

    def test_pro_is_not_priced_at_the_flash_rate(self):
        """The actual August bug, in one assertion.

        A single "Nano Banana" entry at 14.7 credits covered GeminiImage2Node as
        well as the Flash nodes, so 1159 runs of a model costing ~$0.167 were
        booked at ~$0.070. Pro must stay materially above Flash at every size.
        """
        for resolution in ("1K", "2K", "4K"):
            flash = usd("GeminiNanoBanana2", {"resolution": resolution})
            pro = usd("GeminiImage2Node", {"model": "gemini-3-pro-image", "resolution": resolution})
            # Narrowest real gap is 1.34x, at 2K. The bug had the ratio at 1.00.
            self.assertGreater(pro, flash * 1.3, f"3 Pro priced near Flash at {resolution}")

    def test_model_widget_beats_the_node(self):
        """GeminiImage2Node runs either model; the widget decides, not the class."""
        as_flash = usd("GeminiImage2Node", {"model": "Nano Banana 2 (Gemini 3.1 Flash Image)", "resolution": "2K"})
        as_pro = usd("GeminiImage2Node", {"model": "gemini-3-pro-image-preview", "resolution": "2K"})
        self.assertAlmostEqual(as_flash, 0.124611, places=5)
        self.assertAlmostEqual(as_pro, 0.167130, places=5)

    def test_aspect_ratio_falls_back_to_the_model_mean(self):
        """68% of August rows recorded an aspect ratio, not a size.

        "auto"/"1:1"/"21:9" say nothing about price. Those runs must still price
        from the model's cross-resolution mean rather than returning nothing and
        falling through to a name-based lookup, which is what sent 1120 Pro rows
        back to the Flash rate during the recalculation.
        """
        for resolution in ("auto", "1:1", "21:9", "16:9"):
            with self.subTest(resolution=resolution):
                self.assertAlmostEqual(
                    usd("GeminiNanoBanana2", {"resolution": resolution}), 0.118731, places=5
                )
                self.assertAlmostEqual(
                    usd("GeminiImage2Node", {"model": "gemini-3-pro-image", "resolution": resolution}),
                    0.169739,
                    places=5,
                )

    def test_legacy_2_5_flash_node(self):
        # Output is always 1290 tokens; n=85, sd 0.00013.
        self.assertAlmostEqual(usd("GeminiImageNode", {}), 0.039216, places=5)


class EffectiveDatedPricing(unittest.TestCase):
    """Vertex raised Gemini image prices between 2026-08-07 and 2026-08-10."""

    def test_rate_differs_across_the_price_change(self):
        before = usd("GeminiNanoBanana2", {"resolution": "2K"}, when="2026-08-05")
        after = usd("GeminiNanoBanana2", {"resolution": "2K"}, when="2026-08-20")
        self.assertAlmostEqual(before, 0.104062, places=5)
        self.assertAlmostEqual(after, 0.124611, places=5)
        self.assertGreater(after, before)

    def test_july_run_recalculated_today_keeps_july_price(self):
        """The point of the whole mechanism.

        Re-pricing an old row must use the rate in force when it ran, not the rate
        in force now -- otherwise every recalculation silently restates history.
        """
        self.assertAlmostEqual(usd("GeminiImage2Node", {"model": "gemini-3-pro-image", "resolution": "1K"}, when=JUL), 0.139461, places=5)
        self.assertAlmostEqual(usd("GeminiImage2Node", {"model": "gemini-3-pro-image", "resolution": "1K"}, when=AUG), 0.167130, places=5)

    def test_boundary_is_inclusive_on_both_sides(self):
        self.assertAlmostEqual(usd("GeminiNanoBanana2", {"resolution": "1K"}, when="2026-08-07"), 0.069919, places=5)
        self.assertAlmostEqual(usd("GeminiNanoBanana2", {"resolution": "1K"}, when="2026-08-08"), 0.083062, places=5)

    def test_table_entries_are_effective_dated_too(self):
        self.assertAlmostEqual(db.calculate_price("Nano Banana", 1, 0, as_of=JUL).credits, 19.94, places=2)
        self.assertAlmostEqual(db.calculate_price("Nano Banana", 1, 0, as_of=AUG).credits, 25.05, places=2)

    def test_price_before_the_earliest_slice_uses_the_oldest_rate(self):
        """Rather than reporting unknown, which would blank out old history."""
        resolved = db.calculate_price("Nano Banana", 1, 0, as_of="2020-01-01")
        self.assertEqual(resolved.pricing_status, pr.PRICING_PRICED)
        self.assertAlmostEqual(resolved.credits, 19.94, places=2)

    def test_undated_entries_still_work(self):
        """Backward compatibility: a flat `credits` entry needs no migration."""
        resolved = db.calculate_price("Gemini Image (2.5 Flash)", 1, 0, as_of=AUG)
        self.assertAlmostEqual(resolved.credits, 8.27, places=2)


class GptImagePricing(unittest.TestCase):
    """66 August runs booked $0 after the runtime-price header stopped arriving."""

    def test_priced_by_requested_size(self):
        # Means over runs the provider priced exactly: n=263 / 137 / 18.
        self.assertAlmostEqual(usd("OpenAIGPTImage1", {"resolution": "auto"}), 0.19488, places=5)
        self.assertAlmostEqual(usd("OpenAIGPTImage1", {"resolution": "3840x2160"}), 0.44976, places=5)
        self.assertAlmostEqual(usd("OpenAIGPTImage1", {"resolution": "1080p"}), 0.17318, places=5)

    def test_v2_node_is_much_cheaper(self):
        """~15x below OpenAIGPTImage1; sharing one rate would wreck both."""
        self.assertAlmostEqual(usd("OpenAIGPTImageNodeV2", {"resolution": "1080p"}), 0.01751, places=5)
        self.assertLess(usd("OpenAIGPTImageNodeV2", {"resolution": "auto"}) * 5, usd("OpenAIGPTImage1", {"resolution": "auto"}))

    def test_unlisted_size_still_costs_something(self):
        """The regression that started this: never silently zero."""
        self.assertGreater(usd("OpenAIGPTImage1", {"resolution": "1536x2048"}), 0.0)

    def test_quality_is_kept_in_usage_metadata(self):
        summary = json.loads(
            at._extract_input_summary(
                {
                    "model": "gpt-image-2",
                    "size": "Custom",
                    "quality": "medium",
                    "prompt": "private prompt text",
                }
            )
        )
        self.assertEqual(summary["quality"], "medium")
        self.assertNotIn("prompt", summary)

    def test_table_entry_exists_as_a_backstop(self):
        """The header can stop arriving again. A rule must survive it."""
        resolved = db.calculate_price("GPT Image", 1, 0, as_of=AUG, class_type="OpenAIGPTImage1")
        self.assertEqual(resolved.pricing_status, pr.PRICING_PRICED)
        self.assertGreater(resolved.credits, 0)


class NewlyPricedProviders(unittest.TestCase):
    def test_flux3_video_per_second(self):
        """0.2431/s at 720p and 0.4147/s at 1080p reproduce all 16 August events.

        5s/7s/10s at the two resolutions give exactly the five distinct amounts
        BFL billed: 1.2155, 1.7017, 2.0735, 2.9029, 4.1470.
        """
        cases = {
            ("720p", 5): 1.2155,
            ("720p", 7): 1.7017,
            ("1080p", 5): 2.0735,
            ("1080p", 7): 2.9029,
            ("1080p", 10): 4.1470,
        }
        for (resolution, duration), expected in cases.items():
            with self.subTest(resolution=resolution, duration=duration):
                self.assertAlmostEqual(
                    usd("Flux3ImageToVideoNode", {"resolution": resolution, "duration": duration}),
                    expected,
                    places=4,
                )

    def test_flux3_was_previously_free(self):
        """BFL billed $34.19 in August against $0.00 tracked."""
        self.assertGreater(usd("Flux3ImageToVideoNode", {"resolution": "1080p", "duration": 5}), 2.0)

    def test_tencent_3d_part(self):
        self.assertAlmostEqual(usd("Tencent3DPartNode", {}), 0.60, places=4)

    def test_tencent_hunyuan_tiers(self):
        """0.70 plain, 0.90 with multi-view, 1.10 also with a custom face count."""
        plain = usd("TencentTextToModelNode", {"generate_type": "Normal", "pbr": True})
        self.assertAlmostEqual(plain, 0.70, places=4)
        multiview = usd(
            "TencentImageToModelNode",
            {"generate_type": "Normal", "pbr": True, "image_left": ["n", 0]},
        )
        self.assertAlmostEqual(multiview, 0.90, places=4)

    def test_meshy_endpoints(self):
        # Blends of the two API generations in August's proportions; the v1 and v2
        # APIs bill the same endpoint differently and the node cannot tell which.
        self.assertAlmostEqual(usd("MeshyImageToModelNode", {}), 1.559, places=3)
        self.assertAlmostEqual(usd("MeshyMultiImageToModelNode", {}), 1.298, places=3)
        self.assertAlmostEqual(usd("MeshyRigModelNode", {}), 0.286, places=3)
        self.assertAlmostEqual(usd("MeshyTextureNode", {}), 0.572, places=3)


class UnchangedProviders(unittest.TestCase):
    """Providers that already reconciled. These must not move."""

    def test_veo_rates(self):
        self.assertAlmostEqual(usd("Veo3VideoGenerationNode", {"resolution": "1080p", "duration": 8}), 1.6, places=4)

    def test_kling_v3_per_second(self):
        """generate_audio defaults to True, so the audio rate is the default path."""
        silent = {"resolution": "1080p", "duration": 5, "generate_audio": False}
        self.assertAlmostEqual(usd("KlingVideoNode", silent), 5 * 0.112, places=4)
        self.assertAlmostEqual(usd("KlingVideoNode", {**silent, "resolution": "720p"}), 5 * 0.084, places=4)
        self.assertAlmostEqual(
            usd("KlingVideoNode", {"resolution": "1080p", "duration": 5}), 5 * 0.168, places=4
        )

    def test_kling_still_priced_by_its_estimator(self):
        for class_type in ("KlingVideoNode", "KlingFirstLastFrameNode", "KlingOmniProEditVideoNode"):
            with self.subTest(class_type=class_type):
                self.assertGreater(
                    usd(class_type, {"resolution": "1080p", "duration": 5}), 0.0, "Kling lost its estimator"
                )

    def test_seedance_per_second_of_output(self):
        """Fitted against official billing; must not regress to the old
        per_second-times-wall-clock rule that booked a 666s job at 13331 credits."""
        inputs = {"model": "Seedance 2.0 Pro", "resolution": "1080p", "duration": 5}
        self.assertAlmostEqual(
            usd("ByteDance2TextToVideoNode", inputs), 5 * 0.5351303 + 0.0223223, places=4
        )
        # A variant with no fitted rate must fall through, not invent one.
        self.assertEqual(usd("ByteDance2TextToVideoNode", {**inputs, "model": "Seedance 2.0 Fast"}), 0.0)

    def test_seedance_table_fallback_is_not_per_second(self):
        entry = TABLE["Seedance 2.0"]
        self.assertEqual(entry["pricing_mode"], "fixed_per_run")
        self.assertNotIn("credits_per_second", entry)


class UnknownPricingSafety(unittest.TestCase):
    """"cost unknown" and "known zero" are different answers."""

    def test_missing_entry_is_unknown_not_zero(self):
        resolved = db.calculate_price("A Node Nobody Has Priced", 1, 0, as_of=AUG)
        self.assertEqual(resolved.pricing_status, pr.PRICING_UNKNOWN)
        self.assertEqual(resolved.credits, 0.0)

    def test_detection_only_entry_is_unknown_not_zero(self):
        """`manual` means the rate lives elsewhere, never that the node is free."""
        resolved = db.calculate_price("Runway", 1, 0, as_of=AUG)
        self.assertEqual(resolved.pricing_status, pr.PRICING_UNKNOWN)

    def test_free_is_the_only_real_zero(self):
        resolved = pr.resolve_entry_price({"pricing_mode": "free"}, name="Free Node", when=AUG)
        self.assertEqual(resolved.pricing_status, pr.PRICING_KNOWN_ZERO)
        self.assertEqual(resolved.credits, 0.0)

    def test_paid_mode_with_a_zero_rate_is_unknown(self):
        """An incomplete rule must not read as free."""
        resolved = pr.resolve_entry_price(
            {"pricing_mode": "fixed_per_run", "credits": 0}, name="Half Written", when=AUG
        )
        self.assertEqual(resolved.pricing_status, pr.PRICING_UNKNOWN)

    def test_resolved_price_names_the_rule(self):
        """So a wrong number leads to the line that caused it."""
        resolved = db.calculate_price("Nano Banana Pro", 1, 0, as_of=AUG)
        self.assertEqual(resolved.rule, "Nano Banana Pro@2026-08-08")

    def test_class_type_resolves_when_the_stored_name_is_stale(self):
        """Rows carry the partner name the OLD table stamped on them.

        1120 August GeminiImage2Node rows say "Nano Banana". Believing that label
        prices 3 Pro at the Flash rate all over again, so the class type wins.
        """
        resolved = db.calculate_price("Nano Banana", 1, 0, as_of=AUG, class_type="GeminiImage2Node")
        self.assertEqual(resolved.rule, "Nano Banana Pro@2026-08-08")
        self.assertAlmostEqual(resolved.credits, 35.81, places=2)

    def test_class_type_alias_lookup(self):
        """Aliases in the table must be reachable from the DB layer."""
        resolved = db.calculate_price("Kling Omni Pro Edit Video", 1, 0, as_of=AUG, class_type="KlingOmniProEditVideoNode")
        self.assertEqual(resolved.pricing_status, pr.PRICING_PRICED)


class PricingTableIntegrity(unittest.TestCase):
    def test_table_validates(self):
        self.assertEqual(pr.validate_pricing_table(TABLE), [])

    def test_no_class_type_claimed_twice(self):
        """The Gemini bug was two nodes sharing one entry. Never again."""
        seen: dict[str, str] = {}
        for name, entry in TABLE.items():
            for alias in entry.get("auto_detect_class_types", []) or []:
                key = str(alias).casefold()
                self.assertNotIn(key, seen, f"{alias} claimed by {seen.get(key)} and {name}")
                seen[key] = name

    def test_gemini_nodes_are_separate_entries(self):
        flash = TABLE["Nano Banana"]["auto_detect_class_types"]
        pro = TABLE["Nano Banana Pro"]["auto_detect_class_types"]
        self.assertIn("GeminiNanoBanana2", flash)
        self.assertIn("GeminiImage2Node", pro)
        self.assertNotIn("GeminiImage2Node", flash)

    def test_defaults_match_the_shipped_table(self):
        """The in-memory fallback used to restore the exact bug being fixed."""
        defaults = db.DEFAULT_PRICING_TABLE
        self.assertNotIn("GeminiImage2Node", defaults["Nano Banana"]["auto_detect_class_types"])
        self.assertEqual(defaults["Seedance 2.0"]["pricing_mode"], "fixed_per_run")


class FailedExecutionHandling(unittest.TestCase):
    """A failure is not evidence the provider did not charge."""

    def setUp(self):
        # ignore_cleanup_errors because tracker_db opens its connections with
        # `with sqlite3.connect(...)`, which commits but does not close, so Windows
        # can still hold the file when the temp directory is torn down. Harmless in
        # production, fatal to a test that insists on deleting the directory.
        self.dir = tempfile.TemporaryDirectory(ignore_cleanup_errors=True)
        self.addCleanup(self.dir.cleanup)
        self.db = Path(self.dir.name) / "usage.db"
        db.initialize_database(self.db)
        self._exec(
                """CREATE TABLE IF NOT EXISTS official_usage_events (
                       id INTEGER PRIMARY KEY AUTOINCREMENT,
                       event_id TEXT UNIQUE, created_at TEXT, event_type TEXT,
                       api_name TEXT, model TEXT, credits REAL, usd REAL,
                       raw_params TEXT, synced_at TEXT, pricing_basis TEXT)"""
        )

    def _insert(self, **kwargs):
        fields = {
            "timestamp": "2026-08-15T10:00:00+00:00",
            "project_name": "P",
            "user_name": "U",
            "workflow_name": "W",
            "partner_node_name": "Nano Banana",
            "pricing_mode": "execution_error_unconfirmed",
            "quantity": 1,
            "duration_seconds": 3.0,
            "resolution": "2K",
            "estimated_credits": 0.0,
            "estimated_usd": 0.0,
            "notes": "",
            "node_class_type": "GeminiNanoBanana2",
            "model_name": "",
            "input_summary": "",
            "source": "prompt_scan_error",
            "dedupe_key": "",
            "pricing_status": pr.PRICING_PRICED,
            "billing_state": pr.BILLING_UNCONFIRMED,
            "unconfirmed_credits": 26.29,
            "official_event_id": "",
        }
        fields.update(kwargs)
        cols = ", ".join(fields)
        marks = ", ".join("?" for _ in fields)
        self._exec(f"INSERT INTO credit_usage ({cols}) VALUES ({marks})", tuple(fields.values()))

    def _exec(self, sql, params=()):
        conn = sqlite3.connect(self.db)
        try:
            conn.execute(sql, params)
            conn.commit()
        finally:
            conn.close()

    def _event(self, created_at, usd_amount, event_id, api_name="vertexai"):
        self._exec(
            """INSERT INTO official_usage_events
               (event_id, created_at, event_type, api_name, model, credits, usd, raw_params, pricing_basis)
               VALUES (?, ?, 'api_usage_completed', ?, 'gemini-3.1-flash-image', ?, ?, '{}', 'official_credits')""",
            (event_id, created_at, api_name, usd_amount * CREDITS_PER_USD, usd_amount),
        )

    def _run(self, **kwargs):
        return rec.reconcile(
            db_path=self.db, start="2026-08-01", end="2026-09-01", apply=True, **kwargs
        )

    def test_failure_before_the_paid_call_stays_zero(self):
        """Case A: no billing event, and the feed is demonstrably alive."""
        self._insert()
        # Healthy feed nearby, but nothing at the run's own moment.
        self._event("2026-08-15T09:00:00Z", 0.12, "other-1")
        self._event("2026-08-15T11:30:00Z", 0.12, "other-2")
        self._run()
        row = self._read()
        self.assertEqual(row["billing_state"], pr.BILLING_NOT_BILLED)
        self.assertEqual(row["estimated_credits"], 0.0)
        self.assertEqual(row["pricing_status"], pr.PRICING_KNOWN_ZERO)

    def test_failure_after_the_paid_call_is_charged(self):
        """Case B: the provider billed while our workflow was dying."""
        self._insert()
        self._event("2026-08-15T10:00:20Z", 0.1246, "billed-1")
        self._run()
        row = self._read()
        self.assertEqual(row["billing_state"], pr.BILLING_CONFIRMED)
        self.assertAlmostEqual(row["estimated_usd"], 0.1246, places=4)
        self.assertEqual(row["official_event_id"], "billed-1")

    def test_undeterminable_stays_unconfirmed(self):
        """Case C: no event AND no feed coverage. Never silently zero."""
        self._insert()  # no events at all
        self._run()
        row = self._read()
        self.assertEqual(row["billing_state"], pr.BILLING_UNCONFIRMED)

    def test_a_successful_run_does_not_lose_its_event_to_a_failure(self):
        """A failure may only claim billing nothing else accounts for."""
        self._insert(
            pricing_mode="runtime_price",
            source="runtime_price",
            estimated_credits=26.29,
            estimated_usd=0.1246,
            billing_state=pr.BILLING_CONFIRMED,
            dedupe_key="ok-1",
        )
        self._insert(dedupe_key="failed-1")
        self._event("2026-08-15T10:00:10Z", 0.1246, "the-only-event")
        self._run()
        failed = self._read("dedupe_key = 'failed-1'")
        self.assertEqual(failed["billing_state"], pr.BILLING_NOT_BILLED)

    def test_provisional_cost_is_kept_for_audit(self):
        self._insert()
        self._run()
        self.assertGreater(self._read()["unconfirmed_credits"], 0.0)

    def test_original_credits_are_preserved(self):
        """Nothing a recalculation touches is unrecoverable."""
        self._insert(
            pricing_mode="fixed_per_run",
            source="prompt_scan",
            estimated_credits=14.7,
            estimated_usd=0.0697,
            billing_state=pr.BILLING_CONFIRMED,
        )
        self._run()
        row = self._read()
        self.assertAlmostEqual(row["original_credits"], 14.7, places=2)
        self.assertIsNotNone(row["repriced_at"])

    def _read(self, where="1=1"):
        conn = sqlite3.connect(self.db)
        try:
            conn.row_factory = sqlite3.Row
            return conn.execute(
                f"SELECT * FROM credit_usage WHERE {where} ORDER BY id DESC LIMIT 1"
            ).fetchone()
        finally:
            conn.close()


class RepricingSafety(unittest.TestCase):
    """What must NOT be re-priced."""

    def _row(self, **kwargs):
        base = {
            "id": 1,
            "node_class_type": "KlingVideoNode",
            "pricing_mode": "price_badge_estimate",
            "source": "prompt_scan_price_badge",
            "input_summary": "",
            "estimated_credits": 100.0,
        }
        base.update(kwargs)
        return base

    def test_provider_priced_rows_are_left_alone(self):
        self.assertFalse(rec.is_repriceable(self._row(), "runtime_price"))
        self.assertFalse(rec.is_repriceable(self._row(), "runtime_price_unmapped"))

    def test_duration_dependent_estimates_are_left_alone(self):
        """We no longer know the video's length, only how long the node ran."""
        self.assertFalse(rec.is_repriceable(self._row(), "prompt_scan_price_badge"))

    def test_flat_table_lookups_are_repriced(self):
        self.assertTrue(rec.is_repriceable(self._row(pricing_mode="fixed_per_run"), "prompt_scan"))
        self.assertTrue(rec.is_repriceable(self._row(pricing_mode="unknown"), "prompt_scan"))

    def test_serverless_rows_judged_on_upstream_not_mode(self):
        """Serverless rows all wear mode `runpod_credit_usage`; 492 August Gemini
        rows were flat lookups hiding behind it."""
        row = self._row(node_class_type="GeminiNanoBanana2", pricing_mode="runpod_credit_usage")
        self.assertTrue(rec.is_repriceable(row, "prompt_scan"))
        self.assertFalse(rec.is_repriceable(row, "runtime_price"))

    def test_stored_duration_is_never_fed_to_a_rate(self):
        """duration_seconds is execution wall-clock, not output length."""
        row = {
            "resolution": "1080p",
            "model_name": "",
            "duration_seconds": 666.0,
            "input_summary": "",
        }
        self.assertNotIn("duration", rec._row_inputs(row))


if __name__ == "__main__":
    unittest.main(verbosity=2)

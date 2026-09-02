"""Re-price recorded runs, and settle the ones we were never sure about.

Three jobs, all of which need the provider's own billing feed
(`official_usage_events`) sitting in the same database as our estimates:

1. **Re-price by rule.** A row estimated under a wrong or missing rule is
   recomputed with the rule in force *on the day it ran*. Rows the provider priced
   directly (the runtime-price header) are never touched -- they are already the
   right answer, and overwriting exact figures with estimates would be a
   regression dressed as a fix.

2. **Settle failed runs.** A workflow that dies after its paid API call is still
   billed. We cannot tell from our side which failures those were, but the
   provider can: a billing event next to a failed run, not already claimed by a
   successful one, is proof it was charged. A quiet window with a healthy feed is
   proof it was not. Neither proof available means it stays unconfirmed, which is
   the honest answer and the one the old code could not express.

3. **Report the residual.** Per provider: what we recorded, what we now record,
   what the invoice says, and what is still unexplained.

Nothing here invents money to close a gap. Re-pricing moves a figure only when a
rule says so; settlement moves one only when a real billing event backs it. What
cannot be justified is left visible as a gap rather than smoothed away.

Usage:
    python reconcile_official.py --start 2026-08-01 --end 2026-09-01          # dry run
    python reconcile_official.py --start 2026-08-01 --end 2026-09-01 --apply
"""

from __future__ import annotations

import argparse
import json
import sqlite3
import sys
from collections import defaultdict
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Iterable

sys.path.insert(0, str(Path(__file__).resolve().parent))

import pricing_rules  # noqa: E402
from tracker_db import (  # noqa: E402
    CREDITS_PER_USD,
    DB_PATH,
    calculate_price,
    initialize_database,
    load_pricing_table,
)

#: How far apart a run and its billing event may sit and still be the same event.
#: Generous because a long video job bills when it finishes, not when it starts,
#: and the two clocks are not the same clock.
DEFAULT_MATCH_WINDOW_SECONDS = 900

#: A failed run is only declared unbilled when the provider feed demonstrably
#: covers its neighbourhood. Without nearby events we cannot distinguish "nothing
#: was charged" from "nothing was synced", so the row stays unconfirmed.
FEED_COVERAGE_WINDOW_SECONDS = 6 * 3600

#: node_class_type prefix -> api_name in official_usage_events.
CLASS_PREFIX_TO_API: tuple[tuple[str, str], ...] = (
    ("GeminiNanoBanana", "vertexai"),
    ("GeminiImage", "vertexai"),
    ("Gemini", "vertexai"),
    ("OpenAIGPTImage", "openai"),
    ("OpenAI", "openai"),
    ("Kling", "kling"),
    ("ByteDance", "byteplus"),
    ("Meshy", "meshy"),
    ("Tencent", "tencent"),
    ("Flux3", "bfl"),
    ("Veo", "veo-new"),
    ("Topaz", "topaz"),
    ("Tripo", "tripo"),
    ("Magnific", "freepik"),
)

#: Providers billing under more than one api_name. Meshy runs two API generations
#: side by side ("meshy" and "meshy_v2") against one invoice line.
API_ALIASES: dict[str, str] = {"meshy_v2": "meshy"}

#: Sources whose figure came from the provider, not from us. Never re-priced.
AUTHORITATIVE_SOURCES = {"runtime_price", "runtime_price_unmapped"}

#: The only pricing modes worth re-pricing, and the reason each qualifies.
#:
#: A row is re-priced only where we now know strictly more than the code that
#: wrote it. That is true of a flat table lookup (`fixed_per_run` -- the stale
#: 14.7 Gemini rows), of a run nothing could price (`unknown`), and of the
#: `per_second` Seedance rows that multiplied execution wall-clock.
#:
#: It is emphatically NOT true of `price_badge_estimate`. Those were priced at
#: submit time by an estimator holding the node's full widget set -- video
#: duration, audio flag, camera mode -- and all we have kept is resolution and a
#: `duration_seconds` that records how long the NODE ran, not how long the video
#: is. Re-pricing them from that inflated Kling by $639 and Veo by $1.60 in the
#: first dry run: strictly less information, confidently applied. Leave them.
REPRICEABLE_MODES = {"fixed_per_run", "per_second", "unknown", "manual"}

#: Classes whose price depends only on fields we still have on the row.
#:
#: The reason `price_badge_estimate` is normally left alone is that the estimator
#: knew the video's duration and we no longer do. For these four providers there is
#: no duration in the formula at all -- Gemini and GPT Image key on resolution,
#: Tencent and Meshy on a flat per-endpoint rate -- so a row can be re-priced with
#: exactly the information the original estimate had, and the newer rate table is
#: strictly better. This is what lets the 442 Gemini rows written under the old
#: pre-recalibration rates be corrected.
DURATION_FREE_PREFIXES = ("Gemini", "OpenAIGPTImage", "Tencent", "Meshy")

#: Classes whose estimator may be re-run on a stored row.
#:
#: An estimator asked for a widget the row no longer carries does not decline --
#: it takes the widget's DEFAULT and returns a confident number. Hunyuan3D is the
#: worked example: without `enable_pbr` and the multi-view image inputs it prices
#: every run at the bare 0.50 base, when all 29 August runs billed 0.70 or more,
#: and the recalculation came out 38% under the invoice while looking precise.
#:
#: Only Gemini and GPT Image are priced purely from (model, resolution), both of
#: which survive on the row. Every other provider re-prices from its pricing-table
#: rate instead -- a measured mean, unbiased in aggregate, and incapable of being
#: quietly wrong because a boolean defaulted to False.
ESTIMATOR_SAFE_ON_REPRICE = ("Gemini", "OpenAIGPTImage")


def is_repriceable(row: sqlite3.Row, upstream: str) -> bool:
    """Whether we now know more about this row's price than whoever wrote it.

    Judged on `upstream` rather than `pricing_mode`, because a serverless row
    always reports mode `runpod_credit_usage` no matter how the worker arrived at
    the figure. 492 August Gemini rows were flat-rate table lookups wearing that
    mode, and reading the mode alone left every one of them on the stale 14.7.
    """
    if upstream in AUTHORITATIVE_SOURCES:
        return False
    if (row["pricing_mode"] or "") == "execution_error_unconfirmed":
        return False  # settled separately, against the provider feed
    if (row["node_class_type"] or "").startswith(DURATION_FREE_PREFIXES):
        return True
    if upstream in {"prompt_scan", "prompt_scan_result_confirmed"}:
        return True  # a flat pricing-table lookup, whatever mode it was filed as
    return (row["pricing_mode"] or "") in REPRICEABLE_MODES


def provider_for_class(class_type: str) -> str:
    for prefix, api in CLASS_PREFIX_TO_API:
        if (class_type or "").startswith(prefix):
            return api
    return ""


def canonical_api(api_name: str) -> str:
    api = (api_name or "").strip()
    return API_ALIASES.get(api, api)


def parse_timestamp(value: Any) -> datetime | None:
    text = str(value or "").strip()
    if not text:
        return None
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


@dataclass
class RowChange:
    row_id: int
    class_type: str
    provider: str
    old_credits: float
    new_credits: float
    old_status: str
    new_status: str
    new_billing_state: str
    rule: str
    official_event_id: str = ""
    reason: str = ""


@dataclass
class ProviderResult:
    provider: str
    old_usd: float = 0.0
    new_usd: float = 0.0
    official_usd: float = 0.0
    rows: int = 0
    repriced: int = 0
    settled_billed: int = 0
    settled_unbilled: int = 0
    still_unconfirmed: int = 0
    unknown_rows: int = 0
    orphan_events: int = 0
    orphan_usd: float = 0.0


@dataclass
class Report:
    providers: dict[str, ProviderResult] = field(default_factory=dict)
    changes: list[RowChange] = field(default_factory=list)
    unpriced_classes: dict[str, int] = field(default_factory=dict)
    #: (provider, event) pairs for billing the tracker never recorded a run for.
    orphans: list[tuple[str, dict[str, Any]]] = field(default_factory=list)

    def provider(self, name: str) -> ProviderResult:
        return self.providers.setdefault(name or "(unmapped)", ProviderResult(name or "(unmapped)"))


# --- re-pricing ------------------------------------------------------------


def _row_inputs(row: sqlite3.Row) -> dict[str, Any]:
    """Rebuild enough of the node's widgets to re-run the production estimators.

    Only the fields we persist survive -- resolution, model, duration, quantity --
    which is exactly the set every rate in the table keys on. Anything richer
    (connected image inputs, PBR toggles) is gone by now, so a run that needed one
    of those re-prices to its provider's flat fallback rather than its exact tier.
    """
    inputs: dict[str, Any] = {}
    resolution = (row["resolution"] or "").strip()
    if resolution:
        inputs["resolution"] = resolution
        inputs["size"] = resolution
    model = (row["model_name"] or "").strip()
    if model:
        inputs["model"] = model

    # Deliberately NOT duration_seconds. That column holds how long the node took
    # to execute, which is not how long the video it produced is -- the two differ
    # by an order of magnitude, and feeding the first into a per-second rate is the
    # exact arithmetic that once booked a 666-second Seedance job at 13331 credits.
    # Leaving it out makes every per-second estimator return zero and fall through
    # to its provider's flat mean, which is unbiased in aggregate and cannot
    # explode. A row whose true duration matters is better served by the mean than
    # by a wrong number that looks precise.

    summary = row["input_summary"] or ""
    if summary.startswith("{"):
        try:
            parsed = json.loads(summary)
        except (ValueError, TypeError):
            parsed = None
        if isinstance(parsed, dict):
            for key in ("resolution", "model", "size", "quality"):
                if key in parsed and key not in inputs and parsed[key] not in (None, "", 0):
                    inputs[key] = parsed[key]
    return inputs


def reprice_row(row: sqlite3.Row, estimator: Any, pricing_table: dict[str, Any]) -> tuple[float, str, str]:
    """(credits, pricing_status, rule) for a row, at the rate in force when it ran.

    Estimator first, because it reads resolution and duration and so resolves the
    tier; the pricing-table entry is the flat fallback behind it. Returns the
    estimator's own rate table, not a copy of it, so there is one source of truth
    for what a Gemini 2K run costs.
    """
    class_type = row["node_class_type"] or ""
    when = row["timestamp"]
    inputs = _row_inputs(row)

    credits = 0.0
    if estimator is not None and class_type.startswith(ESTIMATOR_SAFE_ON_REPRICE):
        try:
            credits = float(estimator(class_type, inputs, None, when=when) or 0.0)
        except Exception:
            credits = 0.0
    if credits > 0:
        return round(credits, 4), pricing_rules.PRICING_PRICED, f"estimator:{class_type}"

    resolved = calculate_price(
        row["partner_node_name"] or "",
        max(1, int(row["quantity"] or 1)),
        float(row["duration_seconds"] or 0.0),
        pricing_table=pricing_table,
        as_of=when,
        class_type=class_type,
    )
    return resolved.credits, resolved.pricing_status, resolved.rule


# --- matching against the provider feed ------------------------------------


def _load_events(connection: sqlite3.Connection, start: datetime, end: datetime) -> dict[str, list[dict[str, Any]]]:
    margin = timedelta(seconds=FEED_COVERAGE_WINDOW_SECONDS)
    events: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for row in connection.execute(
        "SELECT id, event_id, created_at, api_name, usd, pricing_basis FROM official_usage_events"
    ):
        when = parse_timestamp(row["created_at"])
        if when is None or not (start - margin <= when < end + margin):
            continue
        events[canonical_api(row["api_name"])].append(
            {
                "id": row["id"],
                "event_id": row["event_id"],
                "when": when,
                "usd": float(row["usd"] or 0.0),
                "basis": row["pricing_basis"],
                "claimed": False,
            }
        )
    for bucket in events.values():
        bucket.sort(key=lambda event: event["when"])
    return events


def _stamp_status(report: Report, row: sqlite3.Row, provider: str, reason: str) -> None:
    """Record a row's status without touching its figure.

    A row left alone by the recalculation still needs to say what it knows -- a
    reporting layer that can only distinguish "known zero" from "cost unknown" on
    the rows that happened to be re-priced is not much of an improvement. The
    figure is carried through unchanged; only the two status columns are written.
    """
    credits = float(row["estimated_credits"] or 0.0)
    status = pricing_rules.PRICING_PRICED if credits > 0 else pricing_rules.PRICING_UNKNOWN
    if (row["pricing_status"] or "") == status and (row["billing_state"] or ""):
        return
    if status == pricing_rules.PRICING_UNKNOWN:
        report.unpriced_classes[row["node_class_type"] or "(none)"] = (
            report.unpriced_classes.get(row["node_class_type"] or "(none)", 0) + 1
        )
    report.changes.append(
        RowChange(
            row_id=row["id"],
            class_type=row["node_class_type"] or "",
            provider=provider,
            old_credits=credits,
            new_credits=credits,
            old_status=row["pricing_status"] or "",
            new_status=status,
            new_billing_state=pricing_rules.BILLING_CONFIRMED,
            rule=row["pricing_rule"] or (row["pricing_mode"] or ""),
            official_event_id=row["official_event_id"] or "",
            reason=reason,
        )
    )


def _claim_nearest(
    events: list[dict[str, Any]], when: datetime, window_seconds: int
) -> dict[str, Any] | None:
    best: dict[str, Any] | None = None
    best_delta: float | None = None
    for event in events:
        if event["claimed"]:
            continue
        delta = abs((event["when"] - when).total_seconds())
        if delta > window_seconds:
            continue
        if best_delta is None or delta < best_delta:
            best_delta, best = delta, event
    if best is not None:
        best["claimed"] = True
    return best


def _feed_covers(events: list[dict[str, Any]], when: datetime) -> bool:
    """Whether the provider feed has anything at all near this moment.

    Guards the one inference that can silently under-report: concluding a failed
    run was never billed. If the feed simply has no data around then -- an outage,
    a sync that has not caught up -- absence of an event proves nothing.
    """
    return any(
        abs((event["when"] - when).total_seconds()) <= FEED_COVERAGE_WINDOW_SECONDS
        for event in events
    )


# --- the pass --------------------------------------------------------------


def reconcile(
    db_path: Path = DB_PATH,
    start: str = "2026-08-01",
    end: str = "2026-09-01",
    apply: bool = False,
    window_seconds: int = DEFAULT_MATCH_WINDOW_SECONDS,
    adopt_official: bool = False,
    import_orphans: bool = False,
) -> Report:
    """Re-price and settle every row in [start, end).

    `adopt_official` additionally stamps the provider's exact per-event figure onto
    rows that matched one. Off by default: the point of the exercise is to find out
    whether the *rules* are right, and a run priced from the invoice cannot tell us
    that. Turn it on for a month-end close, where the exact number matters more
    than the diagnostic.

    `import_orphans` records billing events that matched no run at all as rows of
    their own. This is not a pricing question: the money was spent and the provider
    has the receipt, we simply never saw the execution. Such rows are filed under
    project "Unattributed" and source "official_usage_import" so they count towards
    the monthly total without pretending to know whose work they were -- which is
    the honest shape of the answer, since attribution is exactly what is missing.
    """
    started = parse_timestamp(start) or datetime(2026, 8, 1, tzinfo=timezone.utc)
    finished = parse_timestamp(end) or datetime(2026, 9, 1, tzinfo=timezone.utc)
    report = Report()

    try:
        from auto_tracker import _estimate_price_badge_credits as estimator
    except Exception:  # pragma: no cover - only when ComfyUI internals are absent
        estimator = None

    pricing_table = load_pricing_table()

    # Add the status columns if this database has not seen them yet. The tracker
    # migrates on import, but it only re-imports when ComfyUI restarts, and a
    # month-end recalculation should not have to wait for that.
    initialize_database(Path(db_path))

    connection = sqlite3.connect(db_path, timeout=60)
    connection.row_factory = sqlite3.Row
    try:
        events = _load_events(connection, started, finished)

        rows = [
            row
            for row in connection.execute("SELECT * FROM credit_usage").fetchall()
            if (parsed := parse_timestamp(row["timestamp"])) is not None and started <= parsed < finished
        ]

        by_provider: dict[str, list[sqlite3.Row]] = defaultdict(list)
        for row in rows:
            by_provider[provider_for_class(row["node_class_type"] or "")].append(row)

        for provider, provider_rows in by_provider.items():
            result = report.provider(provider)
            bucket = events.get(provider, [])
            result.rows = len(provider_rows)
            result.official_usd = sum(event["usd"] for event in bucket if started <= event["when"] < finished)

            provider_rows.sort(key=lambda row: parse_timestamp(row["timestamp"]) or started)

            upstream = {row["id"]: _upstream_source(row) for row in provider_rows}
            authoritative = [r for r in provider_rows if upstream[r["id"]] in AUTHORITATIVE_SOURCES]
            failed = [r for r in provider_rows if r["pricing_mode"] == "execution_error_unconfirmed"]
            estimated = [
                r
                for r in provider_rows
                if r not in authoritative and r["pricing_mode"] != "execution_error_unconfirmed"
            ]

            # Rows the provider priced are certainly real spend; let them claim
            # their billing events before anything speculative competes.
            for row in authoritative:
                when = parse_timestamp(row["timestamp"])
                if when is not None:
                    _claim_nearest(bucket, when, window_seconds)
                result.old_usd += float(row["estimated_usd"] or 0.0)
                result.new_usd += float(row["estimated_usd"] or 0.0)
                _stamp_status(report, row, provider, "priced by the provider at run time")

            for row in estimated:
                old_credits = float(row["estimated_credits"] or 0.0)
                old_usd = float(row["estimated_usd"] or 0.0)
                result.old_usd += old_usd
                when = parse_timestamp(row["timestamp"])

                if not is_repriceable(row, upstream[row["id"]]):
                    # Priced by an estimator that saw more than we can reconstruct.
                    # Let it claim its billing event so failures cannot steal it,
                    # and carry its figure through untouched.
                    if when is not None:
                        _claim_nearest(bucket, when, window_seconds)
                    result.new_usd += old_usd
                    _stamp_status(report, row, provider, "priced by its estimator at run time")
                    continue

                credits, status, rule = reprice_row(row, estimator, pricing_table)
                matched = _claim_nearest(bucket, when, window_seconds) if when else None
                if adopt_official and matched is not None and matched["usd"] > 0:
                    credits = round(matched["usd"] * CREDITS_PER_USD, 4)
                    status = pricing_rules.PRICING_PRICED
                    rule = f"official:{matched['event_id']}"

                result.new_usd += credits / CREDITS_PER_USD
                if status == pricing_rules.PRICING_UNKNOWN:
                    result.unknown_rows += 1
                    report.unpriced_classes[row["node_class_type"] or "(none)"] = (
                        report.unpriced_classes.get(row["node_class_type"] or "(none)", 0) + 1
                    )
                if abs(credits - old_credits) > 0.005 or status != (row["pricing_status"] or ""):
                    result.repriced += 1
                    report.changes.append(
                        RowChange(
                            row_id=row["id"],
                            class_type=row["node_class_type"] or "",
                            provider=provider,
                            old_credits=old_credits,
                            new_credits=credits,
                            old_status=row["pricing_status"] or "",
                            new_status=status,
                            new_billing_state=pricing_rules.BILLING_CONFIRMED,
                            rule=rule,
                            official_event_id=(matched or {}).get("event_id", "") if matched else "",
                            reason="repriced",
                        )
                    )

            # Failures last: only billing events nothing else claimed can belong to
            # a run that did not finish.
            for row in failed:
                old_usd = float(row["estimated_usd"] or 0.0)
                result.old_usd += old_usd
                when = parse_timestamp(row["timestamp"])
                provisional, status, rule = reprice_row(row, estimator, pricing_table)
                matched = _claim_nearest(bucket, when, window_seconds) if when else None

                if matched is not None:
                    credits = round(matched["usd"] * CREDITS_PER_USD, 4)
                    billing_state = pricing_rules.BILLING_CONFIRMED
                    reason = "failed run confirmed billed by provider event"
                    result.settled_billed += 1
                    result.new_usd += matched["usd"]
                    status = pricing_rules.PRICING_PRICED if credits > 0 else pricing_rules.PRICING_KNOWN_ZERO
                    rule = f"official:{matched['event_id']}"
                elif when is not None and _feed_covers(bucket, when):
                    credits = 0.0
                    billing_state = pricing_rules.BILLING_NOT_BILLED
                    reason = "failed before the paid call; provider feed shows no charge"
                    result.settled_unbilled += 1
                    status = pricing_rules.PRICING_KNOWN_ZERO
                else:
                    credits = 0.0
                    billing_state = pricing_rules.BILLING_UNCONFIRMED
                    reason = "provider feed does not cover this window; cannot say either way"
                    result.still_unconfirmed += 1

                report.changes.append(
                    RowChange(
                        row_id=row["id"],
                        class_type=row["node_class_type"] or "",
                        provider=provider,
                        old_credits=float(row["estimated_credits"] or 0.0),
                        new_credits=credits,
                        old_status=row["pricing_status"] or "",
                        new_status=status,
                        new_billing_state=billing_state,
                        rule=rule,
                        official_event_id=(matched or {}).get("event_id", "") if matched else "",
                        reason=reason,
                    )
                )
                # Provisional cost stays on the row even once settled, so a later
                # audit can see what was at stake.
                report.changes[-1].__dict__["provisional_credits"] = provisional

            orphans = [e for e in bucket if not e["claimed"] and started <= e["when"] < finished]
            result.orphan_events = len(orphans)
            result.orphan_usd = sum(event["usd"] for event in orphans)
            if import_orphans:
                report.orphans.extend((provider, event) for event in orphans)
                result.new_usd += result.orphan_usd

        if apply:
            _apply(connection, report)
            if import_orphans:
                _insert_orphans(connection, report)
            connection.commit()
    finally:
        connection.close()

    return report


def _upstream_source(row: sqlite3.Row) -> str:
    """The source that actually produced the figure on this row.

    A serverless row is a courier: `source` says runpod_serverless, but the price
    inside it was worked out by a credit tracker on the worker and its real
    provenance is recorded in input_summary. 730 of August's 1679 serverless rows
    carry a provider-quoted runtime price and must not be re-estimated; the other
    949 are estimates like any other.
    """
    source = (row["source"] or "").strip()
    if source != "runpod_serverless":
        return source
    summary = row["input_summary"] or ""
    if summary.startswith("{"):
        try:
            parsed = json.loads(summary)
        except (ValueError, TypeError):
            return source
        if isinstance(parsed, dict):
            upstream = str(parsed.get("credit_usage_source") or "")
            if upstream.startswith("credit_tracker:"):
                return upstream.split(":", 1)[1]
    return source


def _apply(connection: sqlite3.Connection, report: Report) -> None:
    stamp = datetime.now(timezone.utc).isoformat(timespec="seconds")
    for change in report.changes:
        provisional = change.__dict__.get("provisional_credits", 0.0)
        connection.execute(
            """
            UPDATE credit_usage
               SET estimated_credits = ?,
                   estimated_usd = ?,
                   pricing_status = ?,
                   billing_state = ?,
                   pricing_rule = ?,
                   official_event_id = ?,
                   unconfirmed_credits = ?,
                   original_credits = COALESCE(original_credits, estimated_credits),
                   repriced_at = ?
             WHERE id = ?
            """,
            (
                round(change.new_credits, 4),
                round(change.new_credits / CREDITS_PER_USD, 4),
                change.new_status,
                change.new_billing_state,
                change.rule,
                change.official_event_id,
                round(float(provisional or 0.0), 4),
                stamp,
                change.row_id,
            ),
        )


def _insert_orphans(connection: sqlite3.Connection, report: Report) -> None:
    """Record provider-billed calls the tracker never saw as Unattributed rows."""
    for provider, event in report.orphans:
        dedupe = f"official_import|{event['event_id']}"
        already = connection.execute(
            "SELECT 1 FROM credit_usage WHERE dedupe_key = ?", (dedupe,)
        ).fetchone()
        if already:
            continue
        credits = round(float(event["usd"]) * CREDITS_PER_USD, 4)
        connection.execute(
            """
            INSERT INTO credit_usage (
                timestamp, project_name, user_name, workflow_name, partner_node_name,
                pricing_mode, quantity, duration_seconds, resolution,
                estimated_credits, estimated_usd, notes, source, dedupe_key,
                pricing_status, billing_state, pricing_rule, official_event_id
            ) VALUES (?, ?, ?, ?, ?, ?, 1, 0, '', ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                event["when"].isoformat(timespec="seconds"),
                "Unattributed",
                "Unknown",
                f"{provider} (billed, execution not recorded)",
                provider,
                "official_usage",
                credits,
                round(float(event["usd"]), 4),
                "Imported from the provider billing feed: this call was charged but no "
                "workflow execution was recorded for it, so the cost is real and the "
                "attribution is not. See reconcile_official.py --import-orphans.",
                "official_usage_import",
                dedupe,
                pricing_rules.PRICING_PRICED,
                pricing_rules.BILLING_CONFIRMED,
                f"official:{event['event_id']}",
                str(event["event_id"]),
            ),
        )


def format_report(report: Report, title: str = "August reconciliation") -> str:
    lines = [title, "=" * len(title), ""]
    header = (
        f"{'provider':11s} {'rows':>5s} {'old $':>9s} {'new $':>9s} {'invoice $':>10s} "
        f"{'delta $':>9s} {'acc%':>6s} {'repr':>5s} {'bill':>4s} {'unbil':>5s} {'unconf':>6s} "
        f"{'unkn':>4s} {'untracked $':>11s}"
    )
    lines += [header, "-" * len(header)]
    old_total = new_total = official_total = 0.0
    for name in sorted(report.providers, key=lambda n: -report.providers[n].official_usd):
        r = report.providers[name]
        if not (r.rows or r.official_usd):
            continue
        old_total += r.old_usd
        new_total += r.new_usd
        official_total += r.official_usd
        delta = r.official_usd - r.new_usd
        acc = (100.0 * (1 - abs(delta) / r.official_usd)) if r.official_usd else 100.0
        lines.append(
            f"{name[:11]:11s} {r.rows:5d} {r.old_usd:9.2f} {r.new_usd:9.2f} {r.official_usd:10.2f} "
            f"{delta:+9.2f} {acc:6.1f} {r.repriced:5d} {r.settled_billed:4d} {r.settled_unbilled:5d} "
            f"{r.still_unconfirmed:6d} {r.unknown_rows:4d} {r.orphan_usd:11.2f}"
        )
    lines.append("-" * len(header))
    delta = official_total - new_total
    acc = (100.0 * (1 - abs(delta) / official_total)) if official_total else 100.0
    lines.append(
        f"{'TOTAL':11s} {'':5s} {old_total:9.2f} {new_total:9.2f} {official_total:10.2f} {delta:+9.2f} {acc:6.1f}"
    )
    lines.append("")
    lines.append(f"old gap ${official_total - old_total:+.2f}  ->  new gap ${delta:+.2f}")

    orphan_usd = sum(r.orphan_usd for r in report.providers.values())
    orphan_n = sum(r.orphan_events for r in report.providers.values())
    if orphan_n:
        lines.append(
            f"billing events with no tracker row at all: {orphan_n} worth ${orphan_usd:.2f} "
            "(executions the tracker never saw -- a detection gap, not a pricing one)"
        )
    if report.unpriced_classes:
        lines.append("")
        lines.append("still unpriced (pricing_status=unknown), by node class:")
        for class_type, count in sorted(report.unpriced_classes.items(), key=lambda kv: -kv[1]):
            lines.append(f"   {class_type:38s} {count}")
    return "\n".join(lines)


def main(argv: Iterable[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--db", default=str(DB_PATH))
    parser.add_argument("--start", default="2026-08-01")
    parser.add_argument("--end", default="2026-09-01")
    parser.add_argument("--apply", action="store_true", help="write the changes (default is a dry run)")
    parser.add_argument("--adopt-official", action="store_true", help="stamp exact provider figures on matched rows")
    parser.add_argument(
        "--import-orphans",
        action="store_true",
        help="record billed calls that matched no run as Unattributed rows",
    )
    parser.add_argument("--window", type=int, default=DEFAULT_MATCH_WINDOW_SECONDS)
    args = parser.parse_args(list(argv) if argv is not None else None)

    report = reconcile(
        db_path=Path(args.db),
        start=args.start,
        end=args.end,
        apply=args.apply,
        window_seconds=args.window,
        adopt_official=args.adopt_official,
        import_orphans=args.import_orphans,
    )
    title = f"Reconciliation {args.start} .. {args.end}" + ("" if args.apply else "  (DRY RUN)")
    print(format_report(report, title))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

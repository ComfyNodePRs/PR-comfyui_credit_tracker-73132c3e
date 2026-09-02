"""Effective-dated pricing rules, and an honest vocabulary for what we know.

Two problems this module exists to fix, both found while reconciling 2026-08
against the provider invoices.

**Prices move, rows do not.** The pricing table used to hold exactly one rate per
partner node, so the rate that applied was whatever happened to be in the file at
the moment the row was written -- and re-pricing an old row applied today's rate to
a run billed months ago. The August Gemini gap is the worked example: a single
"Nano Banana" entry at 14.7 credits covered GeminiImageNode, GeminiImage2Node and
GeminiNanoBanana2 alike, so 3 Pro (truly ~35 credits) was booked at the Flash rate
for 1159 runs. Correcting the file on 2026-08-26 fixed new rows and left the old
ones wrong, because nothing recorded *when* 14.7 stopped being true. An entry may
now carry a list of `prices`, each with an `effective_from` (and optional
`effective_to`), and a price is resolved against the execution's own timestamp.

**Zero is three different answers.** `estimated_credits = 0` used to mean "free",
"no rule matched", and "it failed so we booked nothing" indistinguishably, which is
how ~66 gpt-image runs disappeared from the August totals without anyone noticing.
Cost and confidence are separated here into two axes: PRICING_* says whether we
know the price, BILLING_* says whether the provider actually charged. A report can
then say "known zero" and "cost unknown" as the different things they are.

Pure stdlib and side-effect free, so it can be unit tested without a database or a
running ComfyUI.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime, timezone
from typing import Any, Iterable

# --- pricing status: do we know what this cost? -----------------------------

#: A rule (or a runtime price from the provider) produced a figure.
PRICING_PRICED = "priced"
#: Deliberately zero. The node is free, or bills nothing on its own.
PRICING_KNOWN_ZERO = "known_zero"
#: No rule matched, or the matched rule carries no rate. The run still cost
#: money; we simply cannot say how much. Never to be reported as zero.
PRICING_UNKNOWN = "unknown"

# --- billing status: did the provider actually charge us? -------------------

#: The execution completed, or an official billing event confirms the charge.
BILLING_CONFIRMED = "confirmed_billed"
#: Confirmed *not* charged -- the workflow failed before the paid call went out.
BILLING_NOT_BILLED = "confirmed_unbilled"
#: The workflow failed after a paid call may already have been submitted. The
#: provisional cost is held on the row but kept out of confirmed totals.
BILLING_UNCONFIRMED = "unconfirmed"

_ALL_PRICING = {PRICING_PRICED, PRICING_KNOWN_ZERO, PRICING_UNKNOWN}
_ALL_BILLING = {BILLING_CONFIRMED, BILLING_NOT_BILLED, BILLING_UNCONFIRMED}


@dataclass(frozen=True)
class ResolvedPrice:
    """What a rule says a run cost, and how much of that we actually know."""

    credits: float
    pricing_mode: str
    pricing_status: str
    #: Which rule and which effective-dated slice produced this, for auditing.
    #: e.g. "Nano Banana Pro@2026-08-26" -- shown in reports and stored on the row.
    rule: str = ""

    @property
    def is_priced(self) -> bool:
        return self.pricing_status == PRICING_PRICED


def _safe_float(value: Any, default: float = 0.0) -> float:
    try:
        result = float(value)
    except (TypeError, ValueError):
        return default
    return result if result == result and result not in (float("inf"), float("-inf")) else default


def as_of_date(value: Any) -> date:
    """Coerce a timestamp of any shape we store into a date for rule selection.

    Rows carry local ISO strings with an offset ("2026-08-14T09:12:03+02:00"),
    official events carry UTC with a Z, and callers sometimes pass a datetime or a
    date already. Anything unreadable falls back to today, which is the same
    behaviour as the single-rate table had.
    """
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    text = str(value or "").strip()
    if not text:
        return datetime.now(timezone.utc).date()
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    try:
        return datetime.fromisoformat(text).date()
    except ValueError:
        pass
    # Last resort: a leading YYYY-MM-DD is enough to pick a price slice.
    try:
        return date.fromisoformat(text[:10])
    except ValueError:
        return datetime.now(timezone.utc).date()


def _in_window(price: dict[str, Any], when: date) -> bool:
    start = str(price.get("effective_from") or "").strip()
    end = str(price.get("effective_to") or "").strip()
    if start:
        try:
            if when < date.fromisoformat(start):
                return False
        except ValueError:
            return False
    if end:
        try:
            # `effective_to` is inclusive: the last day the price was charged.
            if when > date.fromisoformat(end):
                return False
        except ValueError:
            return False
    return True


def select_price(entry: dict[str, Any], when: Any) -> tuple[dict[str, Any], str]:
    """Pick the price slice in force on `when`, plus a label naming it.

    Overlapping windows are resolved by taking the latest `effective_from` that
    still contains the date, so a correction can be layered over a broad default
    without editing the original row. An entry with no `prices` list is returned
    as-is, which is what keeps every pre-existing flat entry working untouched.
    """
    prices = entry.get("prices")
    if not isinstance(prices, list) or not prices:
        return entry, ""

    when_date = as_of_date(when)
    candidates = [p for p in prices if isinstance(p, dict) and _in_window(p, when_date)]
    if not candidates:
        # Priced runs predating the earliest slice: use the oldest known rate
        # rather than nothing, and say so in the label.
        oldest = min(
            (p for p in prices if isinstance(p, dict)),
            key=lambda p: str(p.get("effective_from") or ""),
            default=None,
        )
        if oldest is None:
            return entry, ""
        return oldest, f"<{oldest.get('effective_from', '?')}"

    chosen = max(candidates, key=lambda p: str(p.get("effective_from") or ""))
    return chosen, str(chosen.get("effective_from") or "")


def resolve_entry_price(
    entry: dict[str, Any] | None,
    *,
    name: str = "",
    quantity: int = 1,
    duration_seconds: float = 0.0,
    when: Any = None,
) -> ResolvedPrice:
    """Price one execution from a pricing-table entry, as of its own timestamp.

    Modes, all of which may appear either on the entry or on an effective-dated
    slice (Seedance genuinely changed mode, from per_second to fixed_per_run, so
    the mode has to be datable too):

    ``fixed_per_run``   credits x quantity
    ``per_second``      credits_per_second x duration x quantity
    ``per_output``      credits_per_output x quantity
    ``free``            a real zero -- the node costs nothing
    ``manual``          detection only; the rate lives in an estimator, and if the
                        estimator produced nothing this is UNKNOWN, not zero.

    A missing entry is unknown, never zero.
    """
    if not isinstance(entry, dict):
        return ResolvedPrice(0.0, "unknown", PRICING_UNKNOWN, rule=name or "")

    price, slice_label = select_price(entry, when)
    mode = str(price.get("pricing_mode") or entry.get("pricing_mode") or "unknown").strip()
    rule = f"{name}@{slice_label}" if slice_label else name

    quantity = max(0, int(quantity or 0))
    duration_seconds = max(0.0, _safe_float(duration_seconds, 0.0))

    def _rate(*keys: str) -> float:
        for key in keys:
            if key in price:
                return _safe_float(price.get(key), 0.0)
            if key in entry:
                return _safe_float(entry.get(key), 0.0)
        return 0.0

    if mode == "fixed_per_run":
        credits = _rate("credits") * quantity
    elif mode == "per_second":
        credits = _rate("credits_per_second") * duration_seconds * quantity
    elif mode == "per_output":
        credits = _rate("credits_per_output") * quantity
    elif mode == "free":
        return ResolvedPrice(0.0, "free", PRICING_KNOWN_ZERO, rule=rule)
    elif mode == "manual":
        # Detection-only: the node is known to be paid, so booking zero would be a
        # lie. Callers that have an estimator figure override this; those that do
        # not must surface it as unknown.
        return ResolvedPrice(0.0, "manual", PRICING_UNKNOWN, rule=rule)
    else:
        return ResolvedPrice(0.0, "unknown", PRICING_UNKNOWN, rule=rule)

    credits = round(max(0.0, credits), 4)
    if credits <= 0:
        # A rate of zero under a paid mode means the rule is incomplete.
        return ResolvedPrice(0.0, mode, PRICING_UNKNOWN, rule=rule)
    return ResolvedPrice(credits, mode, PRICING_PRICED, rule=rule)


def resolve_rate(
    table: dict[tuple[Any, ...], Any] | dict[Any, Any],
    key: Any,
    when: Any = None,
    default: float = 0.0,
) -> float:
    """Look a rate up in an estimator table whose values may be effective-dated.

    Lets the in-code rate tables (Gemini per resolution, Seedance per variant, and
    so on) carry history in the same shape as the JSON, without every call site
    learning about dates. A plain number stays a plain number:

        {("flash-3.1", "2k"): 0.1157}                              # flat
        {("flash-3.1", "2k"): [                                    # dated
            {"effective_from": "2026-01-01", "usd": 0.1157},
            {"effective_from": "2026-08-26", "usd": 0.1196},
        ]}
    """
    value = table.get(key)
    if value is None:
        return default
    if isinstance(value, (int, float)):
        return float(value)
    if isinstance(value, list):
        chosen, _ = select_price({"prices": value}, when)
        if isinstance(chosen, dict):
            for field in ("usd", "credits", "rate", "value"):
                if field in chosen:
                    return _safe_float(chosen.get(field), default)
    return default


def validate_pricing_table(table: dict[str, Any]) -> list[str]:
    """Problems worth refusing to deploy over. Empty list means the table is sane.

    Catches the two mistakes that actually happened: a price slice with no
    `effective_from` (so it silently applies to all of history), and two entries
    claiming the same class type (so which rate applies depends on dict order --
    this is how GeminiImage2Node ended up on the Flash rate).
    """
    problems: list[str] = []
    seen_class_types: dict[str, str] = {}

    for name, entry in table.items():
        if not isinstance(entry, dict):
            problems.append(f"{name}: entry is not an object")
            continue

        prices = entry.get("prices")
        if isinstance(prices, list):
            for index, price in enumerate(prices):
                if not isinstance(price, dict):
                    problems.append(f"{name}: prices[{index}] is not an object")
                    continue
                start = str(price.get("effective_from") or "").strip()
                if not start:
                    problems.append(f"{name}: prices[{index}] has no effective_from")
                    continue
                try:
                    date.fromisoformat(start)
                except ValueError:
                    problems.append(f"{name}: prices[{index}] effective_from {start!r} is not a date")
                end = str(price.get("effective_to") or "").strip()
                if end:
                    try:
                        if date.fromisoformat(end) < date.fromisoformat(start):
                            problems.append(f"{name}: prices[{index}] ends before it starts")
                    except ValueError:
                        problems.append(f"{name}: prices[{index}] effective_to {end!r} is not a date")

        for class_type in _entry_class_types(entry):
            normalized = class_type.strip().casefold()
            if not normalized:
                continue
            if normalized in seen_class_types and seen_class_types[normalized] != name:
                problems.append(
                    f"{class_type!r} is claimed by both {seen_class_types[normalized]!r} and {name!r}"
                )
            seen_class_types.setdefault(normalized, name)

    return problems


def _entry_class_types(entry: dict[str, Any]) -> Iterable[str]:
    for key in ("auto_detect_class_types", "class_types", "aliases"):
        value = entry.get(key, [])
        if isinstance(value, str):
            yield value
        elif isinstance(value, list):
            for item in value:
                yield str(item)

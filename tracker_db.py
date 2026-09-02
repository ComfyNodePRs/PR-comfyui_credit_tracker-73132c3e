from __future__ import annotations

import json
import logging
import sqlite3
from dataclasses import dataclass
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

try:  # Loaded as a ComfyUI custom node package.
    from . import pricing_rules
except ImportError:  # Imported directly, e.g. by the tests or a CLI recalculation.
    import pricing_rules  # type: ignore[no-redef]


PACKAGE_DIR = Path(__file__).resolve().parent
DB_PATH = PACKAGE_DIR / "usage_log.db"
PRICING_TABLE_PATH = PACKAGE_DIR / "pricing_table.json"

# ComfyUI credit conversion rate. Update this one value if the official
# conversion rate changes.
CREDITS_PER_USD = 211.0

LOGGER_NAME = "ComfyUI-Credit-Tracker"
LOGGER = logging.getLogger(LOGGER_NAME)
if not LOGGER.handlers:
    handler = logging.StreamHandler()
    handler.setFormatter(logging.Formatter("[%(name)s] %(levelname)s: %(message)s"))
    LOGGER.addHandler(handler)
LOGGER.setLevel(logging.INFO)
LOGGER.propagate = False


# Used only when pricing_table.json cannot be read. It used to carry the very bug
# this file now guards against -- one 14.7 "Nano Banana" entry covering Flash, Pro
# and the legacy 2.5 node alike, and Seedance billed per_second against execution
# wall-clock -- so an unreadable JSON file silently restored both. Keep these in
# step with pricing_table.json, and keep the three Gemini nodes apart.
DEFAULT_PRICING_TABLE: dict[str, dict[str, Any]] = {
    "Nano Banana": {
        "pricing_mode": "fixed_per_run",
        "prices": [
            {"effective_from": "2026-01-01", "effective_to": "2026-08-07", "credits": 19.94},
            {"effective_from": "2026-08-08", "credits": 25.05},
        ],
        "auto_detect_class_types": [
            "GeminiNanoBanana2",
            "GeminiNanoBanana2V2",
        ],
    },
    "Nano Banana Pro": {
        "pricing_mode": "fixed_per_run",
        "prices": [
            {"effective_from": "2026-01-01", "effective_to": "2026-08-07", "credits": 29.43},
            {"effective_from": "2026-08-08", "credits": 35.81},
        ],
        "auto_detect_class_types": ["GeminiImage2Node"],
    },
    "Gemini Image (2.5 Flash)": {
        "pricing_mode": "fixed_per_run",
        "credits": 8.27,
        "auto_detect_class_types": ["GeminiImageNode"],
    },
    "Seedance 2.0": {
        "pricing_mode": "fixed_per_run",
        "credits": 671.73,
        "auto_detect_class_types": [
            "ByteDance2TextToVideoNode",
            "ByteDance2FirstLastFrameNode",
            "ByteDance2ReferenceNode",
            "ByteDance2ReferenceNodeV2",
        ],
    },
    "Image API Example": {
        "pricing_mode": "per_output",
        "credits_per_output": 10,
        "auto_detect_class_types": [
            "ImageAPIExample",
        ],
    },
    "Unknown Node": {
        "pricing_mode": "manual",
        "credits": 0,
    },
    "Kling": {
        "pricing_mode": "manual",
        "credits": 0,
        "auto_detect_class_types": [
            "KlingTextToVideoNode",
            "KlingOmniProTextToVideoNode",
            "OmniProTextToVideoNode",
            "KlingOmniProFirstLastFrameNode",
            "OmniProFirstLastFrameNode",
            "KlingOmniProImageToVideoNode",
            "OmniProImageToVideoNode",
            "KlingOmniProVideoToVideoNode",
            "OmniProVideoToVideoNode",
            "KlingOmniProEditVideoNode",
            "OmniProEditVideoNode",
            "KlingOmniProImageNode",
            "OmniProImageNode",
            "KlingImage2VideoNode",
            "Kling Image(First Frame) to Video",
            "Kling Image First Frame to Video",
            "KlingCameraControlT2VNode",
            "KlingCameraControlI2VNode",
            "KlingStartEndFrameNode",
            "KlingVideoExtendNode",
            "KlingDualCharacterVideoEffectNode",
            "KlingSingleImageVideoEffectNode",
            "KlingLipSyncAudioToVideoNode",
            "KlingLipSyncTextToVideoNode",
            "KlingVirtualTryOnNode",
            "KlingImageGenerationNode",
            "KlingTextToVideoWithAudio",
            "KlingImageToVideoWithAudio",
            "KlingMotionControl",
            "KlingVideoNode",
            "KlingFirstLastFrameNode",
            "Kling 3.0 First-Last-Frame to Video",
            "Kling 2.6 Image(First Frame) to Video with Audio",
            "KlingAvatarNode",
        ],
    },
    "Veo": {
        "pricing_mode": "manual",
        "credits": 0,
        "auto_detect_class_types": [
            "VeoVideoGenerationNode",
            "Veo3VideoGenerationNode",
            "Veo3FirstLastFrameNode",
        ],
    },
    "Runway": {
        "pricing_mode": "manual",
        "credits": 0,
        "auto_detect_class_types": [
            "RunwayImageToVideoNodeGen3a",
            "RunwayImageToVideoNodeGen4",
            "RunwayFirstLastFrameNode",
            "RunwayTextToImageNode",
        ],
    },
}


CREATE_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS credit_usage (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    timestamp TEXT,
    project_name TEXT,
    user_name TEXT,
    workflow_name TEXT,
    partner_node_name TEXT,
    pricing_mode TEXT,
    quantity INTEGER,
    duration_seconds REAL,
    resolution TEXT,
    estimated_credits REAL,
    estimated_usd REAL,
    notes TEXT,
    prompt_id TEXT,
    node_id TEXT,
    node_class_type TEXT,
    node_title TEXT,
    model_name TEXT,
    input_summary TEXT,
    source TEXT,
    dedupe_key TEXT
)
"""

CREATE_BALANCE_SNAPSHOTS_SQL = """
CREATE TABLE IF NOT EXISTS balance_snapshots (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    timestamp TEXT,
    instance_name TEXT,
    credits REAL,
    usd REAL,
    currency TEXT,
    source TEXT,
    notes TEXT
)
"""


@dataclass(frozen=True)
class UsageRecord:
    timestamp: str
    project_name: str
    user_name: str
    workflow_name: str
    partner_node_name: str
    pricing_mode: str
    quantity: int
    duration_seconds: float
    resolution: str
    estimated_credits: float
    estimated_usd: float
    notes: str
    prompt_id: str = ""
    node_id: str = ""
    node_class_type: str = ""
    node_title: str = ""
    model_name: str = ""
    input_summary: str = ""
    source: str = "manual"
    dedupe_key: str = ""
    #: See pricing_rules: priced | known_zero | unknown.
    pricing_status: str = pricing_rules.PRICING_UNKNOWN
    #: See pricing_rules: confirmed_billed | confirmed_unbilled | unconfirmed.
    billing_state: str = pricing_rules.BILLING_CONFIRMED
    pricing_rule: str = ""
    unconfirmed_credits: float = 0.0
    official_event_id: str = ""


def _clean_text(value: Any, default: str = "") -> str:
    text = str(value).strip() if value is not None else ""
    return text or default


def _safe_int(value: Any, default: int = 1) -> int:
    try:
        return int(value)
    except (TypeError, ValueError):
        return default


def _safe_float(value: Any, default: float = 0.0) -> float:
    try:
        return float(value)
    except (TypeError, ValueError):
        return default


def ensure_pricing_table(path: Path = PRICING_TABLE_PATH) -> None:
    """Create a default pricing table if it does not exist."""
    if path.exists():
        return

    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(DEFAULT_PRICING_TABLE, indent=2), encoding="utf-8")
        LOGGER.warning("Created default pricing table at %s", path)
    except Exception as exc:
        LOGGER.warning("Could not create default pricing table at %s: %s", path, exc)


def load_pricing_table(path: Path = PRICING_TABLE_PATH) -> dict[str, dict[str, Any]]:
    """Load pricing data, falling back to defaults if the JSON cannot be read."""
    ensure_pricing_table(path)

    try:
        with path.open("r", encoding="utf-8") as file:
            data = json.load(file)
    except FileNotFoundError:
        LOGGER.warning("Pricing table is missing; using in-memory defaults.")
        return DEFAULT_PRICING_TABLE.copy()
    except json.JSONDecodeError as exc:
        LOGGER.warning("Pricing table JSON is invalid; using in-memory defaults: %s", exc)
        return DEFAULT_PRICING_TABLE.copy()
    except Exception as exc:
        LOGGER.warning("Could not read pricing table; using in-memory defaults: %s", exc)
        return DEFAULT_PRICING_TABLE.copy()

    if not isinstance(data, dict):
        LOGGER.warning("Pricing table root must be a JSON object; using in-memory defaults.")
        return DEFAULT_PRICING_TABLE.copy()

    cleaned: dict[str, dict[str, Any]] = {}
    for name, settings in data.items():
        if isinstance(name, str) and isinstance(settings, dict):
            cleaned[name] = settings
        else:
            LOGGER.warning("Skipping invalid pricing entry: %r", name)

    return cleaned


def initialize_database(db_path: Path = DB_PATH) -> None:
    """Create the SQLite database and usage table if needed."""
    db_path.parent.mkdir(parents=True, exist_ok=True)
    with sqlite3.connect(db_path, timeout=30) as connection:
        connection.execute("PRAGMA busy_timeout = 30000")
        connection.execute(CREATE_TABLE_SQL)
        connection.execute(CREATE_BALANCE_SNAPSHOTS_SQL)
        _migrate_database(connection)
        connection.commit()


def _migrate_database(connection: sqlite3.Connection) -> None:
    """Add columns introduced by newer tracker versions."""
    existing_columns = {
        row[1] for row in connection.execute("PRAGMA table_info(credit_usage)").fetchall()
    }
    migrations = {
        "prompt_id": "ALTER TABLE credit_usage ADD COLUMN prompt_id TEXT",
        "node_id": "ALTER TABLE credit_usage ADD COLUMN node_id TEXT",
        "node_class_type": "ALTER TABLE credit_usage ADD COLUMN node_class_type TEXT",
        "node_title": "ALTER TABLE credit_usage ADD COLUMN node_title TEXT",
        "model_name": "ALTER TABLE credit_usage ADD COLUMN model_name TEXT",
        "input_summary": "ALTER TABLE credit_usage ADD COLUMN input_summary TEXT",
        "source": "ALTER TABLE credit_usage ADD COLUMN source TEXT",
        "dedupe_key": "ALTER TABLE credit_usage ADD COLUMN dedupe_key TEXT",
        # Cost and confidence, kept apart. estimated_credits alone could not tell
        # "free" from "no rule matched" from "it failed so we booked nothing", and
        # all three read as zero in every total.
        "pricing_status": "ALTER TABLE credit_usage ADD COLUMN pricing_status TEXT",
        "billing_state": "ALTER TABLE credit_usage ADD COLUMN billing_state TEXT",
        #: Which rule and effective-dated slice produced the figure, e.g.
        #: "Nano Banana Pro@2026-08-08". Makes a wrong number traceable to the line
        #: that caused it instead of to the whole table.
        "pricing_rule": "ALTER TABLE credit_usage ADD COLUMN pricing_rule TEXT",
        #: What a failed run WOULD have cost. Held off the confirmed total until an
        #: official billing event settles it either way, so a workflow that died
        #: after the provider call is visible rather than silently zero.
        "unconfirmed_credits": "ALTER TABLE credit_usage ADD COLUMN unconfirmed_credits REAL",
        #: Set by reconcile_official when a row is matched to real provider billing.
        "official_event_id": "ALTER TABLE credit_usage ADD COLUMN official_event_id TEXT",
        #: Audit trail for recalculation: what the row said before it was re-priced,
        #: and when. Nothing a recalculation touches is ever unrecoverable.
        "original_credits": "ALTER TABLE credit_usage ADD COLUMN original_credits REAL",
        "repriced_at": "ALTER TABLE credit_usage ADD COLUMN repriced_at TEXT",
    }
    for column, sql in migrations.items():
        if column not in existing_columns:
            connection.execute(sql)

    connection.execute(
        """
        CREATE UNIQUE INDEX IF NOT EXISTS idx_credit_usage_dedupe_key
        ON credit_usage(dedupe_key)
        WHERE dedupe_key IS NOT NULL AND dedupe_key != ''
        """
    )
    connection.execute(
        """
        CREATE INDEX IF NOT EXISTS idx_balance_snapshots_timestamp
        ON balance_snapshots(timestamp)
        """
    )


def make_dedupe_key(*parts: Any) -> str:
    cleaned = [str(part).strip() for part in parts if str(part).strip()]
    return "|".join(cleaned)


def has_dedupe_key(dedupe_key: str, db_path: Path = DB_PATH) -> bool:
    if not dedupe_key:
        return False
    initialize_database(db_path)
    with sqlite3.connect(db_path, timeout=30) as connection:
        row = connection.execute(
            "SELECT 1 FROM credit_usage WHERE dedupe_key = ? LIMIT 1",
            (dedupe_key,),
        ).fetchone()
    return row is not None


def record_balance_snapshot(
    *,
    instance_name: str,
    credits: float,
    usd: float,
    currency: str = "usd",
    source: str = "dashboard",
    notes: str = "",
    db_path: Path = DB_PATH,
    min_interval_seconds: int = 300,
) -> bool:
    """Persist the current Comfy account balance, rate-limited unless it changes."""
    initialize_database(db_path)
    now = datetime.now().astimezone()
    timestamp = now.isoformat(timespec="seconds")
    clean_instance = _clean_text(instance_name, "This ComfyUI")
    clean_currency = _clean_text(currency, "usd")
    clean_source = _clean_text(source, "dashboard")

    with sqlite3.connect(db_path, timeout=30) as connection:
        connection.execute("PRAGMA busy_timeout = 30000")
        latest = connection.execute(
            """
            SELECT timestamp, credits, usd
            FROM balance_snapshots
            WHERE instance_name = ?
            ORDER BY timestamp DESC, id DESC
            LIMIT 1
            """,
            (clean_instance,),
        ).fetchone()

        if latest:
            last_timestamp = str(latest[0] or "")
            try:
                last_dt = datetime.fromisoformat(last_timestamp)
                elapsed = (now - last_dt).total_seconds()
            except ValueError:
                elapsed = min_interval_seconds + 1
            same_balance = round(_safe_float(latest[1]), 4) == round(float(credits), 4)
            same_usd = round(_safe_float(latest[2]), 4) == round(float(usd), 4)
            if same_balance and same_usd and elapsed < min_interval_seconds:
                return False

        connection.execute(
            """
            INSERT INTO balance_snapshots (
                timestamp,
                instance_name,
                credits,
                usd,
                currency,
                source,
                notes
            )
            VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            (
                timestamp,
                clean_instance,
                round(float(credits), 4),
                round(float(usd), 4),
                clean_currency,
                clean_source,
                _clean_text(notes, ""),
            ),
        )
        connection.commit()
    return True


def balance_snapshot_movement_summary(
    rows: list[Any],
    *,
    empty_message: str = "No balance snapshots yet",
) -> dict[str, Any]:
    """Summarize balance snapshots while accounting for top-ups or adjustments."""
    count = len(rows)
    if not rows:
        return {
            "ok": False,
            "snapshot_count": 0,
            "message": empty_message,
        }

    first = rows[0]
    latest = rows[-1]
    added_credits = 0.0
    added_usd = 0.0
    consumed_credits = 0.0
    consumed_usd = 0.0
    previous = None
    for row in rows:
        if previous is not None:
            delta_credits = _safe_float(row["credits"], 0.0) - _safe_float(previous["credits"], 0.0)
            delta_usd = _safe_float(row["usd"], 0.0) - _safe_float(previous["usd"], 0.0)
            if delta_credits > 0:
                added_credits += delta_credits
            elif delta_credits < 0:
                consumed_credits += abs(delta_credits)
            if delta_usd > 0:
                added_usd += delta_usd
            elif delta_usd < 0:
                consumed_usd += abs(delta_usd)
        previous = row

    first_credits = _safe_float(first["credits"], 0.0)
    latest_credits = _safe_float(latest["credits"], 0.0)
    first_usd = _safe_float(first["usd"], 0.0)
    latest_usd = _safe_float(latest["usd"], 0.0)
    delta_credits = round(first_credits - latest_credits, 4)
    delta_usd = round(first_usd - latest_usd, 4)

    return {
        "ok": True,
        "snapshot_count": int(count or 0),
        "first": dict(first),
        "latest": dict(latest),
        "balance_delta_credits": delta_credits,
        "balance_delta_usd": delta_usd,
        "balance_added_credits": round(added_credits, 4),
        "balance_added_usd": round(added_usd, 4),
        "real_consumed_credits": round(consumed_credits, 4),
        "real_consumed_usd": round(consumed_usd, 4),
        "balance_increased": latest_credits > first_credits,
        "has_balance_additions": added_credits > 0 or added_usd > 0,
        "reconciliation_method": "adjacent_snapshot_drops",
    }


def balance_snapshot_summary(db_path: Path = DB_PATH) -> dict[str, Any]:
    initialize_database(db_path)
    with sqlite3.connect(db_path, timeout=30) as connection:
        connection.row_factory = sqlite3.Row
        rows = connection.execute(
            """
            SELECT *
            FROM balance_snapshots
            ORDER BY timestamp ASC, id ASC
            """
        ).fetchall()

    return balance_snapshot_movement_summary(rows)


def _find_pricing_entry(
    partner_node_name: str,
    pricing_table: dict[str, dict[str, Any]],
    class_type: str = "",
) -> tuple[str, dict[str, Any] | None]:
    """Find the entry for a node, by display name or by class type.

    Rows store `partner_node_name` as the catalog *display* name ("Kling Omni Pro
    Edit Video"), while the pricing table keys its aliases on *class* types
    ("KlingOmniProEditVideoNode"). Matching only on the entry name meant a node
    listed right there in `auto_detect_class_types` still resolved to "not found",
    which is how ten August Kling rows reported unknown against an entry that
    covers them.
    """
    # Class type first, deliberately. `partner_node_name` is a label this tracker
    # wrote at the time, from whatever table was then loaded -- so 1120 August
    # GeminiImage2Node rows carry the name "Nano Banana", stamped there by the very
    # entry that mispriced them. Trusting that label on re-pricing hands them back
    # to the Flash rate and reproduces the original bug exactly. The class type is
    # what the graph actually ran and cannot drift.
    candidates = [name for name in (class_type, partner_node_name) if name]

    # Each candidate is tried exhaustively -- exact key, then case-insensitive key,
    # then class-type alias -- before moving to the next. Sweeping all candidates
    # through each strategy in turn would let the partner name's *exact* match beat
    # the class type's *alias* match, which puts GeminiImage2Node back on the "Nano
    # Banana" entry it is stored under and reproduces the bug this ordering exists
    # to prevent.
    for candidate in candidates:
        if candidate in pricing_table:
            return candidate, pricing_table[candidate]

        normalized = candidate.casefold()
        for name, settings in pricing_table.items():
            if name.casefold() == normalized:
                return name, settings

        squashed = normalized.replace(" ", "")
        for name, settings in pricing_table.items():
            if not isinstance(settings, dict):
                continue
            for key in ("auto_detect_class_types", "class_types", "aliases"):
                value = settings.get(key, [])
                aliases = [value] if isinstance(value, str) else value if isinstance(value, list) else []
                for alias in aliases:
                    if str(alias).casefold().replace(" ", "") == squashed:
                        return name, settings

    return partner_node_name, None


def calculate_credits(
    partner_node_name: str,
    quantity: int,
    duration_seconds: float,
    pricing_table: dict[str, dict[str, Any]] | None = None,
    as_of: Any = None,
) -> tuple[str, float]:
    """Price a run, at the rate in force when it ran.

    Kept returning (pricing_mode, credits) so every existing caller is unaffected;
    `calculate_price` beside it returns the same answer plus the pricing status and
    the rule that produced it, which is what new callers should use. `as_of` is the
    execution timestamp -- omitting it prices at today's rate, which is only correct
    for a run happening now.
    """
    resolved = calculate_price(
        partner_node_name,
        quantity,
        duration_seconds,
        pricing_table=pricing_table,
        as_of=as_of,
    )
    return resolved.pricing_mode, resolved.credits


def calculate_price(
    partner_node_name: str,
    quantity: int,
    duration_seconds: float,
    pricing_table: dict[str, dict[str, Any]] | None = None,
    as_of: Any = None,
    class_type: str = "",
) -> pricing_rules.ResolvedPrice:
    """Full pricing answer: what it cost, and how much of that we actually know."""
    pricing_table = pricing_table or load_pricing_table()
    matched_name, entry = _find_pricing_entry(partner_node_name, pricing_table, class_type)

    if entry is None:
        LOGGER.warning("Partner node %r was not found in pricing_table.json.", partner_node_name)
        return pricing_rules.ResolvedPrice(
            0.0, "unknown", pricing_rules.PRICING_UNKNOWN, rule=partner_node_name
        )

    return pricing_rules.resolve_entry_price(
        entry,
        name=matched_name,
        quantity=quantity,
        duration_seconds=duration_seconds,
        when=as_of,
    )


def build_usage_record(
    project_name: str,
    user_name: str,
    workflow_name: str,
    partner_node_name: str,
    quantity: int,
    duration_seconds: float,
    resolution: str,
    notes: str,
    prompt_id: str = "",
    node_id: str = "",
    node_class_type: str = "",
    node_title: str = "",
    model_name: str = "",
    input_summary: str = "",
    source: str = "manual",
    dedupe_key: str = "",
) -> UsageRecord:
    clean_project_name = _clean_text(project_name, "General")
    clean_user_name = _clean_text(user_name, "Unknown")
    clean_workflow_name = _clean_text(workflow_name, "Untitled Workflow")
    clean_partner_node_name = _clean_text(partner_node_name, "Unknown Partner Node")
    clean_resolution = _clean_text(resolution, "")
    clean_notes = _clean_text(notes, "")
    safe_quantity = max(0, _safe_int(quantity, 1))
    safe_duration_seconds = max(0.0, _safe_float(duration_seconds, 0.0))

    timestamp = datetime.now().astimezone().isoformat(timespec="seconds")
    resolved = calculate_price(
        clean_partner_node_name,
        safe_quantity,
        safe_duration_seconds,
        as_of=timestamp,
    )
    pricing_mode = resolved.pricing_mode
    estimated_credits = resolved.credits
    estimated_usd = round(estimated_credits / CREDITS_PER_USD, 4) if CREDITS_PER_USD else 0.0

    return UsageRecord(
        timestamp=timestamp,
        pricing_status=resolved.pricing_status,
        pricing_rule=resolved.rule,
        project_name=clean_project_name,
        user_name=clean_user_name,
        workflow_name=clean_workflow_name,
        partner_node_name=clean_partner_node_name,
        pricing_mode=pricing_mode,
        quantity=safe_quantity,
        duration_seconds=safe_duration_seconds,
        resolution=clean_resolution,
        estimated_credits=estimated_credits,
        estimated_usd=estimated_usd,
        notes=clean_notes,
        prompt_id=_clean_text(prompt_id, ""),
        node_id=_clean_text(node_id, ""),
        node_class_type=_clean_text(node_class_type, ""),
        node_title=_clean_text(node_title, ""),
        model_name=_clean_text(model_name, ""),
        input_summary=_clean_text(input_summary, ""),
        source=_clean_text(source, "manual"),
        dedupe_key=_clean_text(dedupe_key, ""),
    )


def insert_usage_record(record: UsageRecord, db_path: Path = DB_PATH, sync_peers: bool = True) -> bool:
    initialize_database(db_path)
    with sqlite3.connect(db_path, timeout=30) as connection:
        connection.execute("PRAGMA busy_timeout = 30000")
        try:
            connection.execute(
                """
                INSERT INTO credit_usage (
                    timestamp,
                    project_name,
                    user_name,
                    workflow_name,
                    partner_node_name,
                    pricing_mode,
                    quantity,
                    duration_seconds,
                    resolution,
                    estimated_credits,
                    estimated_usd,
                    notes,
                    prompt_id,
                    node_id,
                    node_class_type,
                    node_title,
                    model_name,
                    input_summary,
                    source,
                    dedupe_key,
                    pricing_status,
                    billing_state,
                    pricing_rule,
                    unconfirmed_credits,
                    official_event_id
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    record.timestamp,
                    record.project_name,
                    record.user_name,
                    record.workflow_name,
                    record.partner_node_name,
                    record.pricing_mode,
                    record.quantity,
                    record.duration_seconds,
                    record.resolution,
                    record.estimated_credits,
                    record.estimated_usd,
                    record.notes,
                    record.prompt_id,
                    record.node_id,
                    record.node_class_type,
                    record.node_title,
                    record.model_name,
                    record.input_summary,
                    record.source,
                    record.dedupe_key,
                    record.pricing_status,
                    record.billing_state,
                    record.pricing_rule,
                    record.unconfirmed_credits,
                    record.official_event_id,
                ),
            )
        except sqlite3.IntegrityError as exc:
            if "dedupe_key" in str(exc):
                LOGGER.info("Skipped duplicate credit usage row: %s", record.dedupe_key)
                return False
            raise
        connection.commit()
    if sync_peers and db_path == DB_PATH:
        try:
            from .peer_sync import enqueue_usage_record_sync
        except ImportError:
            try:
                from peer_sync import enqueue_usage_record_sync
            except Exception:
                enqueue_usage_record_sync = None
        except Exception:
            enqueue_usage_record_sync = None

        if enqueue_usage_record_sync is not None:
            try:
                enqueue_usage_record_sync(record)
            except Exception as exc:
                LOGGER.warning("Could not enqueue peer sync: %s", exc)
    return True


def log_credit_usage(
    project_name: str,
    user_name: str,
    workflow_name: str,
    partner_node_name: str,
    quantity: int,
    duration_seconds: float,
    resolution: str,
    notes: str,
    prompt_id: str = "",
    node_id: str = "",
    node_class_type: str = "",
    node_title: str = "",
    model_name: str = "",
    input_summary: str = "",
    source: str = "manual",
    dedupe_key: str = "",
) -> UsageRecord:
    """Build and persist one credit usage record."""
    record = build_usage_record(
        project_name=project_name,
        user_name=user_name,
        workflow_name=workflow_name,
        partner_node_name=partner_node_name,
        quantity=quantity,
        duration_seconds=duration_seconds,
        resolution=resolution,
        notes=notes,
        prompt_id=prompt_id,
        node_id=node_id,
        node_class_type=node_class_type,
        node_title=node_title,
        model_name=model_name,
        input_summary=input_summary,
        source=source,
        dedupe_key=dedupe_key,
    )
    insert_usage_record(record)
    return record


def log_credit_usage_with_estimate(
    project_name: str,
    user_name: str,
    workflow_name: str,
    partner_node_name: str,
    pricing_mode: str,
    quantity: int,
    duration_seconds: float,
    resolution: str,
    estimated_credits: float,
    notes: str,
    prompt_id: str = "",
    node_id: str = "",
    node_class_type: str = "",
    node_title: str = "",
    model_name: str = "",
    input_summary: str = "",
    source: str = "runtime_price",
    dedupe_key: str = "",
    pricing_status: str | None = None,
    billing_state: str = pricing_rules.BILLING_CONFIRMED,
    pricing_rule: str = "",
    unconfirmed_credits: float = 0.0,
) -> UsageRecord:
    """Persist one usage row with a caller-provided credit estimate.

    `pricing_status` defaults to whatever the figure implies -- a positive credit
    amount is priced, a zero is unknown -- so callers that predate the status
    columns keep working and still stop reporting unpriced runs as free. Pass it
    explicitly for the cases the amount cannot express: a genuinely free node
    (known_zero), or a failed run whose provisional cost is parked in
    `unconfirmed_credits` while `estimated_credits` stays out of confirmed totals.
    """
    safe_credits = max(0.0, _safe_float(estimated_credits, 0.0))
    if pricing_status is None:
        pricing_status = (
            pricing_rules.PRICING_PRICED if safe_credits > 0 else pricing_rules.PRICING_UNKNOWN
        )
    record = UsageRecord(
        timestamp=datetime.now().astimezone().isoformat(timespec="seconds"),
        pricing_status=_clean_text(pricing_status, pricing_rules.PRICING_UNKNOWN),
        billing_state=_clean_text(billing_state, pricing_rules.BILLING_CONFIRMED),
        pricing_rule=_clean_text(pricing_rule, ""),
        unconfirmed_credits=round(max(0.0, _safe_float(unconfirmed_credits, 0.0)), 4),
        project_name=_clean_text(project_name, "General"),
        user_name=_clean_text(user_name, "Unknown"),
        workflow_name=_clean_text(workflow_name, "Untitled Workflow"),
        partner_node_name=_clean_text(partner_node_name, "Unknown Partner Node"),
        pricing_mode=_clean_text(pricing_mode, "runtime_price"),
        quantity=max(0, _safe_int(quantity, 1)),
        duration_seconds=max(0.0, _safe_float(duration_seconds, 0.0)),
        resolution=_clean_text(resolution, ""),
        estimated_credits=round(safe_credits, 4),
        estimated_usd=round(safe_credits / CREDITS_PER_USD, 4) if CREDITS_PER_USD else 0.0,
        notes=_clean_text(notes, ""),
        prompt_id=_clean_text(prompt_id, ""),
        node_id=_clean_text(node_id, ""),
        node_class_type=_clean_text(node_class_type, ""),
        node_title=_clean_text(node_title, ""),
        model_name=_clean_text(model_name, ""),
        input_summary=_clean_text(input_summary, ""),
        source=_clean_text(source, "runtime_price"),
        dedupe_key=_clean_text(dedupe_key, ""),
    )
    insert_usage_record(record)
    return record


def format_summary(record: UsageRecord) -> str:
    credits = f"{record.estimated_credits:g}"
    usd = f"{record.estimated_usd:.2f}"
    return (
        f"Logged {record.partner_node_name} for project {record.project_name}: "
        f"{credits} credits estimated, approx ${usd}"
    )


def pricing_coverage(window_hours: int = 24, db_path: Path = DB_PATH) -> dict[str, Any]:
    """
    What share of recent billable rows actually carry a price.

    The tracker's failure mode is silence. When ComfyUI moves the cost somewhere
    the tracker no longer reads, runs keep being logged -- with zero credits, and
    nothing protests. That happened to every OpenAI node on 2026-08-06 and went
    unnoticed for two weeks; the loss was not the unpriced credits so much as the
    fortnight nobody knew.

    One number makes it visible the same day. Rows from runs that did not complete
    are excluded: those legitimately cost nothing, so counting them as unpriced
    would bury the signal in noise.

    Returns coverage None when there is nothing in the window, which is not the
    same as zero coverage and must not be alerted on.
    """
    cutoff = (datetime.now().astimezone() - timedelta(hours=max(1, _safe_int(window_hours, 24)))).isoformat(
        timespec="seconds"
    )
    empty = {"window_hours": window_hours, "rows": 0, "priced": 0, "unpriced": 0, "coverage": None}
    try:
        with sqlite3.connect(db_path, timeout=30) as connection:
            row = connection.execute(
                """
                SELECT COUNT(*), SUM(CASE WHEN COALESCE(NULLIF(pricing_status,''), CASE WHEN estimated_credits > 0 THEN 'priced' ELSE 'unknown' END)
                           IN ('priced','known_zero') THEN 1 ELSE 0 END)
                FROM credit_usage
                WHERE timestamp >= ?
                  AND pricing_mode != 'execution_error_unconfirmed'
                """,
                (cutoff,),
            ).fetchone()
    except Exception as exc:
        LOGGER.debug("Could not read pricing coverage: %s", exc)
        return empty

    total = _safe_int(row[0] if row else 0, 0)
    priced = _safe_int(row[1] if row else 0, 0)
    if total <= 0:
        return empty

    # Per node class, because that is the unit in which this fails. Providers move
    # to a new cost-reporting mechanism one at a time, so a single provider going
    # dark is a small dent in the overall ratio and no dent at all in a busy day:
    # through the whole 2026-08 OpenAI outage the site-wide figure never dropped
    # below 92%, while OpenAI itself was at 18%. Only the per-class view sees it.
    by_class: list[dict[str, Any]] = []
    try:
        with sqlite3.connect(db_path, timeout=30) as connection:
            for class_type, rows_n, priced_n in connection.execute(
                """
                SELECT node_class_type, COUNT(*), SUM(CASE WHEN COALESCE(NULLIF(pricing_status,''), CASE WHEN estimated_credits > 0 THEN 'priced' ELSE 'unknown' END)
                           IN ('priced','known_zero') THEN 1 ELSE 0 END)
                FROM credit_usage
                WHERE timestamp >= ?
                  AND pricing_mode != 'execution_error_unconfirmed'
                GROUP BY node_class_type
                """,
                (cutoff,),
            ):
                rows_n = _safe_int(rows_n, 0)
                priced_n = _safe_int(priced_n, 0)
                if rows_n <= 0:
                    continue
                by_class.append(
                    {
                        "class_type": _clean_text(class_type, "(unknown)"),
                        "rows": rows_n,
                        "priced": priced_n,
                        "unpriced": rows_n - priced_n,
                        "coverage": round(priced_n / rows_n, 4),
                    }
                )
    except Exception as exc:
        LOGGER.debug("Could not read per-class pricing coverage: %s", exc)

    by_class.sort(key=lambda item: (item["coverage"], -item["rows"]))
    return {
        "window_hours": _safe_int(window_hours, 24),
        "rows": total,
        "priced": priced,
        "unpriced": total - priced,
        "coverage": round(priced / total, 4),
        "by_class": by_class,
    }

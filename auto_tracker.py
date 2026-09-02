from __future__ import annotations

import os
import time
import uuid
from collections import defaultdict
from datetime import datetime, timedelta, timezone
import json
import re
import shutil
import subprocess
from pathlib import Path
from typing import Any

try:
    from server import PromptServer
except Exception:
    PromptServer = None

try:
    from .tracker_db import (
        CREDITS_PER_USD,
        LOGGER,
        format_summary,
        has_dedupe_key,
        load_pricing_table,
        log_credit_usage,
        log_credit_usage_with_estimate,
        make_dedupe_key,
        pricing_coverage,
    )
    from .official_usage import remember_auth_from_prompt
    from . import pricing_rules
except ImportError:
    from tracker_db import CREDITS_PER_USD, LOGGER, format_summary, has_dedupe_key, load_pricing_table, log_credit_usage, log_credit_usage_with_estimate, make_dedupe_key, pricing_coverage
    from official_usage import remember_auth_from_prompt
    import pricing_rules  # type: ignore[no-redef]


AUTO_TRACKING_ENABLED = True
TRACK_UNMAPPED_RUNTIME_PRICE_NODES = True
STATUS_PATH = Path(__file__).resolve().parent / "tracker_status.json"
API_NODE_CATALOG_PATH = Path(__file__).resolve().parent / "api_node_catalog.json"
INSTANCE_CONFIG_PATH = Path(__file__).resolve().parent / "instance_config.json"
COMFY_ROOT_DIR = Path(__file__).resolve().parents[2]
COMFY_API_NODES_DIR = COMFY_ROOT_DIR / "comfy_api_nodes"
API_NODE_CATALOG_CACHE: dict[str, dict[str, Any]] | None = None
BRICK_SAVER_CLASS_TYPES = {"SaveArchVizImage", "SaveArchVizSequence", "SaveArchVizVideo"}
BRICK_SAVER_DISPLAY_NAMES = {"Save Brick Image", "Save Brick Sequence", "Save Brick Video"}
BRICK_SAVER_DEFAULT_PROJECT = "0000_base"
VIDEO_EXTENSIONS = {".mp4", ".mov", ".webm", ".mkv", ".avi", ".m4v"}
NODE_RESULT_STATUSES = {"executed", "execution_success"}
RESULT_CONFIRMATION_GRACE_SECONDS = 30

QUANTITY_KEYS = (
    "quantity",
    "num_outputs",
    "number_of_outputs",
    "num_images",
    "number_of_images",
    "batch_size",
    "image_count",
    "count",
)

DURATION_KEYS = (
    "duration_seconds",
    "duration",
    "video_duration",
    "length_seconds",
    "seconds",
)

RESOLUTION_KEYS = (
    "resolution",
    "size",
    "image_size",
    "video_size",
    "output_resolution",
    "width",
    "height",
    "aspect_ratio",
)

MODEL_KEYS = (
    "model",
    "model_name",
    "model_id",
)

SUMMARY_KEYS = (
    "model",
    "model_name",
    "model_id",
    "resolution",
    "quality",
    "model.resolution",
    "model.aspect_ratio",
    "duration",
    "duration_seconds",
    "generate_audio",
    "multi_shot",
    "multi_shot.duration",
    "multi_shot.storyboard_1_duration",
    "multi_shot.storyboard_2_duration",
    "multi_shot.storyboard_3_duration",
    "multi_shot.storyboard_4_duration",
    "multi_shot.storyboard_5_duration",
    "multi_shot.storyboard_6_duration",
    "aspect_ratio",
    "response_modalities",
    "number_of_images",
    "num_images",
    "seed",
)


def _node_schema_id(node_cls: Any) -> str:
    """Return the Comfy API node schema id when available.

    The runtime helper get_node_id() returns the current canvas node id from
    hidden.unique_id, not the stable node class name, so use the schema first.
    """
    try:
        schema = node_cls.define_schema()
        node_id = getattr(schema, "node_id", "")
        if node_id:
            return str(node_id)
    except Exception:
        pass

    return str(getattr(node_cls, "__name__", "") or node_cls)


def is_serverless_worker() -> bool:
    """
    Whether this ComfyUI is a RunPod serverless worker rather than a workstation.

    A worker is a different animal: it lives for one job, its usage_log.db dies
    with the container, it has no dashboard viewer and no provider auth. Features
    written for a long-lived desktop -- the official-usage autosync above all --
    are at best wasted there and at worst a background thread doing network calls
    inside a billing-critical container.
    """
    return bool((os.environ.get("RUNPOD_ENDPOINT_ID") or os.environ.get("RUNPOD_POD_ID") or "").strip())


def _runpod_instance_name() -> str:
    endpoint = (os.environ.get("RUNPOD_ENDPOINT_ID") or "").strip()
    worker = (os.environ.get("RUNPOD_POD_ID") or "").strip()
    parts = [part for part in (endpoint, worker) if part]
    return "runpod:" + ":".join(parts) if parts else ""


def _local_instance_name() -> str:
    # RunPod first, and deliberately ahead of the config file: a worker has no
    # instance_config.json (it is gitignored, so the image never gets one), and
    # every row one produced was stamped the default "This ComfyUI" -- true,
    # useless, and identical across every endpoint. The endpoint and worker ids
    # are the only stable things a container knows about itself, and they are what
    # make spend attributable per endpoint after the fact.
    runpod_name = _runpod_instance_name()
    if runpod_name:
        return runpod_name

    try:
        data = json.loads(INSTANCE_CONFIG_PATH.read_text(encoding="utf-8"))
        if isinstance(data, dict):
            name = str(data.get("name") or "").strip()
            if name:
                return name
    except Exception:
        pass
    return "This ComfyUI"


# Coverage is checked at most this often, and only warns once per interval: the
# check runs after a flush, and a busy box flushes many times a minute.
COVERAGE_CHECK_INTERVAL_SECONDS = int(os.environ.get("COMFY_COVERAGE_CHECK_INTERVAL_SECONDS", "600") or 0)
COVERAGE_WARN_BELOW = float(os.environ.get("COMFY_COVERAGE_WARN_BELOW", "0.8") or 0.8)
# Below this many rows in the window the ratio is noise, not signal.
COVERAGE_MIN_ROWS = 5
_coverage_last_checked = 0.0
_coverage_last: dict[str, Any] = {}


def _check_pricing_coverage(force: bool = False) -> dict[str, Any]:
    """
    Watch how much of the recent work the tracker is actually managing to price.

    This is the alarm the tracker never had. When ComfyUI moved API-node cost
    reporting to a response header on 2026-08-06, pricing for every OpenAI node
    silently fell to zero and stayed there for two weeks, because each individual
    unpriced row looks exactly like a run that happened to be free. In aggregate
    it does not: coverage went from ~100% to 0% overnight.
    """
    global _coverage_last_checked, _coverage_last
    if COVERAGE_CHECK_INTERVAL_SECONDS <= 0:
        return {}

    now = time.monotonic()
    if not force and now - _coverage_last_checked < COVERAGE_CHECK_INTERVAL_SECONDS:
        return _coverage_last
    _coverage_last_checked = now

    try:
        coverage = pricing_coverage()
    except Exception as exc:
        LOGGER.debug("Pricing coverage check failed: %s", exc)
        return _coverage_last

    _coverage_last = coverage

    # Judged per node class, not site-wide. Providers migrate one at a time, so a
    # whole provider can go dark while the overall ratio barely moves -- during the
    # 2026-08 OpenAI outage the site-wide figure stayed above 92% every single day
    # while OpenAI itself ran at 18%. A site-wide threshold would have watched that
    # happen and said nothing.
    starved = [
        entry
        for entry in coverage.get("by_class", [])
        if entry.get("rows", 0) >= COVERAGE_MIN_ROWS and entry.get("coverage", 1.0) < COVERAGE_WARN_BELOW
    ]
    if starved:
        for entry in starved[:5]:
            LOGGER.warning(
                "%s: only %.0f%% of the last %sh of runs got a price (%s of %s). Those runs still cost "
                "money -- nothing is recording it. A sudden drop usually means ComfyUI changed how that "
                "node reports cost.",
                entry["class_type"],
                entry["coverage"] * 100,
                coverage.get("window_hours"),
                entry["priced"],
                entry["rows"],
            )
        _write_status("pricing_coverage_low", {**coverage, "starved": starved[:5]})
    return coverage


def _estimate_kling_video_usd(inputs: dict[str, Any]) -> float:
    model = _scalar_text(_input_value(inputs, ("model_name", "model"), "")).casefold()
    mode = _scalar_text(_input_value(inputs, ("mode",), "")).casefold()
    duration = _scalar_text(_input_value(inputs, ("duration",), "5")).casefold()
    is_10s = "10" in duration

    if "v2-5-turbo" in model:
        return 0.7 if is_10s else 0.35
    if "v2-1-master" in model or "v2-master" in model:
        return 2.8 if is_10s else 1.4
    if "v2-1" in model or "v1-6" in model or "v1-5" in model:
        if "pro" in mode:
            return 0.98 if is_10s else 0.49
        return 0.56 if is_10s else 0.28
    if "v1" in model:
        if "pro" in mode:
            return 0.98 if is_10s else 0.49
        return 0.28 if is_10s else 0.14
    return 0.14


def _estimate_kling_mode_label_usd(inputs: dict[str, Any]) -> float:
    mode_label = _scalar_text(_input_value(inputs, ("mode",), "")).casefold()
    if not mode_label:
        return 0.0
    return _estimate_kling_video_usd(
        {
            "model_name": mode_label,
            "mode": mode_label,
            "duration": "10" if "10" in mode_label else "5",
        }
    )


def _kling_resolution(inputs: dict[str, Any], default: str = "1080p") -> str:
    value = _input_value(inputs, ("resolution",), None)
    if value is None:
        value = _input_nested(inputs, "model.resolution", default)
    return _scalar_text(value).lower() or default


def _kling_duration(inputs: dict[str, Any], default: float = 5.0) -> float:
    value = _input_nested(inputs, "model.duration", None)
    if value is None:
        value = _input_nested(inputs, "multi_shot.duration", None)
    if value is None:
        value = _input_value(inputs, ("duration",), default)
    return max(0.0, _safe_float(value, default))


def _kling_multishot_duration(inputs: dict[str, Any], default: float = 5.0) -> float:
    multi_shot = inputs.get("multi_shot")
    if isinstance(multi_shot, dict):
        label = str(multi_shot.get("multi_shot", "disabled"))
        if label != "disabled":
            total = 0.0
            for index in range(1, 7):
                total += _safe_float(multi_shot.get(f"storyboard_{index}_duration"), 0.0)
            return total or default
        return _safe_float(multi_shot.get("duration"), default)

    label = str(_input_value(inputs, ("multi_shot",), "disabled"))
    if label != "disabled":
        total = 0.0
        for index in range(1, 7):
            total += _safe_float(_input_nested(inputs, f"multi_shot.storyboard_{index}_duration"), 0.0)
        return total or default
    return _kling_duration(inputs, default)


def _estimate_kling_omni_video_usd(inputs: dict[str, Any]) -> float:
    resolution = _kling_resolution(inputs)
    mode = "4k" if resolution == "4k" else ("std" if resolution == "720p" else "pro")
    model_name = _scalar_text(_input_value(inputs, ("model_name",), "")).casefold()
    generate_audio = _truthy(_input_value(inputs, ("generate_audio",), False))
    has_v3_audio = "v3" in model_name and generate_audio
    rates = {"std": 0.112, "pro": 0.14, "4k": 0.42} if has_v3_audio else {"std": 0.084, "pro": 0.112, "4k": 0.42}
    return rates.get(mode, 0.112) * _kling_duration(inputs, 5.0)


def _estimate_kling_v3_video_usd(inputs: dict[str, Any]) -> float:
    resolution = _kling_resolution(inputs)
    generate_audio = _truthy(_input_value(inputs, ("generate_audio",), True))
    audio_key = "on" if generate_audio else "off"
    rates = {
        "4k": {"off": 0.42, "on": 0.42},
        "1080p": {"off": 0.112, "on": 0.168},
        "720p": {"off": 0.084, "on": 0.126},
    }
    return rates.get(resolution, rates["1080p"]).get(audio_key, 0.168) * _kling_multishot_duration(inputs, 5.0)


def _estimate_kling_v3_first_last_usd(inputs: dict[str, Any]) -> float:
    resolution = _kling_resolution(inputs)
    generate_audio = _truthy(_input_value(inputs, ("generate_audio",), True))
    audio_key = "on" if generate_audio else "off"
    rates = {
        "4k": {"off": 0.42, "on": 0.42},
        "1080p": {"off": 0.112, "on": 0.168},
        "720p": {"off": 0.084, "on": 0.126},
    }
    return rates.get(resolution, rates["1080p"]).get(audio_key, 0.168) * _kling_duration(inputs, 5.0)


def _estimate_kling_omni_image_usd(inputs: dict[str, Any]) -> float:
    resolution = _scalar_text(_input_value(inputs, ("resolution",), "1K")).casefold()
    model_name = _scalar_text(_input_value(inputs, ("model_name",), "")).casefold()
    series_amount = _scalar_text(_input_value(inputs, ("series_amount",), "disabled"))
    base = {"1k": 0.028, "2k": 0.028, "4k": 0.056}.get(resolution, 0.028)
    multiplier = 1 if model_name == "kling-image-o1" or series_amount == "disabled" else max(1, _safe_int(series_amount, 1))
    return base * multiplier


def _estimate_kling_image_generation_usd(inputs: dict[str, Any]) -> float:
    model_name = _scalar_text(_input_value(inputs, ("model_name",), "")).casefold()
    image_connected = _is_connected_input(inputs.get("image"))
    if "kling-v1-5" in model_name:
        base = 0.028 if image_connected else 0.014
    elif "kling-v3" in model_name:
        base = 0.028
    else:
        base = 0.014
    return base * max(1, _safe_int(_input_value(inputs, ("n",), 1), 1))


def _estimate_kling_audio_video_usd(inputs: dict[str, Any]) -> float:
    duration = _kling_duration(inputs, 5.0)
    generate_audio = _truthy(_input_value(inputs, ("generate_audio",), True))
    return 0.07 * duration * (2 if generate_audio else 1)


def _estimate_kling_motion_usd(inputs: dict[str, Any]) -> float:
    # This node is billed per second of the reference video. The prompt JSON
    # normally does not include that media duration, so only estimate when a
    # caller has supplied duration metadata.
    duration = _duration_from_inputs(inputs, 0.0)
    if duration <= 0:
        return 0.0
    mode = _scalar_text(_input_value(inputs, ("mode",), "pro")).casefold()
    return (0.07 if mode == "std" else 0.112) * duration


def _estimate_kling_avatar_usd(inputs: dict[str, Any]) -> float:
    duration = _duration_from_inputs(inputs, 0.0)
    if duration <= 0:
        return 0.0
    mode = _scalar_text(_input_value(inputs, ("mode",), "pro")).casefold()
    return (0.056 if mode == "std" else 0.112) * duration


def _estimate_veo_usd(class_type: str, inputs: dict[str, Any]) -> float:
    normalized = _normalize(class_type)
    duration = _duration_from_inputs(inputs, 0.0)
    if duration <= 0:
        return 0.0

    if normalized == "veovideogenerationnode":
        return 0.5 * duration

    model = _scalar_text(_input_value(inputs, ("model", "model_name"), "")).casefold()
    resolution = _scalar_text(_input_value(inputs, ("resolution",), "720p")).casefold()
    default_audio = normalized == "veo3firstlastframenode"
    generate_audio = _truthy(_input_value(inputs, ("generate_audio", "generateAudio"), default_audio))

    if "lite" in model:
        if resolution == "1080p":
            per_second = 0.08 if generate_audio else 0.05
        else:
            per_second = 0.05 if generate_audio else 0.03
    elif "fast" in model:
        if resolution == "4k":
            per_second = 0.30 if generate_audio else 0.25
        elif resolution == "1080p":
            per_second = 0.12 if generate_audio else 0.10
        else:
            per_second = 0.10 if generate_audio else 0.08
    elif "3.0" in model:
        per_second = 0.40 if generate_audio else 0.20
    else:
        if resolution == "4k":
            per_second = 0.60 if generate_audio else 0.40
        else:
            per_second = 0.40 if generate_audio else 0.20

    return per_second * duration


def _dynamic_combo_value(inputs: dict[str, Any], key: str, default: str) -> str:
    value = _input_value(inputs, (key,), None)
    if isinstance(value, dict):
        for nested_key in (key, "value", "option", "selected", "mode"):
            nested_value = value.get(nested_key)
            text = _scalar_text(nested_value).strip()
            if text:
                return text
        return default

    text = _scalar_text(value).strip()
    return text or default


def _dynamic_combo_bool(inputs: dict[str, Any], combo_key: str, bool_key: str, default: bool = False) -> bool:
    value = _input_nested(inputs, f"{combo_key}.{bool_key}", None)
    if value is not None:
        return _truthy(value)

    combo_value = _input_value(inputs, (combo_key,), None)
    if isinstance(combo_value, dict) and bool_key in combo_value:
        return _truthy(combo_value.get(bool_key))

    flat_value = _input_value(inputs, (f"{combo_key}.{bool_key}", bool_key), None)
    if flat_value is not None:
        return _truthy(flat_value)

    return default


def _has_connected_or_supplied_input(inputs: dict[str, Any], key: str) -> bool:
    value = _input_value(inputs, (key,), None)
    if _is_connected_input(value):
        return True
    return bool(_scalar_text(value).strip())


def _estimate_hunyuan_3d_model_usd(inputs: dict[str, Any], *, include_multiview: bool) -> float:
    generate_type = _dynamic_combo_value(inputs, "generate_type", "Normal").casefold()
    if generate_type in {"normal", "sketch"}:
        base = 25.0
    elif generate_type == "lowpoly":
        base = 30.0
    else:
        base = 15.0

    extras = 0.0
    if include_multiview and any(
        _has_connected_or_supplied_input(inputs, key)
        for key in ("image_left", "image_right", "image_back")
    ):
        extras += 10.0
    if _dynamic_combo_bool(inputs, "generate_type", "pbr", False):
        extras += 10.0
    if _safe_int(_input_value(inputs, ("face_count", "faceCount"), 500000), 500000) != 500000:
        extras += 10.0

    return (base + extras) * 0.02


def _estimate_meshy_image_model_usd(inputs: dict[str, Any], *, multi_image: bool) -> float:
    """Meshy image-to-3d, on the v2 API the nodes actually call.

    The rates here were the v1 API's (1.20 single, 0.60 multi) and stayed behind
    when the nodes moved to meshy_v2, which bills 1.716 for both -- so a textured
    multi-image run was booked at about a third of its price. August billed 26 runs
    on meshy_v2 and 13 on the older API, and the two generations are told apart in
    official_usage_events only by api_name, never by anything the node exposes;
    v2 is assumed because that is what current nodes call.

    should_texture still halves the price on both generations (0.858 untextured on
    v2, from the 1.144 outlier and the v1 ratio), and remains the only widget that
    moves this number.
    """
    should_texture = _dynamic_combo_value(inputs, "should_texture", "true").casefold()
    texture_enabled = should_texture not in {"false", "0", "no", "off"}
    # Blended across the two API generations in the proportion August actually used
    # them, because nothing on the node says which one a run will take: image-to-3d
    # billed 1.716 on v2 (16 events) and 1.20 on v1 (7), mean 1.559; multi-image
    # billed 1.716 on v2 (10) and 0.60 on v1 (6), mean 1.298. Pricing everything at
    # the v2 rate overshot the August invoice by $8.82; pricing it at v1, which is
    # what this function used to do, undershot by more.
    if multi_image:
        return 1.298 if texture_enabled else 0.649
    return 1.559 if texture_enabled else 0.780


_SEEDANCE_CLASS_TYPES = {
    "bytedance2texttovideonode",
    "bytedance2firstlastframenode",
    "bytedance2referencenode",
    "bytedance2referencenodev2",
}

# Seedance bills per second of OUTPUT video at a rate set by model variant and
# resolution -- a 12x spread from 480p to 4k, which no single per_second entry in
# pricing_table.json can express. Rates below are USD/second plus a small fixed
# per-request component, fitted against official_usage_events: for one resolution
# consecutive durations differ by exactly the per-second rate, and the fixed part
# is what is left at duration 0. Audio does not change the price (the same credit
# values appear with generate_audio both on and off).
_SEEDANCE_USD: dict[tuple[str, str], tuple[float, float]] = {
    # (family, resolution): (usd_per_second, usd_fixed)
    ("2.0", "480p"): (0.1005371, 0.0042022),
    ("2.0", "720p"): (0.2162085, 0.0090521),
    ("2.0", "1080p"): (0.5351303, 0.0223223),
    ("2.0", "4k"): (1.1120142, 0.0461611),
    ("2.5", "720p"): (0.3339479, 0.0),
    ("2.5", "1080p"): (0.8215972, 0.0),
    # 2.5 480p has never been billed here; extrapolated at the 1.54x that 2.5
    # runs over 2.0 at both resolutions where both are attested.
    ("2.5", "480p"): (0.1548214, 0.0),
}


def _seedance_family(inputs: dict[str, Any]) -> str:
    """Model variant, or "" when it is one we have no billing data for."""
    label = _dynamic_combo_value(inputs, "model", "").casefold()
    if "fast" in label or "mini" in label:
        # Cheaper tiers, never run here, so no rate can be fitted. Returning ""
        # lets the run fall through to the pricing table rather than inventing a
        # number that would read as measured.
        return ""
    if "2.5" in label:
        return "2.5"
    if "2.0" in label:
        return "2.0"
    return ""


def _seedance_resolution(inputs: dict[str, Any]) -> str:
    value = _input_nested(inputs, "model.resolution", None)
    if value is None:
        value = _input_value(inputs, ("resolution",), None)
    return _scalar_text(value).strip().casefold()


def _seedance_duration(inputs: dict[str, Any], default: float = 0.0) -> float:
    value = _input_nested(inputs, "model.duration", None)
    if value is None:
        value = _input_value(inputs, ("duration",), None)
    return max(0.0, _safe_float(value, default))


def _estimate_seedance_usd(inputs: dict[str, Any]) -> float:
    family = _seedance_family(inputs)
    if not family:
        return 0.0
    rate = _SEEDANCE_USD.get((family, _seedance_resolution(inputs)))
    if rate is None:
        return 0.0
    # Widget defaults differ by variant: 2.0 opens at 7s, 2.5 at 5s.
    duration = _seedance_duration(inputs, 5.0 if family == "2.5" else 7.0)
    if duration <= 0:
        return 0.0
    # With video_editing on, the widget is ignored and the output keeps the
    # source clip's length, so this reads the widget and can be wrong there.
    per_second, fixed = rate
    return per_second * duration + fixed


_GEMINI_IMAGE_CLASS_TYPES = {
    "gemininanobanana2",
    "gemininanobanana2v2",
    "geminiimage2node",
    "geminiimagenode",
}

# Gemini image models bill per token, and output_image_tokens dominates: the
# "resolution" widget maps to it almost one-for-one (1K->1120, 2K->1680,
# 4K->2520 for 3.1 Flash, verified on 1096 runs matched to their billing event),
# while extra input images move the total by ~0.14 credits and are not knowable
# at scan time anyway. So the rate below is per run, per resolution -- the mean
# over every official event in that bucket. Residual spread is ~18 percent
# p10-p90, tracking a comfyui-api vs comfyui-frontend pricing tier that the
# scanner cannot see.
# (family, resolution) -> usd_per_run, effective-dated.
#
# Vertex raised Gemini image prices between 2026-08-07 and 2026-08-10 (no traffic
# over the weekend of the 8th-9th, so 08-08 is the boundary used). Every bucket
# moved together, by 15-20%, and the step is unmistakable in the daily means:
# gemini-3-pro-image at 1120 output tokens ran 0.1394 flat for three weeks, then
# 0.1680 flat for three more. Dating these matters for more than tidiness -- a
# recalculation of an early-August run must not price it at the late-August rate,
# which is the mistake the flat table made in the other direction.
#
# Rates are means of official_usage_events grouped by output_image_tokens, which is
# what the resolution widget actually controls (flash 1K/2K/4K = 1120/1680/2520
# tokens; 3 Pro renders 1K and 2K at the same 1120 and so charges the same). Every
# bucket has sd under 0.004, so these are genuine flat rates, not smoothed averages.
_GEMINI_IMAGE_USD: dict[tuple[str, str], Any] = {
    ("flash-3.1", "1k"): [
        {"effective_from": "2026-01-01", "effective_to": "2026-08-07", "usd": 0.069919},
        {"effective_from": "2026-08-08", "usd": 0.083062},
    ],
    ("flash-3.1", "2k"): [
        {"effective_from": "2026-01-01", "effective_to": "2026-08-07", "usd": 0.104062},
        {"effective_from": "2026-08-08", "usd": 0.124611},
    ],
    ("flash-3.1", "4k"): [
        {"effective_from": "2026-01-01", "effective_to": "2026-08-07", "usd": 0.154511},
        {"effective_from": "2026-08-08", "usd": 0.183589},
    ],
    ("pro-3", "1k"): [
        {"effective_from": "2026-01-01", "effective_to": "2026-08-07", "usd": 0.139461},
        {"effective_from": "2026-08-08", "usd": 0.167130},
    ],
    ("pro-3", "2k"): [
        {"effective_from": "2026-01-01", "effective_to": "2026-08-07", "usd": 0.139461},
        {"effective_from": "2026-08-08", "usd": 0.167130},
    ],
    ("pro-3", "4k"): [
        # 4K Pro has no pre-change sample (first billed 2026-08-12), so the earlier
        # rate is the post-change 0.293620 scaled by the 0.8345 that every attested
        # Gemini bucket moved by. Marked here because it is the one inferred figure.
        {"effective_from": "2026-01-01", "effective_to": "2026-08-07", "usd": 0.245010},
        {"effective_from": "2026-08-08", "usd": 0.293620},
    ],
    # The 2.5 Flash node has no resolution widget; output is always 1290 tokens.
    # No traffic since July, so no post-change rate is claimed for it.
    ("flash-2.5", ""): 0.039216,
    # Resolution unreadable, model known. Worth having as its own rate because the
    # widget usually holds an ASPECT RATIO ("auto", "1:1", "21:9") rather than a
    # size -- true of 68% of August's Gemini rows -- and without an entry here those
    # runs fell through to a pricing-table lookup keyed on the node's stored partner
    # name, which for pre-2026-08-26 rows is the stale "Nano Banana" and priced 3
    # Pro at the Flash rate all over again. The model is always recoverable; the
    # resolution often is not, so this is the rate that matters most in practice.
    # Volume-weighted means across resolutions, same samples as the table entries.
    ("flash-3.1", ""): [
        {"effective_from": "2026-01-01", "effective_to": "2026-08-07", "usd": 0.094529},
        {"effective_from": "2026-08-08", "usd": 0.118731},
    ],
    ("pro-3", ""): [
        {"effective_from": "2026-01-01", "effective_to": "2026-08-07", "usd": 0.139461},
        {"effective_from": "2026-08-08", "usd": 0.169739},
    ],
}


def _gemini_family(class_type: str, inputs: dict[str, Any]) -> str:
    """Which Gemini image model will actually run, or "" when we cannot tell.

    Keyed on the model widget rather than the node: GeminiImage2Node runs either
    3 Pro or Nano Banana 2, and they differ by more than 2x.
    """
    label = _dynamic_combo_value(inputs, "model", "").casefold()
    if label:
        if "2.5" in label:
            return "flash-2.5"
        if "3-pro" in label or "3 pro" in label:
            return "pro-3"
        if "nano banana 2" in label or "3.1 flash" in label:
            return "flash-3.1"
        return ""
    # No model recorded: fall back to the node, but only where it is unambiguous.
    normalized = _normalize(class_type)
    if normalized == "geminiimagenode":
        return "flash-2.5"
    if normalized in {"gemininanobanana2", "gemininanobanana2v2"}:
        return "flash-3.1"
    return ""


def _gemini_resolution(inputs: dict[str, Any]) -> str:
    value = _input_value(inputs, ("resolution",), None)
    if value is None:
        value = _input_nested(inputs, "model.resolution", None)
    return _scalar_text(value).strip().casefold()


def _estimate_gemini_image_usd(class_type: str, inputs: dict[str, Any], when: Any = None) -> float:
    family = _gemini_family(class_type, inputs)
    if not family:
        return 0.0
    resolution = "" if family == "flash-2.5" else _gemini_resolution(inputs)
    # Only 1K/2K/4K name an output size. Everything else the widget can hold is an
    # aspect ratio ("auto", "1:1", "21:9") that says nothing about price, and must
    # fall to the model's cross-resolution mean rather than to no rate at all.
    if resolution not in {"1k", "2k", "4k", ""}:
        resolution = ""
    return pricing_rules.resolve_rate(_GEMINI_IMAGE_USD, (family, resolution), when=when, default=0.0)


# OpenAI gpt-image-2, keyed on the size the node was asked for.
#
# Price is really a function of output image tokens, which nobody knows until the
# image comes back; the requested size is the only proxy available at submit time,
# and it is a decent one -- 'auto' averages 0.195 and 3840x2160 averages 0.450, so
# ignoring it would be much worse than the within-bucket spread. Rates are the mean
# of runs the provider priced exactly (the runtime-price header, plus serverless
# rows carrying the same figure), n in the comment beside each.
#
# The spread inside a bucket is real and wide (auto runs 0.09-0.33) because the
# model decides how much detail to emit. These means are unbiased in aggregate,
# which is what reconciliation needs; a single run's figure can still be out by a
# third, and a run that arrives with a runtime price uses that instead.
_GPT_IMAGE_USD: dict[str, float] = {
    "auto": 0.19488,  # n=263
    "3840x2160": 0.44976,  # n=137
    "2160x3840": 0.44976,  # n=1, same pixel count
    "2048x2048": 0.44070,  # n=2
    "custom": 0.29031,  # n=36
    "1080p": 0.17318,  # n=18
    "1024x1536": 0.18870,  # n=1
    "2048x1152": 0.08496,  # n=10
    "1024x1024": 0.05410,  # n=5
}

#: The V2 node bills ~15x lower than OpenAIGPTImage1 for the same model, so it gets
#: its own rate rather than sharing the table above. 0.01751 over 74 exact runs.
_GPT_IMAGE_V2_USD = 0.01751


def _estimate_gpt_image_usd(class_type: str, inputs: dict[str, Any]) -> float:
    """Price an OpenAI GPT Image run from its requested size.

    Exists because this node had no rule of any kind: it was priced solely by the
    runtime-price header ComfyUI attaches, and when that stopped arriving on
    2026-08-06 the runs fell through to 'unknown' and booked zero for a fortnight.
    """
    if _normalize(class_type) == "openaigptimagenodev2":
        return _GPT_IMAGE_V2_USD
    resolution = _extract_resolution(inputs).strip().casefold().replace(" ", "")
    if resolution in _GPT_IMAGE_USD:
        return _GPT_IMAGE_USD[resolution]
    # An unlisted size is still a paid run; the overall mean beats reporting zero.
    return 0.26111 if resolution else 0.0


_GPT_IMAGE_CLASS_TYPES = {
    "openaigptimage1",
    "openaigptimage2",
    "openaigptimagenode",
    "openaigptimagenodev2",
}

_FLUX3_CLASS_TYPES = {
    "flux3imagetovideonode",
    "flux3texttovideonode",
    "flux3videonode",
}


#: BFL Flux 3 video, USD per second of output, by resolution. These two rates
#: reproduce all 16 August official events exactly (5s/7s/10s x 720p/1080p gives
#: 1.2155 / 1.7017 / 2.0735 / 2.9029 / 4.1470), and match the rates the Momi app
#: already uses in creditEstimator.ts.
_FLUX3_VIDEO_USD_PER_SECOND: dict[str, float] = {
    "720p": 0.2431,
    "1080p": 0.4147,
}


def _estimate_flux3_video_usd(inputs: dict[str, Any]) -> float:
    duration = _duration_from_inputs(inputs, 0.0)
    if duration <= 0:
        return 0.0
    resolution = _extract_resolution(inputs).strip().casefold()
    rate = _FLUX3_VIDEO_USD_PER_SECOND.get("720p" if "720" in resolution else "1080p", 0.0)
    return rate * duration


def _estimate_price_badge_credits(
    class_type: str,
    inputs: dict[str, Any],
    prompt: dict[str, Any] | None = None,
    when: Any = None,
) -> float:
    """Credits this node will cost, from its own widgets.

    `when` is the execution time, and only matters for providers whose rate has
    moved (Gemini, 2026-08-08). It defaults to now, which is right for live
    tracking and wrong for re-pricing history -- reconcile_official passes the
    row's own timestamp.
    """
    normalized = _normalize(class_type)
    usd = 0.0
    if normalized in {"klingtexttovideonode", "klingstartendframenode"}:
        usd = _estimate_kling_mode_label_usd(inputs)
    elif normalized == "klingimage2videonode":
        usd = _estimate_kling_video_usd(inputs)
    elif normalized in {
        "klingomniprotexttovideonode",
        "klingomniprofirstlastframenode",
        "klingomniproimagetovideonode",
    }:
        usd = _estimate_kling_omni_video_usd(inputs)
    elif normalized == "klingomniprovideotovideonode":
        resolution = _kling_resolution(inputs)
        usd = (0.084 if resolution == "720p" else 0.112) * _kling_duration(inputs, 3.0)
    elif normalized == "klingomniproeditvideonode":
        duration = _duration_from_inputs(inputs, 0.0)
        if duration <= 0 and prompt is not None:
            duration = _infer_connected_video_duration(prompt, inputs)
        if duration > 0:
            resolution = _kling_resolution(inputs)
            usd = (0.126 if resolution == "720p" else 0.168) * duration
    elif normalized == "klingomniproimagenode":
        usd = _estimate_kling_omni_image_usd(inputs)
    elif normalized == "klingcameracontrolt2vnode":
        usd = 0.14
    elif normalized == "klingcameracontroli2vnode":
        usd = 0.49
    elif normalized == "klingvideoextendnode":
        usd = 0.28
    elif normalized == "klingdualcharactervideoeffectnode":
        usd = _estimate_kling_video_usd(inputs)
    elif normalized == "klingsingleimagevideoeffectnode":
        effect_scene = _scalar_text(_input_value(inputs, ("effect_scene",), "")).casefold()
        usd = 0.49 if ("dizzydizzy" in effect_scene or "bloombloom" in effect_scene) else 0.28
    elif normalized in {"klinglipsyncaudiotovideonode", "klinglipsynctexttovideonode"}:
        usd = 0.1
    elif normalized == "klingvirtualtryonnode":
        usd = 0.7
    elif normalized == "klingimagegenerationnode":
        usd = _estimate_kling_image_generation_usd(inputs)
    elif normalized in {"klingtexttovideowithaudio", "klingimagetovideowithaudio"}:
        usd = _estimate_kling_audio_video_usd(inputs)
    elif normalized == "klingmotioncontrol":
        usd = _estimate_kling_motion_usd(inputs)
    elif normalized == "klingvideonode":
        usd = _estimate_kling_v3_video_usd(inputs)
    elif normalized == "klingfirstlastframenode":
        usd = _estimate_kling_v3_first_last_usd(inputs)
    elif normalized == "klingavatarnode":
        usd = _estimate_kling_avatar_usd(inputs)
    elif normalized in {"veovideogenerationnode", "veo3videogenerationnode", "veo3firstlastframenode"}:
        usd = _estimate_veo_usd(class_type, inputs)
    elif normalized == "tencenttexttomodelnode":
        usd = _estimate_hunyuan_3d_model_usd(inputs, include_multiview=False)
    elif normalized == "tencentimagetomodelnode":
        usd = _estimate_hunyuan_3d_model_usd(inputs, include_multiview=True)
    elif normalized == "tencent3dpartnode":
        # hunyuan/3d-part, flat at 0.60 in the one August event at this endpoint.
        usd = 0.60
    elif normalized == "meshyimagetomodelnode":
        usd = _estimate_meshy_image_model_usd(inputs, multi_image=False)
    elif normalized == "meshymultiimagetomodelnode":
        usd = _estimate_meshy_image_model_usd(inputs, multi_image=True)
    elif normalized == "meshyrigmodelnode":
        usd = 0.286
    elif normalized in {"meshytexturenode", "meshyretexturenode"}:
        usd = 0.572
    elif normalized in _FLUX3_CLASS_TYPES:
        usd = _estimate_flux3_video_usd(inputs)
    elif normalized in _GPT_IMAGE_CLASS_TYPES:
        usd = _estimate_gpt_image_usd(class_type, inputs)
    elif normalized in _SEEDANCE_CLASS_TYPES:
        usd = _estimate_seedance_usd(inputs)
    elif normalized in _GEMINI_IMAGE_CLASS_TYPES:
        usd = _estimate_gemini_image_usd(class_type, inputs, when=when)

    return round(max(0.0, usd) * CREDITS_PER_USD, 4)


def _provider_from_module(module_name: str) -> str:
    key = module_name.removeprefix("nodes_").casefold()
    return {
        "bfl": "BFL",
        "bria": "Bria",
        "bytedance": "ByteDance",
        "elevenlabs": "ElevenLabs",
        "gemini": "Google",
        "grok": "Grok",
        "hitpaw": "HitPaw",
        "hunyuan3d": "Hunyuan 3D",
        "ideogram": "Ideogram",
        "kling": "Kling",
        "ltxv": "LTXV",
        "luma": "Luma",
        "magnific": "Magnific",
        "meshy": "Meshy",
        "minimax": "MiniMax",
        "moonvalley": "Moonvalley",
        "openai": "OpenAI",
        "pixverse": "PixVerse",
        "quiver": "Quiver",
        "recraft": "Recraft",
        "reve": "Reve",
        "rodin": "Rodin",
        "runway": "Runway",
        "sonilo": "Sonilo",
        "sora": "OpenAI",
        "stability": "Stability AI",
        "topaz": "Topaz",
        "tripo": "Tripo",
        "veo2": "Google Veo",
        "vidu": "Vidu",
        "wan": "Wan",
        "wavespeed": "WaveSpeed",
    }.get(key, key.replace("_", " ").title())


def _literal_assignment(block: str, name: str) -> str:
    match = re.search(rf"^\s*{re.escape(name)}\s*=\s*(['\"])(.*?)\1", block, flags=re.MULTILINE)
    return match.group(2) if match else ""


def _schema_literal(block: str, name: str, constants: dict[str, str]) -> str:
    literal = re.search(rf"{re.escape(name)}\s*=\s*(['\"])(.*?)\1", block)
    if literal:
        return literal.group(2)

    class_ref = re.search(rf"{re.escape(name)}\s*=\s*cls\.([A-Z_]+)", block)
    if class_ref:
        return constants.get(class_ref.group(1), "")

    return ""


def _fixed_usd_from_price_badge(block: str) -> tuple[float, str]:
    match = re.search(
        r"expr\s*=\s*(?:[rRuUfFbB]*)?(['\"]{3}|['\"])\s*"
        r"\{\s*['\"]type['\"]\s*:\s*['\"]usd['\"]\s*,\s*['\"]usd['\"]\s*:\s*([0-9.]+)",
        block,
        flags=re.DOTALL,
    )
    if not match:
        return 0.0, ""

    suffix_match = re.search(r"['\"]suffix['\"]\s*:\s*['\"]([^'\"]+)['\"]", block)
    return _safe_float(match.group(2), 0.0), (suffix_match.group(1) if suffix_match else "")


def _class_blocks(text: str) -> list[tuple[str, str]]:
    matches = list(re.finditer(r"^class\s+(\w+)\s*\(", text, flags=re.MULTILINE))
    blocks: list[tuple[str, str]] = []
    for index, match in enumerate(matches):
        end = matches[index + 1].start() if index + 1 < len(matches) else len(text)
        blocks.append((match.group(1), text[match.start():end]))
    return blocks


def _load_api_node_catalog() -> dict[str, dict[str, Any]]:
    global API_NODE_CATALOG_CACHE
    if API_NODE_CATALOG_CACHE is not None:
        return API_NODE_CATALOG_CACHE

    catalog: dict[str, dict[str, Any]] = {}
    if not COMFY_API_NODES_DIR.exists():
        API_NODE_CATALOG_CACHE = catalog
        return catalog

    for path in sorted(COMFY_API_NODES_DIR.glob("nodes_*.py")):
        try:
            text = path.read_text(encoding="utf-8", errors="replace")
        except Exception as exc:
            LOGGER.warning("Could not scan API node file %s: %s", path, exc)
            continue

        provider = _provider_from_module(path.stem)
        for class_name, block in _class_blocks(text):
            if "is_api_node=True" not in block and "price_badge" not in block:
                continue

            constants = {
                "NODE_ID": _literal_assignment(block, "NODE_ID"),
                "DISPLAY_NAME": _literal_assignment(block, "DISPLAY_NAME"),
            }
            node_id = _schema_literal(block, "node_id", constants) or class_name
            display_name = _schema_literal(block, "display_name", constants) or node_id
            fixed_usd, fixed_suffix = _fixed_usd_from_price_badge(block)
            catalog[_normalize(node_id)] = {
                "provider": provider,
                "class_name": class_name,
                "node_id": node_id,
                "display_name": display_name,
                "module": path.name,
                "has_price_badge": "price_badge" in block or "PriceBadge" in block,
                "has_price_extractor": "price_extractor=" in block,
                "fixed_usd": fixed_usd,
                "fixed_suffix": fixed_suffix,
            }
            catalog[_normalize(class_name)] = catalog[_normalize(node_id)]

    try:
        rows = sorted({item["node_id"]: item for item in catalog.values()}.values(), key=lambda row: (row["provider"], row["node_id"]))
        API_NODE_CATALOG_PATH.write_text(json.dumps({"row_count": len(rows), "rows": rows}, indent=2), encoding="utf-8")
    except Exception:
        pass

    API_NODE_CATALOG_CACHE = catalog
    return catalog


def _catalog_entry_for_node(class_type: str, node_title: str = "") -> dict[str, Any] | None:
    catalog = _load_api_node_catalog()
    for value in (class_type, node_title):
        normalized = _normalize(value)
        if normalized in catalog:
            return catalog[normalized]
    return None


def _catalog_fallback_credits(entry: dict[str, Any] | None, inputs: dict[str, Any]) -> float:
    if not entry:
        return 0.0

    usd = _safe_float(entry.get("fixed_usd"), 0.0)
    if usd <= 0:
        return 0.0

    suffix = str(entry.get("fixed_suffix", "")).casefold()
    if "/second" in suffix:
        duration = _duration_from_inputs(inputs, 0.0)
        usd *= duration if duration > 0 else 0.0
    elif "/minute" in suffix:
        duration = _duration_from_inputs(inputs, 0.0)
        usd *= (duration / 60.0) if duration > 0 else 0.0
    elif "/1k chars" in suffix or "/1k characters" in suffix:
        text = " ".join(_scalar_text(value) for value in inputs.values() if not isinstance(value, (list, tuple, dict)))
        usd *= max(1.0, len(text) / 1000.0) if text else 0.0

    return round(max(0.0, usd) * CREDITS_PER_USD, 4)


def _comfyui_version() -> str:
    try:
        import comfyui_version

        return str(getattr(comfyui_version, "__version__", "") or "unknown")
    except Exception:
        return "unknown"


def _patch_target_report() -> dict[str, bool]:
    """Which of the ComfyUI internals this tracker depends on are actually present."""
    targets = {
        "comfy_api_nodes.util.client._display_text": False,
        "comfy_api_nodes.util.client._maybe_remember_credits_used": False,
        "comfy_api_nodes.util.client._get_remembered_credits_used": False,
        "comfy_execution.utils.get_executing_context": False,
    }
    try:
        from comfy_api_nodes.util import client as api_client

        for attr in ("_display_text", "_maybe_remember_credits_used", "_get_remembered_credits_used"):
            targets[f"comfy_api_nodes.util.client.{attr}"] = hasattr(api_client, attr)
    except Exception:
        pass
    try:
        from comfy_execution.utils import get_executing_context  # noqa: F401

        targets["comfy_execution.utils.get_executing_context"] = True
    except Exception:
        pass
    return targets


def _write_status(event: str, details: dict[str, Any] | None = None) -> None:
    try:
        payload = {
            "timestamp": datetime.now().astimezone().isoformat(timespec="seconds"),
            "event": event,
            "details": details or {},
        }
        STATUS_PATH.write_text(json.dumps(payload, indent=2), encoding="utf-8")
    except Exception:
        pass


def _normalize(value: Any) -> str:
    return "".join(ch for ch in str(value).casefold() if ch.isalnum())


def _safe_float(value: Any, default: float = 0.0) -> float:
    if isinstance(value, (list, tuple)):
        return default
    try:
        return float(value)
    except (TypeError, ValueError):
        return default


def _safe_int(value: Any, default: int = 1) -> int:
    if isinstance(value, (list, tuple)):
        return default
    try:
        return int(value)
    except (TypeError, ValueError):
        return default


def _input_value(inputs: dict[str, Any], keys: tuple[str, ...], default: Any = None) -> Any:
    normalized_keys = {_normalize(key) for key in keys}
    for input_name, value in inputs.items():
        if _normalize(input_name) in normalized_keys:
            return value
    return default


def _input_nested(inputs: dict[str, Any], key: str, default: Any = None) -> Any:
    if key in inputs:
        return inputs[key]

    current: Any = inputs
    for part in key.split("."):
        if not isinstance(current, dict) or part not in current:
            return default
        current = current[part]
    return current


def _scalar_text(value: Any) -> str:
    if value is None or isinstance(value, (list, tuple, dict)):
        return ""
    return str(value)


def _truthy(value: Any) -> bool:
    if isinstance(value, bool):
        return value
    if isinstance(value, (int, float)):
        return value != 0
    return str(value).casefold().strip() in {"true", "1", "yes", "on"}


def _duration_from_inputs(inputs: dict[str, Any], default: float = 0.0) -> float:
    value = _input_value(inputs, DURATION_KEYS, default)
    if isinstance(value, str):
        match = next((token for token in value.replace("/", " ").split() if token.rstrip("s").isdigit()), "")
        if match:
            value = match.rstrip("s")
    return max(0.0, _safe_float(value, default))


def _media_duration_from_path(value: Any) -> float:
    text = _scalar_text(value).strip()
    if not text:
        return 0.0

    candidates: list[Path] = []
    raw_path = Path(text)
    if raw_path.suffix.casefold() not in VIDEO_EXTENSIONS:
        return 0.0

    if raw_path.is_absolute():
        candidates.append(raw_path)
    else:
        candidates.extend(
            [
                COMFY_ROOT_DIR / "input" / raw_path,
                COMFY_ROOT_DIR / "output" / raw_path,
                COMFY_ROOT_DIR / "temp" / raw_path,
            ]
        )

    ffprobe = shutil.which("ffprobe")
    if not ffprobe:
        return 0.0

    for candidate in candidates:
        try:
            resolved = candidate.resolve()
        except Exception:
            resolved = candidate
        if not resolved.exists():
            continue
        try:
            result = subprocess.run(
                [
                    ffprobe,
                    "-v",
                    "error",
                    "-show_entries",
                    "format=duration",
                    "-of",
                    "default=noprint_wrappers=1:nokey=1",
                    str(resolved),
                ],
                capture_output=True,
                text=True,
                timeout=5,
                check=False,
            )
        except Exception:
            continue
        duration = _safe_float((result.stdout or "").strip(), 0.0)
        if duration > 0:
            return duration
    return 0.0


def _duration_from_media_inputs(inputs: dict[str, Any]) -> float:
    for key in ("video", "reference_video", "filename", "file", "path", "video_path", "upload"):
        duration = _media_duration_from_path(_input_value(inputs, (key,), ""))
        if duration > 0:
            return duration
    return 0.0


def _node_duration_from_prompt(
    prompt: dict[str, Any],
    node_id: str,
    seen: set[str] | None = None,
) -> float:
    seen = seen or set()
    if node_id in seen:
        return 0.0
    seen.add(node_id)

    node_data = prompt.get(str(node_id))
    if not isinstance(node_data, dict):
        return 0.0
    inputs = node_data.get("inputs", {})
    if not isinstance(inputs, dict):
        inputs = {}

    explicit = _duration_from_inputs(inputs, 0.0)
    if explicit > 0:
        return explicit

    class_type = str(node_data.get("class_type", ""))
    normalized = _normalize(class_type)
    if normalized == "klingvideonode":
        duration = _kling_multishot_duration(inputs, 0.0)
        if duration > 0:
            return duration
    if normalized in {
        "klingfirstlastframenode",
        "klingomniprotexttovideonode",
        "klingomniprofirstlastframenode",
        "klingomniproimagetovideonode",
        "klingomniprovideotovideonode",
    }:
        duration = _kling_duration(inputs, 0.0)
        if duration > 0:
            return duration

    media_duration = _duration_from_media_inputs(inputs)
    if media_duration > 0:
        return media_duration

    for value in inputs.values():
        if _is_connected_input(value):
            duration = _node_duration_from_prompt(prompt, str(value[0]), seen)
            if duration > 0:
                return duration
    return 0.0


def _infer_connected_video_duration(prompt: dict[str, Any], inputs: dict[str, Any]) -> float:
    for key in ("video", "reference_video"):
        value = _input_value(inputs, (key,), None)
        if _is_connected_input(value):
            duration = _node_duration_from_prompt(prompt, str(value[0]), set())
            if duration > 0:
                return duration

    return _duration_from_media_inputs(inputs)


def _is_connected_input(value: Any) -> bool:
    return isinstance(value, (list, tuple)) and len(value) >= 2


def _extract_model_name(inputs: dict[str, Any]) -> str:
    direct = _scalar_text(_input_value(inputs, MODEL_KEYS, ""))
    if direct:
        return direct
    for key in ("model.model_name", "model.model", "model.model_id"):
        nested = _scalar_text(_input_nested(inputs, key, ""))
        if nested:
            return nested
    return ""


def _extract_input_summary(inputs: dict[str, Any]) -> str:
    summary: dict[str, Any] = {}
    normalized_keys = {_normalize(key) for key in SUMMARY_KEYS}
    for key, value in inputs.items():
        if _normalize(key) not in normalized_keys:
            continue
        if isinstance(value, (list, tuple, dict)):
            continue
        summary[key] = value
    for key in SUMMARY_KEYS:
        if key in summary or "." not in key:
            continue
        value = _input_nested(inputs, key, None)
        if value is None or isinstance(value, (list, tuple, dict)):
            continue
        summary[key] = value
    try:
        return json.dumps(summary, ensure_ascii=True, sort_keys=True)
    except Exception:
        return ""


def _workflow_title_map(json_data: dict[str, Any]) -> dict[str, str]:
    extra_data = json_data.get("extra_data", {})
    if not isinstance(extra_data, dict):
        return {}
    extra_pnginfo = extra_data.get("extra_pnginfo", {})
    if not isinstance(extra_pnginfo, dict):
        return {}
    workflow = extra_pnginfo.get("workflow", {})
    if not isinstance(workflow, dict):
        return {}
    nodes = workflow.get("nodes", [])
    if not isinstance(nodes, list):
        return {}

    title_map: dict[str, str] = {}
    for node in nodes:
        if not isinstance(node, dict):
            continue
        node_id = node.get("id")
        title = node.get("title") or node.get("type")
        if node_id is not None and isinstance(title, str) and title.strip():
            title_map[str(node_id)] = title.strip()
    return title_map


def _extract_quantity(inputs: dict[str, Any]) -> int:
    return max(1, _safe_int(_input_value(inputs, QUANTITY_KEYS, 1), 1))


def _extract_duration(inputs: dict[str, Any], class_type: str = "") -> float:
    normalized = _normalize(class_type)
    if normalized == "klingvideonode":
        duration = _kling_multishot_duration(inputs, 0.0)
        if duration > 0:
            return duration
    elif normalized in {
        "klingfirstlastframenode",
        "klingomniprotexttovideonode",
        "klingomniprofirstlastframenode",
        "klingomniprovideotovideonode",
        "klingomniproimagetovideonode",
        "klingomniproeditvideonode",
        "klingtexttovideowithaudio",
        "klingimagetovideowithaudio",
    }:
        duration = _kling_duration(inputs, 0.0)
        if duration > 0:
            return duration
    elif normalized in _SEEDANCE_CLASS_TYPES:
        # Seedance keeps duration inside the "model" dynamic combo, which the
        # flat DURATION_KEYS lookup below cannot see. Without this the caller
        # falls back to execution wall-clock, and a 666s job was billed as 666
        # seconds of video.
        duration = _seedance_duration(inputs, 0.0)
        if duration > 0:
            return duration
    return max(0.0, _safe_float(_input_value(inputs, DURATION_KEYS, 0.0), 0.0))


def _extract_resolution(inputs: dict[str, Any]) -> str:
    width = _input_value(inputs, ("width",), None)
    height = _input_value(inputs, ("height",), None)
    if width is not None and height is not None:
        if not isinstance(width, (list, tuple)) and not isinstance(height, (list, tuple)):
            return f"{width}x{height}"

    value = _input_value(inputs, RESOLUTION_KEYS, "")
    if isinstance(value, (list, tuple)) or value is None:
        value = ""
    if not isinstance(value, dict) and str(value).strip():
        return str(value)

    for key in ("model.resolution", "output.resolution"):
        nested = _input_nested(inputs, key, None)
        if nested is not None and not isinstance(nested, (list, tuple, dict)):
            return str(nested)
    return ""


def _pricing_aliases(partner_name: str, settings: dict[str, Any]) -> list[str]:
    aliases = [partner_name]
    for key in ("aliases", "auto_detect_class_types", "class_types"):
        value = settings.get(key, [])
        if isinstance(value, str):
            aliases.append(value)
        elif isinstance(value, list):
            aliases.extend(str(item) for item in value)
    return aliases


def _match_pricing_entry(
    class_type: str,
    pricing_table: dict[str, dict[str, Any]],
) -> str | None:
    normalized_class_type = _normalize(class_type)
    for partner_name, settings in pricing_table.items():
        if not isinstance(settings, dict):
            continue

        for alias in _pricing_aliases(partner_name, settings):
            normalized_alias = _normalize(alias)
            if not normalized_alias:
                continue
            if normalized_alias == normalized_class_type:
                return partner_name

    return None


def _find_partner_nodes(
    prompt: dict[str, Any],
    title_map: dict[str, str] | None = None,
    when: Any = None,
) -> dict[str, dict[str, Any]]:
    pricing_table = load_pricing_table()
    detected: dict[str, dict[str, Any]] = {}
    title_map = title_map or {}

    for node_id, node_data in prompt.items():
        if not isinstance(node_data, dict):
            continue

        class_type = str(node_data.get("class_type", ""))
        if class_type == "CreditTrackerLogger":
            continue

        inputs = node_data.get("inputs", {})
        if not isinstance(inputs, dict):
            inputs = {}

        meta = node_data.get("_meta", {})
        if not isinstance(meta, dict):
            meta = {}
        node_title = meta.get("title") or title_map.get(str(node_id)) or class_type
        catalog_entry = _catalog_entry_for_node(class_type, str(node_title))

        partner_name = _match_pricing_entry(class_type, pricing_table)
        if partner_name is None:
            partner_name = _match_pricing_entry(str(node_title), pricing_table)
        if partner_name is None:
            partner_name = _match_pricing_entry(f"{class_type} {node_title}", pricing_table)
        if partner_name is None:
            if catalog_entry is None:
                continue
            partner_name = str(catalog_entry.get("display_name") or catalog_entry.get("node_id") or class_type)
        elif catalog_entry is not None and partner_name in {"Kling", "Veo", "Runway"}:
            # Provider-level pricing-table aliases are useful for detection, but
            # reports are more useful when built-in API nodes keep their exact
            # display name.
            partner_name = str(catalog_entry.get("display_name") or partner_name)

        fallback_credits = _estimate_price_badge_credits(class_type, inputs, prompt, when=when)
        if fallback_credits <= 0:
            fallback_credits = _catalog_fallback_credits(catalog_entry, inputs)

        detected[str(node_id)] = {
            "partner_name": partner_name,
            "class_type": class_type,
            "node_title": str(node_title),
            "provider": str(catalog_entry.get("provider", "")) if catalog_entry else "",
            "model_name": _extract_model_name(inputs),
            "input_summary": _extract_input_summary(inputs),
            "quantity": _extract_quantity(inputs),
            "duration_seconds": _extract_duration(inputs, class_type),
            "resolution": _extract_resolution(inputs),
            "fallback_credits": fallback_credits,
        }

    return detected


def _first_text(*values: Any, default: str) -> str:
    for value in values:
        if isinstance(value, str) and value.strip():
            return value.strip()
    return default


def _sanitize_brick_project_name(value: Any) -> str:
    text = str(value or "").strip()
    if not text:
        return ""
    text = re.sub(r'[<>:"/\\|?*]', "-", text)
    text = re.sub(r"\s+", " ", text)
    text = re.sub(r"-{2,}", "-", text)
    text = text.strip(" .-_\t")
    if not text:
        return ""
    if text.upper() in {"CON", "PRN", "AUX", "NUL", *(f"COM{i}" for i in range(1, 10)), *(f"LPT{i}" for i in range(1, 10))}:
        text = f"_{text}"
    return text[:120].strip()


def _unique_text(values: list[str]) -> list[str]:
    seen: set[str] = set()
    unique: list[str] = []
    for value in values:
        cleaned = value.strip()
        key = cleaned.casefold()
        if cleaned and key not in seen:
            seen.add(key)
            unique.append(cleaned)
    return unique


def _preferred_brick_project(projects: list[str]) -> str:
    for project in projects:
        if project.casefold() != BRICK_SAVER_DEFAULT_PROJECT.casefold():
            return project
    return projects[0] if projects else ""


def _brick_projects_from_prompt(prompt: dict[str, Any], title_map: dict[str, str] | None = None) -> list[str]:
    title_map = title_map or {}
    projects: list[str] = []

    for node_id, node_data in prompt.items():
        if not isinstance(node_data, dict):
            continue

        class_type = str(node_data.get("class_type", ""))
        meta = node_data.get("_meta", {})
        if not isinstance(meta, dict):
            meta = {}
        node_title = str(meta.get("title") or title_map.get(str(node_id)) or "")

        if class_type not in BRICK_SAVER_CLASS_TYPES and node_title not in BRICK_SAVER_DISPLAY_NAMES:
            continue

        inputs = node_data.get("inputs", {})
        if not isinstance(inputs, dict):
            continue

        project_name = inputs.get("project_name")
        if not isinstance(project_name, str):
            continue

        clean_project_name = _sanitize_brick_project_name(project_name)
        if clean_project_name:
            projects.append(clean_project_name)

    return _unique_text(projects)


def _brick_projects_from_workflow(workflow: dict[str, Any]) -> list[str]:
    nodes = workflow.get("nodes", [])
    if not isinstance(nodes, list):
        return []

    projects: list[str] = []
    for node in nodes:
        if not isinstance(node, dict):
            continue
        class_type = str(node.get("type") or node.get("class_type") or "")
        title = str(node.get("title") or "")
        if class_type not in BRICK_SAVER_CLASS_TYPES and title not in BRICK_SAVER_DISPLAY_NAMES:
            continue

        properties = node.get("properties", {})
        if isinstance(properties, dict):
            for key in ("project_name", "Project Name", "project"):
                clean_project_name = _sanitize_brick_project_name(properties.get(key))
                if clean_project_name:
                    projects.append(clean_project_name)

        widgets_values = node.get("widgets_values", [])
        if isinstance(widgets_values, list) and widgets_values:
            # Brick Saver's first visible widget after images is project_name.
            clean_project_name = _sanitize_brick_project_name(widgets_values[0])
            if clean_project_name:
                projects.append(clean_project_name)

    return _unique_text(projects)


def _project_context_note(metadata: dict[str, str]) -> str:
    source = metadata.get("project_source", "")
    project_names = metadata.get("project_names", "")
    if source == "brick_saver" and project_names:
        return f"; brick_saver_projects={project_names}"
    if source == "credit_tracker_metadata":
        return "; project_source=credit_tracker_metadata"
    return ""


def _parse_manifest_timestamp(value: Any) -> datetime | None:
    text = str(value or "").strip()
    if not text:
        return None
    if text.endswith("Z"):
        text = f"{text[:-1]}+00:00"
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def _project_names_from_metadata(metadata: dict[str, str]) -> list[str]:
    values = [metadata.get("project_name", "")]
    values.extend(part.strip() for part in metadata.get("project_names", "").split(","))
    return _unique_text([_sanitize_brick_project_name(value) for value in values])


def _expected_saved_asset_types(class_type: str) -> set[str]:
    normalized = _normalize(class_type)
    if "video" in normalized or normalized in {"klingfirstlastframenode", "klingstartendframenode"}:
        return {"video", "sequence"}
    if "image" in normalized or "banana" in normalized or "gemini" in normalized:
        return {"image"}
    return set()


def _recent_brick_saver_result(
    metadata: dict[str, str],
    started_at: datetime | None,
    class_type: str = "",
    finished_at: datetime | None = None,
) -> dict[str, Any] | None:
    if started_at is None:
        return None
    if started_at.tzinfo is None:
        started_at = started_at.replace(tzinfo=timezone.utc)
    started_at = started_at.astimezone(timezone.utc) - timedelta(seconds=RESULT_CONFIRMATION_GRACE_SECONDS)
    finished_at = finished_at or datetime.now().astimezone()
    if finished_at.tzinfo is None:
        finished_at = finished_at.replace(tzinfo=timezone.utc)
    finished_at = finished_at.astimezone(timezone.utc) + timedelta(seconds=RESULT_CONFIRMATION_GRACE_SECONDS)
    expected_asset_types = _expected_saved_asset_types(class_type)

    for project_name in _project_names_from_metadata(metadata):
        manifest_path = COMFY_ROOT_DIR / "output" / "projects" / project_name / "metadata" / "manifest.jsonl"
        if not manifest_path.exists():
            continue
        try:
            lines = manifest_path.read_text(encoding="utf-8", errors="replace").splitlines()
        except Exception:
            continue
        for line in reversed(lines[-200:]):
            try:
                record = json.loads(line)
            except Exception:
                continue
            timestamp = _parse_manifest_timestamp(record.get("timestamp_utc") or record.get("timestamp"))
            if timestamp is None or timestamp < started_at or timestamp > finished_at:
                continue
            asset_type = str(record.get("asset_type") or "").casefold()
            if expected_asset_types and asset_type not in expected_asset_types:
                continue
            file_path = Path(str(record.get("file_path") or ""))
            if file_path.exists():
                return record
    return None


def _metadata_from_json(json_data: dict[str, Any]) -> dict[str, str]:
    prompt = json_data.get("prompt")
    if not isinstance(prompt, dict):
        prompt = {}

    extra_data = json_data.get("extra_data", {})
    if not isinstance(extra_data, dict):
        extra_data = {}

    extra_pnginfo = extra_data.get("extra_pnginfo", {})
    if not isinstance(extra_pnginfo, dict):
        extra_pnginfo = {}

    workflow = extra_pnginfo.get("workflow", {})
    if not isinstance(workflow, dict):
        workflow = {}

    tracker_meta = {}
    for source in (
        json_data.get("credit_tracker"),
        extra_data.get("credit_tracker"),
        extra_pnginfo.get("credit_tracker"),
        workflow.get("credit_tracker"),
    ):
        if isinstance(source, dict):
            tracker_meta.update(source)

    brick_projects = _unique_text(
        [
            *_brick_projects_from_prompt(prompt, _workflow_title_map(json_data)),
            *_brick_projects_from_workflow(workflow),
        ]
    )
    explicit_project = _first_text(
        tracker_meta.get("project_name"),
        tracker_meta.get("project"),
        default="",
    )
    project_name = explicit_project or (_preferred_brick_project(brick_projects) if brick_projects else "General")

    return {
        "project_name": project_name,
        "project_names": ", ".join(brick_projects),
        "project_source": "credit_tracker_metadata" if explicit_project else ("brick_saver" if brick_projects else "default"),
        "user_name": _first_text(
            tracker_meta.get("user_name"),
            tracker_meta.get("user"),
            extra_data.get("client_id"),
            default="Unknown",
        ),
        "workflow_name": _first_text(
            tracker_meta.get("workflow_name"),
            tracker_meta.get("workflow"),
            workflow.get("name"),
            workflow.get("title"),
            extra_pnginfo.get("workflow_name"),
            default="Auto-detected Workflow",
        ),
    }


class AutomaticCreditTracker:
    def __init__(self) -> None:
        self.prompt_data: dict[str, dict[str, Any]] = {}
        self.executed_nodes: dict[str, set[str]] = defaultdict(set)
        self.started_nodes: dict[str, set[str]] = defaultdict(set)
        self.node_start_times: dict[tuple[str, str], float] = {}
        self.logged_nodes: set[tuple[str, str]] = set()
        self.runtime_prices: dict[tuple[str, str], float] = {}

    def on_prompt(self, json_data: dict[str, Any]) -> dict[str, Any]:
        if not AUTO_TRACKING_ENABLED:
            return json_data

        try:
            remember_auth_from_prompt(json_data)
        except Exception as exc:
            LOGGER.warning("Could not cache Comfy account auth for official usage sync: %s", exc)

        prompt = json_data.get("prompt")
        if not isinstance(prompt, dict):
            return json_data

        prompt_id = str(json_data.get("prompt_id") or uuid.uuid4())
        json_data["prompt_id"] = prompt_id

        metadata = _metadata_from_json(json_data)
        detected_nodes = _find_partner_nodes(prompt, _workflow_title_map(json_data))
        if detected_nodes or metadata.get("project_source") != "default":
            self.prompt_data[prompt_id] = {
                "metadata": metadata,
                "detected_nodes": detected_nodes,
                "started_at": datetime.now().astimezone(),
            }
        if detected_nodes:
            LOGGER.info(
                "Automatic tracking found %s priced node(s) in prompt %s.",
                len(detected_nodes),
                prompt_id,
            )
            _write_status(
                "prompt_detected",
                {
                    "prompt_id": prompt_id,
                    "nodes": detected_nodes,
                    "project_name": metadata["project_name"],
                    "project_source": metadata.get("project_source", "default"),
                },
            )
        elif metadata.get("project_source") == "brick_saver":
            _write_status(
                "brick_project_detected",
                {
                    "prompt_id": prompt_id,
                    "project_name": metadata["project_name"],
                    "project_names": metadata.get("project_names", ""),
                },
            )

        return json_data

    def handle_event(self, event: str, data: Any) -> None:
        if not isinstance(data, dict):
            return

        prompt_id = data.get("prompt_id")
        if prompt_id is None:
            return
        prompt_id = str(prompt_id)

        if event == "executing":
            node_id = data.get("node")
            if node_id is not None:
                node_id = str(node_id)
                self.started_nodes[prompt_id].add(node_id)
                self.node_start_times[(prompt_id, node_id)] = time.perf_counter()
            return

        if event == "executed":
            node_id = data.get("node")
            if node_id is not None:
                node_id = str(node_id)
                self.executed_nodes[prompt_id].add(node_id)
                self.log_node(prompt_id, node_id, "executed")
            return

        if event == "execution_success":
            self.flush(prompt_id, "execution_success")
            return

        if event in {"execution_error", "execution_interrupted"}:
            self.flush(prompt_id, event)

    def flush(self, prompt_id: str, status: str) -> None:
        stored = self.prompt_data.get(prompt_id)
        executed = self.executed_nodes.pop(prompt_id, set())
        started = self.started_nodes.pop(prompt_id, set())
        if not stored:
            return

        detected_nodes = stored["detected_nodes"]
        billable_nodes = executed | started
        logged_count = 0

        for node_id, detected in detected_nodes.items():
            if node_id not in billable_nodes:
                continue
            if self.log_node(prompt_id, node_id, status):
                logged_count += 1

        for key in list(self.node_start_times):
            if key[0] == prompt_id:
                self.node_start_times.pop(key, None)
        for key in list(self.runtime_prices):
            if key[0] == prompt_id:
                self.runtime_prices.pop(key, None)
        for key in list(self.logged_nodes):
            if key[0] == prompt_id:
                self.logged_nodes.discard(key)
        self.prompt_data.pop(prompt_id, None)

        if logged_count:
            LOGGER.info(
                "Automatic tracking logged %s priced node(s) for prompt %s.",
                logged_count,
                prompt_id,
            )

    def log_node(self, prompt_id: str, node_id: str, status: str) -> bool:
        key = (prompt_id, node_id)
        if key in self.logged_nodes:
            return False

        stored = self.prompt_data.get(prompt_id)
        if not stored:
            return False

        detected = stored["detected_nodes"].get(node_id)
        if not detected:
            return False

        metadata = stored["metadata"]
        saved_result = None
        if status not in NODE_RESULT_STATUSES:
            saved_result = _recent_brick_saver_result(
                metadata,
                stored.get("started_at"),
                str(detected["class_type"]),
                datetime.now().astimezone(),
            )
        effective_status = "result_confirmed" if saved_result is not None else status
        duration_seconds = float(detected["duration_seconds"])
        if duration_seconds <= 0:
            start_time = self.node_start_times.get((prompt_id, node_id))
            if start_time is not None:
                duration_seconds = max(0.0, time.perf_counter() - start_time)

        notes = (
            "Auto-tracked from workflow execution; "
            f"prompt_id={prompt_id}; node_id={node_id}; "
            f"class_type={detected['class_type']}; status={effective_status}; "
            f"origin_instance={_local_instance_name()}"
            f"{_project_context_note(metadata)}"
        )
        if saved_result is not None:
            notes += (
                "; confirmed by Brick Saver output"
                f"; saved_asset_type={saved_result.get('asset_type', '')}"
                f"; saved_path={saved_result.get('file_path', '')}"
            )

        try:
            runtime_credits = self.runtime_prices.get(key)
            if runtime_credits is not None:
                dedupe_key = make_dedupe_key("runtime_price", prompt_id, node_id, detected["class_type"], runtime_credits)
                if has_dedupe_key(dedupe_key):
                    self.logged_nodes.add(key)
                    return False
                record = log_credit_usage_with_estimate(
                    project_name=metadata["project_name"],
                    user_name=metadata["user_name"],
                    workflow_name=metadata["workflow_name"],
                    partner_node_name=detected["partner_name"],
                    pricing_mode="runtime_price",
                    quantity=int(detected["quantity"]),
                    duration_seconds=duration_seconds,
                    resolution=str(detected["resolution"]),
                    estimated_credits=runtime_credits,
                    notes=f"{notes}; runtime price captured from ComfyUI API node",
                    prompt_id=prompt_id,
                    node_id=node_id,
                    node_class_type=str(detected["class_type"]),
                    node_title=str(detected.get("node_title", "")),
                    model_name=str(detected.get("model_name", "")),
                    input_summary=str(detected.get("input_summary", "")),
                    source="runtime_price",
                    dedupe_key=dedupe_key,
                    pricing_status=pricing_rules.PRICING_PRICED,
                    # A runtime price only exists because the provider quoted one,
                    # which means the call went out. True even when the workflow
                    # later failed -- that is the whole point of taking this branch
                    # before the error check.
                    billing_state=pricing_rules.BILLING_CONFIRMED,
                    pricing_rule="runtime_price",
                )
            else:
                fallback_credits = _safe_float(detected.get("fallback_credits"), 0.0)
                dedupe_key = make_dedupe_key("prompt_scan", prompt_id, node_id, detected["class_type"])
                if has_dedupe_key(dedupe_key):
                    self.logged_nodes.add(key)
                    return False
                if effective_status not in NODE_RESULT_STATUSES and effective_status != "result_confirmed":
                    # The node did not finish. That does NOT mean it was free: a
                    # workflow can call a paid API, get an image back, and fall over
                    # on the next node, and the provider still bills us. Matching
                    # August's 284 failed rows against official billing found 109 of
                    # them charged, worth $71.68 -- so booking zero was wrong 38% of
                    # the time, and booking full cost would have been wrong the other
                    # 62%.
                    #
                    # Neither guess, then. The provisional cost is parked in
                    # unconfirmed_credits where reports can show it separately, and
                    # estimated_credits stays 0 so confirmed totals do not move on a
                    # maybe. reconcile_official settles it against the provider's own
                    # billing feed: a matching event promotes the row to
                    # confirmed_billed at the real price, and a clean window with no
                    # event demotes it to confirmed_unbilled at a true zero.
                    #
                    # A run whose price ComfyUI already reported never reaches here --
                    # the runtime_price branch above takes it, error or not, because a
                    # price means the call definitely happened.
                    record = log_credit_usage_with_estimate(
                        project_name=metadata["project_name"],
                        user_name=metadata["user_name"],
                        workflow_name=metadata["workflow_name"],
                        partner_node_name=detected["partner_name"],
                        pricing_mode="execution_error_unconfirmed",
                        quantity=int(detected["quantity"]),
                        duration_seconds=duration_seconds,
                        resolution=str(detected["resolution"]),
                        estimated_credits=0.0,
                        notes=(
                            f"{notes}; execution did not complete, so the provider may or may not have "
                            f"billed it; provisional cost {fallback_credits:g} credits held as unconfirmed "
                            "pending reconciliation against official usage"
                        ),
                        prompt_id=prompt_id,
                        node_id=node_id,
                        node_class_type=str(detected["class_type"]),
                        node_title=str(detected.get("node_title", "")),
                        model_name=str(detected.get("model_name", "")),
                        input_summary=str(detected.get("input_summary", "")),
                        source="prompt_scan_error",
                        dedupe_key=dedupe_key,
                        pricing_status=(
                            pricing_rules.PRICING_PRICED
                            if fallback_credits > 0
                            else pricing_rules.PRICING_UNKNOWN
                        ),
                        billing_state=pricing_rules.BILLING_UNCONFIRMED,
                        unconfirmed_credits=fallback_credits,
                    )
                elif fallback_credits > 0:
                    record = log_credit_usage_with_estimate(
                        project_name=metadata["project_name"],
                        user_name=metadata["user_name"],
                        workflow_name=metadata["workflow_name"],
                        partner_node_name=detected["partner_name"],
                        pricing_mode="result_confirmed_estimate" if effective_status == "result_confirmed" else "price_badge_estimate",
                        quantity=int(detected["quantity"]),
                        duration_seconds=duration_seconds,
                        resolution=str(detected["resolution"]),
                        estimated_credits=fallback_credits,
                        notes=f"{notes}; estimated from API node price badge formula",
                        prompt_id=prompt_id,
                        node_id=node_id,
                        node_class_type=str(detected["class_type"]),
                        node_title=str(detected.get("node_title", "")),
                        model_name=str(detected.get("model_name", "")),
                        input_summary=str(detected.get("input_summary", "")),
                        source="prompt_scan_result_confirmed" if effective_status == "result_confirmed" else "prompt_scan_price_badge",
                        dedupe_key=dedupe_key,
                        pricing_status=pricing_rules.PRICING_PRICED,
                        pricing_rule=f"estimator:{detected['class_type']}",
                    )
                else:
                    record = log_credit_usage(
                        project_name=metadata["project_name"],
                        user_name=metadata["user_name"],
                        workflow_name=metadata["workflow_name"],
                        partner_node_name=detected["partner_name"],
                        quantity=int(detected["quantity"]),
                        duration_seconds=duration_seconds,
                        resolution=str(detected["resolution"]),
                        notes=notes,
                        prompt_id=prompt_id,
                        node_id=node_id,
                        node_class_type=str(detected["class_type"]),
                        node_title=str(detected.get("node_title", "")),
                        model_name=str(detected.get("model_name", "")),
                        input_summary=str(detected.get("input_summary", "")),
                        source="prompt_scan_result_confirmed" if effective_status == "result_confirmed" else "prompt_scan",
                        dedupe_key=dedupe_key,
                    )
            self.logged_nodes.add(key)
            LOGGER.info(format_summary(record))
            # A row that arrives here with nothing on it is not a free run, it is a
            # run whose cost nobody captured -- and at INFO, in among every
            # successful row, that reads as routine. Said plainly and at WARNING so
            # the difference is legible in a log nobody reads closely.
            if record.pricing_status == pricing_rules.PRICING_UNKNOWN:
                LOGGER.warning(
                    "No price captured for %s (node %s, prompt %s, mode %r). The run still cost money; "
                    "this row records none of it.",
                    record.node_class_type or record.partner_node_name,
                    record.node_id,
                    record.prompt_id,
                    record.pricing_mode,
                )
            _check_pricing_coverage()
            _write_status(
                "runtime_price_logged",
                {
                    "prompt_id": prompt_id,
                    "node_id": node_id,
                    "class_type": detected["class_type"],
                    "partner_node_name": detected["partner_name"],
                    "project_name": metadata["project_name"],
                    "project_source": metadata.get("project_source", "default"),
                    "estimated_credits": record.estimated_credits,
                },
            )
            return True
        except Exception as exc:
            LOGGER.warning(
                "Automatic tracker could not log prompt %s node %s: %s",
                prompt_id,
                node_id,
                exc,
            )
            return False

    def capture_runtime_price(self, prompt_id: str, node_id: str, price_usd: float) -> None:
        credits = round(max(0.0, float(price_usd)) * CREDITS_PER_USD, 4)
        self.runtime_prices[(str(prompt_id), str(node_id))] = credits

    def log_runtime_price_direct(
        self,
        prompt_id: str,
        node_id: str,
        class_type: str,
        price_usd: float,
    ) -> bool:
        """Log API-node runtime price even if prompt JSON detection did not run."""
        prompt_id = str(prompt_id)
        node_id = str(node_id)
        key = (prompt_id, node_id)
        if key in self.logged_nodes:
            return False

        credits = round(max(0.0, float(price_usd)) * CREDITS_PER_USD, 4)
        if credits <= 0:
            return False

        stored = self.prompt_data.get(prompt_id, {})
        metadata = stored.get(
            "metadata",
            {
                "project_name": "General",
                "project_names": "",
                "project_source": "default",
                "user_name": "Unknown",
                "workflow_name": "Auto-detected Workflow",
            },
        )

        detected = stored.get("detected_nodes", {}).get(node_id)
        if detected:
            partner_name = detected["partner_name"]
            quantity = int(detected["quantity"])
            duration_seconds = float(detected["duration_seconds"])
            resolution = str(detected["resolution"])
            node_title = str(detected.get("node_title", ""))
            model_name = str(detected.get("model_name", ""))
            input_summary = str(detected.get("input_summary", ""))
        else:
            partner_name = _match_pricing_entry(class_type, load_pricing_table())
            if partner_name is None:
                if not TRACK_UNMAPPED_RUNTIME_PRICE_NODES:
                    LOGGER.warning(
                        "Runtime price captured for unpriced API node class_type=%s, node_id=%s.",
                        class_type,
                        node_id,
                    )
                    return False
                partner_name = class_type
            quantity = 1
            duration_seconds = 0.0
            resolution = ""
            node_title = class_type
            model_name = ""
            input_summary = ""

        notes = (
            "Auto-tracked from ComfyUI API-node runtime price; "
            f"prompt_id={prompt_id}; node_id={node_id}; class_type={class_type}; "
            f"origin_instance={_local_instance_name()}"
            f"{_project_context_note(metadata)}"
        )
        source = "runtime_price" if _match_pricing_entry(class_type, load_pricing_table()) else "runtime_price_unmapped"
        dedupe_key = make_dedupe_key(source, prompt_id, node_id, class_type, credits)
        if has_dedupe_key(dedupe_key):
            self.logged_nodes.add(key)
            return False

        try:
            record = log_credit_usage_with_estimate(
                project_name=metadata["project_name"],
                user_name=metadata["user_name"],
                workflow_name=metadata["workflow_name"],
                partner_node_name=partner_name,
                pricing_mode="runtime_price",
                quantity=quantity,
                duration_seconds=duration_seconds,
                resolution=resolution,
                estimated_credits=credits,
                notes=notes,
                prompt_id=prompt_id,
                node_id=node_id,
                node_class_type=class_type,
                node_title=node_title,
                model_name=model_name,
                input_summary=input_summary,
                source=source,
                dedupe_key=dedupe_key,
            )
            self.logged_nodes.add(key)
            LOGGER.info(format_summary(record))
            _write_status(
                "runtime_price_logged",
                {
                    "prompt_id": prompt_id,
                    "node_id": node_id,
                    "class_type": class_type,
                    "partner_node_name": partner_name,
                    "project_name": metadata["project_name"],
                    "project_source": metadata.get("project_source", "default"),
                    "estimated_credits": credits,
                },
            )
            return True
        except Exception as exc:
            LOGGER.warning(
                "Automatic tracker could not log runtime price for prompt %s node %s: %s",
                prompt_id,
                node_id,
                exc,
            )
            return False


AUTO_TRACKER = AutomaticCreditTracker()


def register_auto_tracker() -> None:
    server = getattr(PromptServer, "instance", None) if PromptServer is not None else None
    if server is None:
        LOGGER.warning("Automatic tracker could not register because PromptServer is unavailable.")
        return

    if getattr(server, "_credit_tracker_auto_registered", False):
        return

    server.add_on_prompt_handler(AUTO_TRACKER.on_prompt)

    original_send_sync = server.send_sync

    def wrapped_send_sync(event, data, sid=None):
        try:
            AUTO_TRACKER.handle_event(event, data)
        except Exception as exc:
            LOGGER.warning("Automatic tracker event handling failed: %s", exc)
        return original_send_sync(event, data, sid)

    server.send_sync = wrapped_send_sync

    server_credit_capture = False

    try:
        from comfy_execution.utils import get_executing_context
        from comfy_api_nodes.util import client as api_client

        # ComfyUI 0.33.x moved API-node cost reporting off the price_extractor
        # callback and onto the X-Comfy-Credits-Used response header: the proxy
        # reports the real charge, client.py remembers it per node execution, and
        # _display_text prefers it over the price argument. No node module passes a
        # price_extractor any more, so price is now always None and the hook below
        # never fires -- the node runs, gets billed, and lands in the log as
        # pricing_mode "unknown" with 0 credits.
        #
        # Providers migrated one at a time (OpenAI 2026-08-06, BFL and ByteDance
        # 2026-08-18), each going dark the day its module was updated, so this reads
        # the header the migration moves everything to rather than waiting for the
        # next provider to drop off.
        #
        # The header is already in credits; capture_runtime_price and
        # log_runtime_price_direct both take USD, hence the divide.
        original_remember_credits = api_client._maybe_remember_credits_used

        def wrapped_remember_credits(node_cls, header_value):
            result = original_remember_credits(node_cls, header_value)
            try:
                credits = api_client._get_remembered_credits_used(node_cls)
                if credits:
                    context = get_executing_context()
                    if context is not None:
                        price_usd = float(credits) / CREDITS_PER_USD
                        AUTO_TRACKER.capture_runtime_price(context.prompt_id, context.node_id, price_usd)
                        AUTO_TRACKER.log_runtime_price_direct(
                            context.prompt_id,
                            context.node_id,
                            _node_schema_id(node_cls),
                            price_usd,
                        )
            except Exception as exc:
                LOGGER.warning("Automatic tracker could not capture server-reported credits: %s", exc)
            return result

        api_client._maybe_remember_credits_used = wrapped_remember_credits
        server_credit_capture = True

        original_display_text = api_client._display_text

        def wrapped_display_text(node_cls, text, *, status=None, price=None):
            if price is not None:
                try:
                    context = get_executing_context()
                    if context is not None:
                        class_type = _node_schema_id(node_cls)
                        AUTO_TRACKER.capture_runtime_price(context.prompt_id, context.node_id, float(price))
                        AUTO_TRACKER.log_runtime_price_direct(
                            context.prompt_id,
                            context.node_id,
                            class_type,
                            float(price),
                        )
                except Exception as exc:
                    LOGGER.warning("Automatic tracker could not capture runtime price: %s", exc)
            return original_display_text(node_cls, text, status=status, price=price)

        api_client._display_text = wrapped_display_text
    except Exception as exc:
        LOGGER.warning("Automatic tracker could not patch API-node runtime price capture: %s", exc)

    server._credit_tracker_auto_registered = True
    # server_credit_capture says whether the X-Comfy-Credits-Used hook took. It is
    # the half that still works once a provider migrates off price_extractor, and
    # the failure is silent -- runs keep landing as "unknown" with 0 credits -- so
    # it is worth being able to read the answer without reproducing a paid run.
    # Everything this tracker knows about cost it learns by patching private
    # ComfyUI functions -- names with a leading underscore, which move without
    # notice and took the OpenAI nodes down with them on 2026-08-06. The patches
    # themselves cannot prevent that, but they can refuse to fail quietly: record
    # which targets were found, against which ComfyUI, so "did the hooks take?"
    # is a question with a written answer rather than a paid run to reproduce.
    hooks = _patch_target_report()
    missing = [name for name, present in hooks.items() if not present]
    if missing:
        LOGGER.warning(
            "ComfyUI %s does not expose %s. Cost capture through those paths is inactive, "
            "and runs relying on them will be logged with no price.",
            _comfyui_version(),
            ", ".join(missing),
        )
    _write_status(
        "registered",
        {
            "runtime_price_capture": True,
            "prompt_hook": True,
            "server_credit_capture": server_credit_capture,
            "comfyui_version": _comfyui_version(),
            "instance_name": _local_instance_name(),
            "serverless_worker": is_serverless_worker(),
            "patch_targets": hooks,
            "pricing_coverage": _check_pricing_coverage(force=True),
        },
    )
    LOGGER.info("Automatic credit tracking registered. Add pricing-table aliases to track nodes without adding a logger node.")

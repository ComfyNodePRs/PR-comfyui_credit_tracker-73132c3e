"""
ComfyUI-Credit-Tracker

A small ComfyUI custom node package for estimating and logging Partner/API Node
credit usage to SQLite.
"""

try:
    from .nodes import NODE_CLASS_MAPPINGS, NODE_DISPLAY_NAME_MAPPINGS
except Exception as exc:
    print(f"[ComfyUI-Credit-Tracker] Failed to load custom nodes: {exc}")
    NODE_CLASS_MAPPINGS = {}
    NODE_DISPLAY_NAME_MAPPINGS = {}

try:
    from .auto_tracker import register_auto_tracker

    register_auto_tracker()
except Exception as exc:
    print(f"[ComfyUI-Credit-Tracker] Failed to register automatic tracker: {exc}")

try:
    from .dashboard import register_dashboard_routes

    register_dashboard_routes()
except Exception as exc:
    print(f"[ComfyUI-Credit-Tracker] Failed to register dashboard routes: {exc}")

try:
    from .auto_tracker import is_serverless_worker
    from .official_usage import start_official_usage_autosync

    # Not inside a RunPod serverless worker. The autosync reconciles logged spend
    # against the provider's own usage history over time -- it needs a database
    # that outlives the run and provider auth that a worker does not have. There it
    # would be a background thread making network calls inside a billing-critical
    # container, on behalf of a database discarded when the job ends. The
    # reconciliation belongs on the workstation, against rows the workers report.
    if is_serverless_worker():
        print("[ComfyUI-Credit-Tracker] Serverless worker detected; official usage auto-sync not started.")
    else:
        start_official_usage_autosync()
except Exception as exc:
    print(f"[ComfyUI-Credit-Tracker] Failed to start official usage auto-sync: {exc}")

WEB_DIRECTORY = "./web"

__all__ = ["NODE_CLASS_MAPPINGS", "NODE_DISPLAY_NAME_MAPPINGS", "WEB_DIRECTORY"]

"""One-time configuration migrations for kira_magpie_acp_cache.

When a release changes default values in schema.json, KiraAI's
_ensure_plugin_config() only fills missing keys and keeps existing values in
data/config/plugins/kira_magpie_acp_cache.json. This module performs an
explicit, strictly once-per-installation migration through KiraAI's official
plugin_mgr.update_plugin_config() channel, guarded by an atomic marker file in
the plugin's persistent data directory so user edits made after migration are
never overwritten.
"""

from __future__ import annotations

import json
import time
from pathlib import Path
from typing import Any

# Delay before running migration so initialize() completes cleanly first.
MIGRATION_DELAY_S = 1.5

MARKER_FILE = "config_migrations.json"
MIGRATION_KEY = "unlimited_reset_defaults_v120"

# Fields uniformly migrated in v1.2.0 to disable artificial cache resets and
# maximize cloud prompt cache retention + Magpie live ACP process reuse.
V120_LEDGER_DEFAULTS: dict[str, int | bool] = {
    "idle_reset_seconds": 0,
    "max_cached_turns": 0,
    "max_ledger_chars": 0,
    "max_media_mb": 0,
    "reset_on_ksm_summary": False,
}


def _load_markers(data_dir: Path) -> dict[str, Any]:
    path = data_dir / MARKER_FILE
    if not path.is_file():
        return {}
    try:
        loaded = json.loads(path.read_text(encoding="utf-8"))
        return loaded if isinstance(loaded, dict) else {}
    except Exception:
        return {}


def _save_markers(data_dir: Path, markers: dict[str, Any]) -> None:
    data_dir.mkdir(parents=True, exist_ok=True)
    path = data_dir / MARKER_FILE
    tmp = path.with_name(path.name + ".tmp")
    tmp.write_text(json.dumps(markers, ensure_ascii=False, indent=2), encoding="utf-8")
    tmp.replace(path)


def marker_applied(data_dir: Path | str | None) -> bool:
    """Return True if the v1.2.0 migration has already been recorded."""
    if data_dir is None:
        return False
    try:
        markers = _load_markers(Path(data_dir))
        return bool(markers.get(MIGRATION_KEY))
    except Exception:
        return False


def write_marker(
    data_dir: Path | str | None,
    *,
    migrated: bool,
    previous: dict[str, Any] | None = None,
) -> None:
    """Atomically record the migration marker while preserving other keys."""
    if data_dir is None:
        return
    pdir = Path(data_dir)
    markers = _load_markers(pdir)
    markers[MIGRATION_KEY] = {
        "applied": True,
        "migrated": bool(migrated),
        "previous": previous or {},
        "at": int(time.time()),
    }
    _save_markers(pdir, markers)


def remove_marker(data_dir: Path | str | None) -> None:
    """Rollback marker key if config persistence failed so next load retries."""
    if data_dir is None:
        return
    try:
        pdir = Path(data_dir)
        markers = _load_markers(pdir)
        if MIGRATION_KEY in markers:
            markers.pop(MIGRATION_KEY, None)
            _save_markers(pdir, markers)
    except Exception:
        pass


def needs_v120_migration(ledger_cfg: dict[str, Any] | None) -> bool:
    """Return True if any migrated ledger key differs from the v1.2.0 default."""
    if not isinstance(ledger_cfg, dict):
        return False
    for key, target in V120_LEDGER_DEFAULTS.items():
        if key in ledger_cfg and ledger_cfg[key] != target:
            return True
    return False


async def run_v120_migration(
    plugin: Any,
    plugin_id: str,
    data_dir: Path | str | None,
    log: Any,
) -> str:
    """Run the one-time v1.2.0 ledger reset-threshold migration.

    Returns one of: 'migrated', 'marked', 'skip', 'error'.
    Never raises; failures are logged and safely retried on next plugin load.
    """
    if data_dir is None or marker_applied(data_dir):
        return "skip"

    mgr = getattr(getattr(plugin, "ctx", None), "plugin_mgr", None)
    if mgr is None:
        return "skip"

    insts = getattr(mgr, "plugin_instances", None)
    if isinstance(insts, dict) and insts.get(plugin_id) is not plugin:
        return "skip"

    is_enabled = getattr(mgr, "is_plugin_enabled", None)
    if callable(is_enabled):
        try:
            if not is_enabled(plugin_id):
                return "skip"
        except Exception:
            pass

    try:
        current: Any = None
        getter = getattr(mgr, "get_plugin_config", None)
        if callable(getter):
            current = getter(plugin_id)
        if not isinstance(current, dict):
            cfgs = getattr(mgr, "plugin_configs", None)
            if isinstance(cfgs, dict):
                current = cfgs.get(plugin_id)
        if not isinstance(current, dict):
            current = getattr(plugin, "plugin_cfg", None)

        ledger_cfg = (
            current.get("section_ledger")
            if isinstance(current, dict) and isinstance(current.get("section_ledger"), dict)
            else None
        )

        if not needs_v120_migration(ledger_cfg):
            write_marker(data_dir, migrated=False)
            return "marked"

        assert ledger_cfg is not None
        previous = {k: ledger_cfg.get(k) for k in V120_LEDGER_DEFAULTS if k in ledger_cfg}
        new_ledger = dict(ledger_cfg)
        for k, target in V120_LEDGER_DEFAULTS.items():
            new_ledger[k] = target

        # Write marker BEFORE update_plugin_config() triggers hot-reload so the
        # reloaded plugin instance sees the marker immediately and never loops.
        write_marker(data_dir, migrated=True, previous=previous)
        try:
            await mgr.update_plugin_config(plugin_id, {"section_ledger": new_ledger})
        except Exception:
            remove_marker(data_dir)
            raise

        log.info(
            "[magpie-acp-cache] v1.2.0 one-time config migration applied: "
            "reset caps migrated %s -> all 0 (unlimited)",
            previous,
        )
        return "migrated"
    except Exception as exc:
        log.warning(
            "[magpie-acp-cache] v1.2.0 config migration deferred (will retry next load): %s",
            exc,
        )
        return "error"

"""One-time configuration migrations for kira_magpie_acp_cache.

When a release changes default values in schema.json, KiraAI's
_ensure_plugin_config() only fills missing keys and keeps existing values in
data/config/plugins/kira_magpie_acp_cache.json. This module performs explicit,
strictly once-per-installation migrations through KiraAI's official
plugin_mgr.update_plugin_config() channel, guarded by atomic markers in the
plugin's persistent data directory so user edits made after migration are never
overwritten.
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
MIGRATION_KEY_V122 = "unlimited_ksm_delta_v122"

# Fields uniformly migrated in v1.2.0 to disable artificial cache resets and
# maximize cloud prompt cache retention + Magpie live ACP process reuse.
V120_LEDGER_DEFAULTS: dict[str, int | bool] = {
    "idle_reset_seconds": 0,
    "max_cached_turns": 0,
    "max_ledger_chars": 0,
    "max_media_mb": 0,
    "reset_on_ksm_summary": False,
}

# Prior to v1.2.2, ksm_delta_max_items defaulted to 12. Only migrate installations
# that still have the legacy default 12; leave any explicit user value untouched.
V122_LEGACY_KSM_DELTA_DEFAULT = 12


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


def marker_applied(data_dir: Path | str | None, key: str = MIGRATION_KEY) -> bool:
    """Return True if the specified migration key has already been recorded."""
    if data_dir is None:
        return False
    try:
        markers = _load_markers(Path(data_dir))
        return bool(markers.get(key))
    except Exception:
        return False


def has_pending_migrations(data_dir: Path | str | None) -> bool:
    """Return True if any one-time config migration has not yet been recorded."""
    if data_dir is None:
        return False
    return not marker_applied(data_dir, MIGRATION_KEY) or not marker_applied(
        data_dir, MIGRATION_KEY_V122
    )


def write_marker(
    data_dir: Path | str | None,
    *,
    migrated: bool,
    previous: dict[str, Any] | None = None,
    key: str = MIGRATION_KEY,
) -> None:
    """Atomically record a migration marker while preserving other keys."""
    if data_dir is None:
        return
    pdir = Path(data_dir)
    markers = _load_markers(pdir)
    markers[key] = {
        "applied": True,
        "migrated": bool(migrated),
        "previous": previous or {},
        "at": int(time.time()),
    }
    _save_markers(pdir, markers)


def remove_marker(data_dir: Path | str | None, key: str = MIGRATION_KEY) -> None:
    """Rollback marker key if config persistence failed so next load retries."""
    if data_dir is None:
        return
    try:
        pdir = Path(data_dir)
        markers = _load_markers(pdir)
        if key in markers:
            markers.pop(key, None)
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


def needs_v122_migration(ledger_cfg: dict[str, Any] | None) -> bool:
    """Return True if ksm_delta_max_items is still at the legacy default (12)."""
    if not isinstance(ledger_cfg, dict):
        return False
    return ledger_cfg.get("ksm_delta_max_items") == V122_LEGACY_KSM_DELTA_DEFAULT


def _read_current_ledger_cfg(plugin: Any, plugin_id: str, mgr: Any) -> dict[str, Any] | None:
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
    if isinstance(current, dict) and isinstance(current.get("section_ledger"), dict):
        return current["section_ledger"]
    return None


def _can_migrate_plugin(plugin: Any, plugin_id: str) -> Any | None:
    mgr = getattr(getattr(plugin, "ctx", None), "plugin_mgr", None)
    if mgr is None:
        return None
    insts = getattr(mgr, "plugin_instances", None)
    if isinstance(insts, dict) and insts.get(plugin_id) is not plugin:
        return None
    is_enabled = getattr(mgr, "is_plugin_enabled", None)
    if callable(is_enabled):
        try:
            if not is_enabled(plugin_id):
                return None
        except Exception:
            pass
    return mgr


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
    if data_dir is None or marker_applied(data_dir, MIGRATION_KEY):
        return "skip"

    mgr = _can_migrate_plugin(plugin, plugin_id)
    if mgr is None:
        return "skip"

    try:
        ledger_cfg = _read_current_ledger_cfg(plugin, plugin_id, mgr)
        if not needs_v120_migration(ledger_cfg):
            write_marker(data_dir, migrated=False, key=MIGRATION_KEY)
            return "marked"

        assert ledger_cfg is not None
        previous = {k: ledger_cfg.get(k) for k in V120_LEDGER_DEFAULTS if k in ledger_cfg}
        new_ledger = dict(ledger_cfg)
        for k, target in V120_LEDGER_DEFAULTS.items():
            new_ledger[k] = target

        # Write marker BEFORE update_plugin_config() triggers hot-reload so the
        # reloaded plugin instance sees the marker immediately and never loops.
        write_marker(data_dir, migrated=True, previous=previous, key=MIGRATION_KEY)
        try:
            await mgr.update_plugin_config(plugin_id, {"section_ledger": new_ledger})
        except Exception:
            remove_marker(data_dir, MIGRATION_KEY)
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


async def run_pending_migrations(
    plugin: Any,
    plugin_id: str,
    data_dir: Path | str | None,
    log: Any,
) -> str:
    """Run all pending one-time config migrations (v1.2.0 + v1.2.2) in one atomic write.

    Combining pending migrations into a single update_plugin_config() call avoids
    back-to-back hot-reloads when upgrading directly from v1.0.x/v1.1.x to v1.2.2+.
    Returns one of: 'migrated', 'marked', 'skip', 'error'.
    """
    if data_dir is None or not has_pending_migrations(data_dir):
        return "skip"

    mgr = _can_migrate_plugin(plugin, plugin_id)
    if mgr is None:
        return "skip"

    need_check_v120 = not marker_applied(data_dir, MIGRATION_KEY)
    need_check_v122 = not marker_applied(data_dir, MIGRATION_KEY_V122)

    try:
        ledger_cfg = _read_current_ledger_cfg(plugin, plugin_id, mgr)
        new_ledger = dict(ledger_cfg) if isinstance(ledger_cfg, dict) else {}

        do_v120 = need_check_v120 and needs_v120_migration(ledger_cfg)
        do_v122 = need_check_v122 and needs_v122_migration(ledger_cfg)

        if not do_v120 and not do_v122:
            if need_check_v120:
                write_marker(data_dir, migrated=False, key=MIGRATION_KEY)
            if need_check_v122:
                write_marker(data_dir, migrated=False, key=MIGRATION_KEY_V122)
            return "marked"

        written_keys: list[str] = []
        v120_prev: dict[str, Any] = {}
        v122_prev: dict[str, Any] = {}

        if do_v120 and ledger_cfg is not None:
            v120_prev = {k: ledger_cfg.get(k) for k in V120_LEDGER_DEFAULTS if k in ledger_cfg}
            for k, target in V120_LEDGER_DEFAULTS.items():
                new_ledger[k] = target
        if do_v122 and ledger_cfg is not None:
            v122_prev = {"ksm_delta_max_items": ledger_cfg.get("ksm_delta_max_items")}
            new_ledger["ksm_delta_max_items"] = 0

        # Persist markers BEFORE update_plugin_config() triggers hot-reload.
        if need_check_v120:
            write_marker(data_dir, migrated=do_v120, previous=v120_prev, key=MIGRATION_KEY)
            written_keys.append(MIGRATION_KEY)
        if need_check_v122:
            write_marker(data_dir, migrated=do_v122, previous=v122_prev, key=MIGRATION_KEY_V122)
            written_keys.append(MIGRATION_KEY_V122)

        try:
            await mgr.update_plugin_config(plugin_id, {"section_ledger": new_ledger})
        except Exception:
            for k in written_keys:
                remove_marker(data_dir, k)
            raise

        if do_v120:
            log.info(
                "[magpie-acp-cache] v1.2.0 one-time config migration applied: "
                "reset caps migrated %s -> all 0 (unlimited)",
                v120_prev,
            )
        if do_v122:
            log.info(
                "[magpie-acp-cache] v1.2.2 one-time config migration applied: "
                "ksm_delta_max_items migrated %s -> 0 (unlimited)",
                v122_prev.get("ksm_delta_max_items"),
            )
        return "migrated"
    except Exception as exc:
        log.warning(
            "[magpie-acp-cache] config migration deferred (will retry next load): %s",
            exc,
        )
        return "error"

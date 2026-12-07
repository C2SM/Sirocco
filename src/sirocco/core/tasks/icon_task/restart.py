"""ICON restart modes and the stable links used for checkpoints."""

from typing import Literal, cast

import f90nml

RESTART_MODE_T = Literal["sync", "async", "joint procs multifile", "dedicated procs multifile"]
RESTART_MODES = ("sync", "async", "joint procs multifile", "dedicated procs multifile")


def restart_mode(namelist: f90nml.Namelist, writers: int) -> RESTART_MODE_T:
    """Resolve and validate the restart mode against allocated writers."""
    mode = namelist.get("io_nml", {}).get("restart_write_mode", "")
    if not isinstance(mode, str):
        msg = f"restart_write_mode must be a string, got {mode!r}"
        raise TypeError(msg)
    # ICON only treats a blank string as unset: leading spaces would break its mode selection
    if not mode.strip():
        mode = "async" if writers > 0 else "sync"
    if mode not in RESTART_MODES:
        msg = f"Unsupported restart_write_mode {mode!r}, expected one of {RESTART_MODES} or a blank string"
        raise ValueError(msg)
    if mode in ("async", "dedicated procs multifile") and writers == 0:
        msg = f"restart_write_mode={mode!r} requires exe cpu/gpu procs.<model>.restart > 0"
        raise ValueError(msg)
    if mode in ("sync", "joint procs multifile") and writers:
        msg = f"restart_write_mode={mode!r} requires exe cpu/gpu procs.<model>.restart = 0"
        raise ValueError(msg)
    return cast("RESTART_MODE_T", mode)


def restart_link_names(model_name: str, mode: RESTART_MODE_T, n_domains: int) -> list[str]:
    """Format restart links from the resolved mode and domain count."""
    if "multifile" in mode:
        return [f"multifile_restart_{model_name}.mfr"]
    return [f"restart_{model_name}_DOM{domain:02d}.nc" for domain in range(1, n_domains + 1)]

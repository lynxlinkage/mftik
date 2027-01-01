"""What ``python -m mftik.run`` and ``python -m mftik.md.run`` share."""

from __future__ import annotations

import importlib
import os
import sys
import traceback
from typing import Any

from mftik._version import package_version


def resolve_release(release: str | None) -> str:
    """``Hello.release``: argument, then ``MFTIK_RELEASE``, then the package version."""
    if release:
        return release
    from_env = os.environ.get("MFTIK_RELEASE", "")
    if from_env:
        return from_env
    return package_version()


def format_load_error(spec: str, exc: BaseException) -> str:
    """``Done.error`` when the entrypoint cannot build the worker (E04-D012)."""
    return f"load {spec}: {type(exc).__name__}: {exc}"


def import_class(spec: str) -> Any:
    """The object ``module:Class`` names."""
    module_name, sep, class_name = spec.partition(":")
    if sep != ":" or not module_name or not class_name or ":" in class_name:
        raise ValueError(f"want module:Class, got {spec!r}")
    return getattr(importlib.import_module(module_name), class_name)


def configure_line_buffering() -> None:
    """Make stdout and stderr line buffered (E04-D002)."""
    for stream in (sys.stdout, sys.stderr):
        reconfigure = getattr(stream, "reconfigure", None)
        if reconfigure is None:
            continue
        try:
            reconfigure(line_buffering=True)
        except (AttributeError, OSError, ValueError):
            continue


def write_traceback(exc: BaseException) -> None:
    try:
        traceback.print_exception(exc, file=sys.stderr)
    except (OSError, ValueError):
        return

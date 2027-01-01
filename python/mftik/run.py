"""``mftik.run`` and ``python -m mftik.run module:Class`` (PROTOCOL §8.2)."""

from __future__ import annotations

import sys

from mftik._entry import (
    configure_line_buffering,
    format_load_error,
    import_class,
    resolve_release,
    write_traceback,
)
from mftik._mftik import _run, _run_load_failed
from mftik.strategy import Strategy


def load_strategy(spec: str) -> Strategy:
    """Import ``module:Class``, construct it with no arguments, and check the type."""
    obj = import_class(spec)()
    if not isinstance(obj, Strategy):
        raise TypeError(f"{spec} is not a mftik.Strategy")
    return obj


def run(
    strategy: Strategy,
    release: str | None = None,
    *,
    version: str = "",
    commit: str = "",
) -> None:
    """Host ``strategy`` until the process exits. Does not return.

    ``version`` and ``commit`` are the strategy's log fields. They do not
    replace ``Hello.release``.
    """
    if not isinstance(strategy, Strategy):
        raise TypeError("strategy must be an instance of mftik.Strategy")
    if not isinstance(version, str):
        raise TypeError("version must be str")
    if not isinstance(commit, str):
        raise TypeError("commit must be str")
    _run(strategy, resolve_release(release), version, commit)


def _enter_load_failed(spec: str, exc: BaseException) -> None:
    write_traceback(exc)
    _run_load_failed(format_load_error(spec, exc), resolve_release(None))


def main(argv: list[str] | None = None) -> None:
    """``python -m mftik.run module:Class``."""
    configure_line_buffering()
    args = list(sys.argv if argv is None else argv)
    if len(args) != 2:
        spec = args[1] if len(args) > 1 else ""
        _enter_load_failed(spec, TypeError("usage: python -m mftik.run module:Class"))
        return
    spec = args[1]
    try:
        strategy = load_strategy(spec)
    except BaseException as exc:
        _enter_load_failed(spec, exc)
        return
    run(strategy)


if __name__ == "__main__":
    main()

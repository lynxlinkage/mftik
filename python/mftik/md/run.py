"""``python -m mftik.md.run module:Class`` (PROTOCOL §8.2, §13).

The event loop is on the main thread, where Python delivers signals. Native
threads run the protocol. They leave what they want from the source in a
``_Host`` and make its descriptor readable, and ``_Worker`` answers from the
loop. The process ends in native code.
"""

from __future__ import annotations

import asyncio
import inspect
import os
import stat
import sys
from typing import Any

from mftik._entry import (
    configure_line_buffering,
    format_load_error,
    import_class,
    resolve_release,
    write_traceback,
)
from mftik._mftik import md
from mftik.md import Feed, Init, Link, Refused, Source

_native: Any = md  # the stub is of the package, and _Host is only in the native module


def load_source(spec: str) -> type[Source]:
    """Import ``module:Class`` and check that the worker can run it."""
    cls = import_class(spec)
    if not (isinstance(cls, type) and issubclass(cls, Source)):
        raise TypeError(f"{spec} is not a mftik.md.Source")
    # A coroutine that nobody awaits would accept every feed.
    if inspect.iscoroutinefunction(cls.accept):
        raise TypeError("accept is async")
    if not inspect.iscoroutinefunction(cls.connect):
        raise TypeError("connect is not async")
    return cls


def describe(exc: BaseException) -> str:
    # A TaskGroup wraps what went wrong in it, and its own text does not say what that was.
    while isinstance(exc, BaseExceptionGroup):
        exc = exc.exceptions[0]
    return f"{type(exc).__name__}: {exc}"


class _Worker:
    def __init__(self, host: Any, source_class: type[Source] | None, load_error: str) -> None:
        self._host = host
        self._class = source_class
        self._load_error = load_error
        self._source: Source | None = None
        self._link: Any = None
        self._task: asyncio.Task[None] | None = None
        self._last_error = ""

    async def serve(self) -> None:
        asyncio.get_running_loop().add_reader(self._host.fileno(), self._turn)
        await asyncio.Event().wait()

    def _turn(self) -> None:
        for kind, arg, answer in self._host.take():
            if kind == "open":
                answer(self._open(arg))
            elif kind == "accept":
                answer(self._accept(arg))
            elif kind == "connect":
                self._link = Link(arg)
                self._task = asyncio.create_task(self._connect(self._link, answer))
            elif self._link is None or self._task is None or arg != self._link.epoch:
                continue
            elif kind == "changed":
                self._link._moved.set()
            else:
                self._task.cancel()

    # asyncio ends the loop on SystemExit and KeyboardInterrupt, and with it the
    # process, before the platform has heard why. So the three below take every
    # exception.

    def _open(self, init: Init) -> str | None:
        if self._class is None:
            return self._load_error
        try:
            self._source = self._class(init)
        except BaseException as exc:
            write_traceback(exc)
            return describe(exc)
        return None

    def _accept(self, feed: Feed) -> str | None:
        assert self._source is not None
        try:
            answer = self._source.accept(feed)
            if answer is not None:
                raise TypeError(f"accept returned {answer!r}, want None or an exception")
        except Refused as exc:
            return str(exc)
        except BaseException as exc:
            write_traceback(exc)
            return describe(exc)
        return None

    async def _connect(self, link: Link, answer: Any) -> None:
        assert self._source is not None
        error = None
        try:
            await self._source.connect(link)
        except BaseException as exc:
            error = describe(exc)
            # A venue that is down fails the same way every time.
            if error != self._last_error and not isinstance(exc, asyncio.CancelledError):
                write_traceback(exc)
            self._last_error = error
        answer(error)


def check_control_fd() -> None:
    """Without a shim, a descriptor of this process's own would be taken for its socket."""
    try:
        mode = os.fstat(int(os.environ.get("MFTIKO_CTL_FD") or "3")).st_mode
    except (OSError, ValueError):
        mode = 0
    if not stat.S_ISSOCK(mode):
        sys.exit("mftik.md.run: no control fd. Run it with mftiko-conformance -plane md")


def main(argv: list[str] | None = None) -> None:
    configure_line_buffering()
    check_control_fd()
    args = list(sys.argv if argv is None else argv)
    spec = args[1] if len(args) > 1 else ""
    # Hello and Beat go out before the import, which can take longer than the
    # platform waits for them.
    host = _native._Host(spec.rpartition(":")[2] or "md", resolve_release(None))
    source_class, load_error = None, ""
    try:
        if len(args) != 2:
            raise TypeError("usage: python -m mftik.md.run module:Class")
        source_class = load_source(spec)
    except BaseException as exc:
        write_traceback(exc)
        load_error = format_load_error(spec, exc)
    asyncio.run(_Worker(host, source_class, load_error).serve())


if __name__ == "__main__":
    main()

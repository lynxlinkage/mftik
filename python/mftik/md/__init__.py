"""Write an MD worker: market data of your own, for mftiko strategies (PROTOCOL §13).

A worker is a :class:`Source` run by ``python -m mftik.md.run module:Class``. The
source accepts feeds, dials its venue, and decodes. C4, NATS, SYM, ``conn_epoch``
and ``seq``, the envelope, tapes, books, and ``md.view`` are in Rust.

``mftik.md.v1`` has the event messages a strategy's hooks receive.
"""

from __future__ import annotations

from abc import ABC, abstractmethod

from mftik._mftik import md as _native
from mftik.common.v1 import Side

v1 = _native.v1

BookError = _native.BookError
Crossed = _native.Crossed
Feed = _native.Feed
Init = _native.Init
NoTick = _native.NoTick
NotServed = _native.NotServed
NotSynced = _native.NotSynced
Refused = _native.Refused

__all__ = [
    "BookError",
    "Crossed",
    "Feed",
    "Init",
    "Link",
    "NoTick",
    "NotServed",
    "NotSynced",
    "Refused",
    "Side",
    "Source",
    "v1",
]


class Link(_native._Link):
    """One connection to the venue, and the ``conn_epoch`` that names it.

    Use it on the event loop that called :meth:`Source.connect`. Once ``connect``
    has returned, nothing it sends is published.
    """

    def __init__(self, link: object) -> None:
        # A strategy imports this package too, and does not need asyncio.
        from asyncio import Event

        self._moved = Event()

    async def changed(self) -> None:
        """Wait until :meth:`feeds` may have changed since the last call."""
        await self._moved.wait()
        self._moved.clear()


class Source(ABC):
    """One origin of market data. The worker builds it once, with the session's ``Init``.

    An exception from ``__init__`` ends the worker, and the trader sees its text.
    """

    def __init__(self, init: Init) -> None:
        self.init = init

    @abstractmethod
    def accept(self, feed: Feed) -> None:
        """Return if this source can serve ``feed``, or raise :class:`Refused` with the reason.

        It is asked once, when the feed comes onto the list or its ``exch_ticker``
        changes, and the answer is final for the sessions that asked. Refuse a topic
        the venue does not have, not one that is not connected yet.
        """

    @abstractmethod
    async def connect(self, link: Link) -> None:
        """One connection: dial, call ``link.up()``, serve ``link.feeds()``.

        Return, or raise, when the connection is gone. It is called again with the
        next ``conn_epoch``: at once after a connection that came up, otherwise after
        1 s, doubling up to 30 s. The exception is logged, so its text must not hold
        a credential.
        """

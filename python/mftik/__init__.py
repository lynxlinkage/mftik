"""STS Python SDK. Protocol logic and IO stay in the Rust crates."""

import sys

from mftik._mftik import (
    AlgoNotDeclared,
    BalanceEvent,
    BookUpdate,
    BookView,
    Context,
    ContextError,
    Error,
    Feed,
    FillEvent,
    Info,
    Log,
    Md,
    NoFeed,
    NotInInit,
    Order,
    OrderEvent,
    Origin,
    PositionEvent,
    Poster,
    ReadError,
    ReconEvent,
    RejectedRequest,
    RejectEvent,
    ReplayError,
    ReplayReport,
    Stopping,
    TapeQuery,
    Td,
    UniversalTicker,
    UnknownAccount,
    UnknownUid,
    common,
    log,
    td,
)
from mftik._mftik import md as _md
from mftik._replay import replay
from mftik._version import package_version
from mftik.strategy import Strategy

sys.modules["mftik.common"] = common
sys.modules["mftik.common.v1"] = common.v1
sys.modules["mftik.md.v1"] = _md.v1
# The native module only carries v1 and the classes. The package is python/mftik/md.
sys.modules.pop("mftik.md", None)
sys.modules["mftik.td"] = td
sys.modules["mftik.td.v1"] = td.v1

from . import md, topic  # noqa: E402
from . import volume as volume  # noqa: E402

__all__ = [
    "AlgoNotDeclared",
    "BalanceEvent",
    "BookUpdate",
    "BookView",
    "Context",
    "ContextError",
    "Error",
    "Feed",
    "FillEvent",
    "Info",
    "Log",
    "Md",
    "NoFeed",
    "NotInInit",
    "Order",
    "OrderEvent",
    "Origin",
    "PositionEvent",
    "Poster",
    "ReadError",
    "ReconEvent",
    "RejectEvent",
    "RejectedRequest",
    "ReplayError",
    "ReplayReport",
    "Stopping",
    "Strategy",
    "TapeQuery",
    "Td",
    "UniversalTicker",
    "topic",
    "UnknownAccount",
    "UnknownUid",
    "common",
    "log",
    "md",
    "replay",
    "run",
    "td",
    "volume",
]

__version__ = package_version()


def __getattr__(name: str):
    # ``python -m mftik.run`` imports this package first. Importing ``mftik.run``
    # at package import time would leave it in ``sys.modules`` before that
    # entrypoint executes, so the function is bound on first use.
    if name == "run":
        from mftik.run import run as entry

        # Importing the submodule assigns this name to the module. Put the
        # function back; otherwise the next lookup is the module.
        globals()["run"] = entry
        return entry
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")

"""AgentArk Godot public evaluation API."""
from .roster import resolve_agents
from .errors import ArenaError, ActionRejected, ProtocolError, RuntimeFailure, ActionParseError

__all__ = ["Arena", "AgentView", "ArenaError", "ActionRejected", "ProtocolError", "RuntimeFailure", "ActionParseError", "resolve_agents"]
__version__ = "0.15.0.dev1"


def __getattr__(name):
    # Offline diagnostics remain usable when transport dependencies are missing.
    if name in ("Arena", "AgentView"):
        from .client import Arena, AgentView
        globals().update(Arena=Arena, AgentView=AgentView)
        return globals()[name]
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")

class ArenaError(Exception):
    """Base error."""


class ProtocolError(ArenaError):
    pass


class RuntimeFailure(ArenaError):
    """Worker failed; pending gameplay outcomes may be uncertain. Never retry blindly."""
    def __init__(self, message: str, *, code: str = "runtime_failure",
                 outcome_uncertain: bool = True, diagnostic: dict | None = None):
        self.code, self.outcome_uncertain = code, outcome_uncertain
        self.diagnostic = diagnostic
        super().__init__(message)


class ActionRejected(ArenaError):
    def __init__(self, code: str, message: str = ""):
        self.code = code
        super().__init__(f"{code}: {message}")


class ActionParseError(ArenaError):
    """An attributable model-output error before any environment action ran.

    Providers must use this only after receiving a response, not for uncertain
    transport/provider failures. Raw responses belong in the private archive.
    """
    def __init__(self, code: str = "invalid_model_action", message: str = "", *,
                 phase: str = "client_parse", line: int | None = None,
                 column: int | None = None):
        self.code = str(code)[:100]
        self.message = str(message)[:1000]
        self.phase = phase
        self.line, self.column = line, column
        super().__init__(self.code + (": " + self.message if self.message else ""))

    def as_dict(self) -> dict:
        return {"code": self.code, "phase": self.phase, "message": self.message,
                "line": self.line, "column": self.column, "fact_scope": "submission"}

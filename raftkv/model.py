"""Immutable wire/domain models; malformed commands never reach the log."""
from dataclasses import dataclass
from typing import Literal

MAX_KEY = 1024
MAX_VALUE = 16_384
MAX_ID = 128


@dataclass(frozen=True, slots=True)
class Command:
    op: Literal["get", "put", "delete", "noop"]
    key: str = ""
    value: str | None = None
    request_id: str = ""

    def __post_init__(self):
        if self.op == "noop":
            if (self.key, self.value, self.request_id) != ("", None, ""):
                raise ValueError("invalid no-op")
            return
        if self.op not in ("get", "put", "delete"):
            raise ValueError("invalid operation")
        if not isinstance(self.key, str) or not 0 < len(self.key.encode("utf-8")) <= MAX_KEY:
            raise ValueError("invalid key")
        if not isinstance(self.request_id, str) or not 0 < len(self.request_id.encode("utf-8")) <= MAX_ID:
            raise ValueError("invalid request id")
        if self.op == "put":
            if not isinstance(self.value, str) or len(self.value.encode("utf-8")) > MAX_VALUE:
                raise ValueError("invalid value")
        elif self.value is not None:
            raise ValueError("value only allowed for put")


@dataclass(frozen=True, slots=True)
class Entry:
    term: int
    command: Command

    def __post_init__(self):
        if type(self.term) is not int or self.term < 1 or not isinstance(self.command, Command):
            raise ValueError("invalid log entry")


@dataclass(frozen=True, slots=True)
class Vote:
    term: int
    sender: str
    last_index: int
    last_term: int


@dataclass(frozen=True, slots=True)
class VoteReply:
    term: int
    granted: bool


@dataclass(frozen=True, slots=True)
class Append:
    term: int
    sender: str
    prev_index: int
    prev_term: int
    entries: tuple[Entry, ...]
    leader_commit: int


@dataclass(frozen=True, slots=True)
class AppendReply:
    term: int
    success: bool
    match_index: int = 0
    next_hint: int = 1


@dataclass(frozen=True, slots=True)
class Result:
    ok: bool
    value: str | None = None
    found: bool | None = None
    error: str | None = None


class StateMachine:
    """Apply only in log order. IDs identify logical operations, not attempts."""

    def __init__(self):
        self.values: dict[str, str] = {}
        self.completed: dict[str, tuple[Command, Result]] = {}

    def apply(self, command: Command) -> Result:
        if command.op == "noop":
            return Result(True)
        old = self.completed.get(command.request_id)
        if old is not None:
            return old[1] if old[0] == command else Result(False, error="request_id_conflict")
        if command.op == "get":
            result = Result(True, value=self.values.get(command.key), found=command.key in self.values)
        elif command.op == "put":
            self.values[command.key] = command.value  # validated non-None
            result = Result(True)
        else:
            existed = command.key in self.values
            self.values.pop(command.key, None)
            result = Result(True, found=existed)
        self.completed[command.request_id] = (command, result)
        return result

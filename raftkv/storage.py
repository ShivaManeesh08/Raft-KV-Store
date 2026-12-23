"""Durable Raft state using SQLite transactions (not an external Raft library)."""
from dataclasses import asdict
import json
from pathlib import Path
import sqlite3
from typing import Sequence

from .model import Command, Entry


class StorageError(RuntimeError):
    pass


class Storage:
    def __init__(self, path: str | Path, node_id: str, members: tuple[str, ...]):
        self.path = str(path)
        self.lock: sqlite3.Connection | None = None
        self.db: sqlite3.Connection | None = None
        identity = json.dumps([node_id, sorted(members)], separators=(",", ":"))
        try:
            if self.path != ":memory:":
                Path(self.path).parent.mkdir(parents=True, exist_ok=True)
                # A separate SQLite write lock is held for the process lifetime.
                # A second process opening the same node directory fails fast.
                self.lock = sqlite3.connect(self.path + ".lock.sqlite", timeout=0)
                self.lock.execute("BEGIN EXCLUSIVE")
            self.db = sqlite3.connect(self.path, timeout=0)
            mode = self.db.execute("PRAGMA journal_mode=WAL").fetchone()[0]
            if self.path != ":memory:" and mode.lower() != "wal":
                raise StorageError("WAL unavailable on this storage")
            self.db.execute("PRAGMA synchronous=FULL")
            if self.db.execute("PRAGMA synchronous").fetchone()[0] != 2:
                raise StorageError("SQLite FULL synchronization unavailable")
            self.db.execute("PRAGMA foreign_keys=ON")
            with self.db:
                self.db.execute("""CREATE TABLE IF NOT EXISTS meta (
                    id INTEGER PRIMARY KEY CHECK(id=1), identity TEXT NOT NULL,
                    term INTEGER NOT NULL, vote TEXT, committed INTEGER NOT NULL)""")
                self.db.execute("""CREATE TABLE IF NOT EXISTS entries (
                    idx INTEGER PRIMARY KEY CHECK(idx>0), term INTEGER NOT NULL,
                    command TEXT NOT NULL)""")
                self.db.execute("INSERT OR IGNORE INTO meta VALUES (1,?,0,NULL,0)", (identity,))
                if self.db.execute("SELECT identity FROM meta WHERE id=1").fetchone()[0] != identity:
                    raise StorageError("node or fixed membership does not match durable identity")
            self.load()
        except (sqlite3.Error, ValueError, TypeError, StorageError, OSError) as exc:
            self.close()
            raise StorageError(f"cannot open durable state: {exc}") from exc

    def load(self) -> tuple[int, str | None, int, list[Entry]]:
        assert self.db is not None
        try:
            term, vote, committed = self.db.execute("SELECT term,vote,committed FROM meta WHERE id=1").fetchone()
            if type(term) is not int or term < 0 or type(committed) is not int or committed < 0:
                raise StorageError("invalid term or commit index")
            if vote is not None and not isinstance(vote,str):
                raise StorageError("invalid vote")
            log = []
            for idx, entry_term, raw in self.db.execute("SELECT idx,term,command FROM entries ORDER BY idx"):
                if idx != len(log) + 1 or entry_term > term or (log and entry_term < log[-1].term):
                    raise StorageError("non-contiguous or invalid-term log")
                log.append(Entry(entry_term, Command(**json.loads(raw))))
            if committed > len(log):
                raise StorageError("invalid term or commit index")
            return term, vote, committed, log
        except (sqlite3.Error, ValueError, TypeError) as exc:
            raise StorageError("cannot load durable state") from exc

    def term_vote(self, term: int, vote: str | None) -> None:
        assert self.db is not None
        if type(term) is not int or term < 0 or (vote is not None and not isinstance(vote,str)):
            raise StorageError("invalid term/vote")
        try:
            with self.db:
                old_term, old_vote = self.db.execute("SELECT term,vote FROM meta WHERE id=1").fetchone()
                if term < old_term or (term == old_term and old_vote is not None and vote != old_vote):
                    raise StorageError("term/vote regression")
                self.db.execute("UPDATE meta SET term=?, vote=? WHERE id=1", (term, vote))
        except sqlite3.Error as exc:
            raise StorageError("persist term/vote failed") from exc

    def change_log(self, keep: int, suffix: Sequence[Entry], committed: int) -> None:
        """Atomically truncate above keep, append suffix and persist commit index."""
        assert self.db is not None
        try:
            with self.db:
                old_commit, term = self.db.execute("SELECT committed,term FROM meta WHERE id=1").fetchone()
                last, = self.db.execute("SELECT COALESCE(MAX(idx),0) FROM entries").fetchone()
                if not old_commit <= keep <= last or not old_commit <= committed <= keep + len(suffix):
                    raise StorageError("attempted committed-prefix truncation or invalid commit")
                previous_term = self.db.execute("SELECT term FROM entries WHERE idx=?", (keep,)).fetchone()[0] if keep else 0
                for entry in suffix:
                    if not isinstance(entry,Entry) or not previous_term <= entry.term <= term:
                        raise StorageError("invalid durable suffix term")
                    previous_term = entry.term
                self.db.execute("DELETE FROM entries WHERE idx>?", (keep,))
                self.db.executemany("INSERT INTO entries VALUES (?,?,?)",
                                    ((keep+i, entry.term, json.dumps(asdict(entry.command), ensure_ascii=True))
                                     for i, entry in enumerate(suffix, 1)))
                self.db.execute("UPDATE meta SET committed=? WHERE id=1", (committed,))
        except sqlite3.Error as exc:
            raise StorageError("persist log/commit failed") from exc

    def close(self) -> None:
        if self.db is not None:
            self.db.close()
            self.db = None
        if self.lock is not None:
            self.lock.close()
            self.lock = None

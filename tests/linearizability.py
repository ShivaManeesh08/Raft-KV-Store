"""Small exhaustive oracle for completed, one-key histories.

This is independent of Raft/log implementation. Each operation is allowed at any
point between invocation and response, respecting real-time precedence. It does
not model timed-out operations; callers must give it a complete successful history.
Use short histories; worst-case exploration is exponential.
"""
from dataclasses import dataclass
from functools import lru_cache


@dataclass(frozen=True)
class Operation:
    op: str
    arg: str | None
    invoked: int
    returned: int
    observed_value: str | None = None
    observed_found: bool | None = None


def witness(history: list[Operation], initial: str | None = None) -> list[int] | None:
    if len(history)>16:
        raise ValueError("oracle is bounded to 16 completed operations")
    if any(o.invoked>o.returned or o.op not in ("get","put","delete") for o in history):
        raise ValueError("invalid completed history")
    prerequisites = [
        sum(1<<j for j,p in enumerate(history) if j!=i and p.returned<o.invoked)
        for i,o in enumerate(history)
    ]
    full=(1<<len(history))-1

    @lru_cache(None)
    def solve(mask, value):
        if mask==full:
            return ()
        for i,o in enumerate(history):
            bit=1<<i
            if mask&bit or prerequisites[i]&~mask:
                continue
            next_value=value
            if o.op=="get":
                if o.observed_found!=(value is not None) or o.observed_value!=value:
                    continue
            elif o.op=="delete":
                if o.observed_found!=(value is not None):
                    continue
                next_value=None
            else:
                next_value=o.arg
            tail=solve(mask|bit,next_value)
            if tail is not None:
                return (i,*tail)
        return None

    result=solve(0,initial)
    return None if result is None else list(result)

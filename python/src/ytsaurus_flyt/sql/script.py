"""Splitting of a Flink SQL script into statements and what kind each of them is. No PyFlink is needed."""

from __future__ import annotations

import re
from enum import Enum
from typing import Dict, List, Optional, Sequence, Tuple

RUNTIME_MODE_KEY = "execution.runtime-mode"


class StatementKind(str, Enum):
    """Returned by :func:`classify`; a ``str`` so that it goes into the JSON events as its value."""

    SET = "set"
    QUERY = "query"
    SHOW = "show"
    # everything Flink executes as it is
    OTHER = "other"


# EXECUTE, EXPLAIN and COMPILE PLAN ... FOR take a statement set.
_STATEMENT_SET_HEAD = re.compile(r"^\s*((?:EXECUTE|EXPLAIN|COMPILE)\b[^;]*?)\bSTATEMENT\s+SET\s+BEGIN\b", re.I)
_STATEMENT_SET_END = re.compile(r"^\s*END\s*$", re.I)


def split_statements(text: str) -> List[str]:
    """Split a script on ``;`` tokens (sqlparse lexer); comments are dropped, hints are kept.

    ``EXECUTE STATEMENT SET BEGIN ...; ...; END`` is returned as one statement.
    """
    from sqlparse import lexer, tokens

    pieces: List[str] = []
    buf: List[str] = []
    for ttype, value in lexer.tokenize(text):
        if ttype in tokens.Comment and not value.startswith("/*+"):
            buf.append("\n")
        elif ttype is tokens.Punctuation and value == ";":
            pieces.append("".join(buf))
            buf = []
        else:
            buf.append(value)
    pieces.append("".join(buf))
    return _merge_statement_sets([p.strip() for p in pieces if p.strip()])


def _merge_statement_sets(pieces: Sequence[str]) -> List[str]:
    out: List[str] = []
    block: Optional[List[str]] = None
    prefix = ""
    for piece in pieces:
        if block is None:
            head = _STATEMENT_SET_HEAD.match(piece)
            if head:
                prefix = head.group(1).strip()
                first = piece[head.end() :].strip()
                block = [first] if first else []
            else:
                out.append(piece)
        elif _STATEMENT_SET_END.match(piece):
            out.append(f"{prefix} STATEMENT SET BEGIN\n" + ";\n".join(block) + ";\nEND")
            block = None
        else:
            block.append(piece)
    if block is not None:
        raise ValueError("STATEMENT SET is not closed with END")
    return out


def head_words(stmt: str, count: int = 3) -> List[str]:
    return [w.upper() for w in re.findall(r"[A-Za-z_]+", stmt)[:count]]


def classify(stmt: str) -> StatementKind:
    """Coarse statement kind: decides how the runner executes it."""
    words = head_words(stmt)
    first = words[0] if words else ""
    if first in ("SET", "RESET"):
        return StatementKind.SET
    if first in ("SELECT", "WITH", "VALUES") or stmt.lstrip().startswith("("):
        return StatementKind.QUERY
    if first in ("SHOW", "DESCRIBE", "DESC", "EXPLAIN", "CALL"):
        return StatementKind.SHOW
    return StatementKind.OTHER


def _unquote(s: str) -> str:
    s = s.strip()
    if len(s) >= 2 and s[0] == s[-1] and s[0] in ("'", '"', "`"):
        inner = s[1:-1]
        return inner.replace("''", "'") if s[0] == "'" else inner
    return s


def parse_set(stmt: str) -> Optional[Tuple[str, Optional[str]]]:
    """``SET 'k' = 'v'`` -> ``(k, v)``; ``RESET 'k'`` -> ``(k, None)``; bare ``SET``/``RESET`` -> ``None``."""
    m = re.match(r"^\s*(SET|RESET)\b(.*)$", stmt, re.I | re.S)
    if not m:
        raise ValueError(f"Not a SET/RESET statement: {stmt!r}")
    body = m.group(2).strip()
    if not body:
        return None
    if m.group(1).upper() == "RESET":
        return _unquote(body), None
    if "=" not in body:
        raise ValueError(f"SET expects key = value, got: {stmt!r}")
    key, value = body.split("=", 1)
    return _unquote(key), _unquote(value)


def leading_settings(statements: Sequence[str]) -> Tuple[Dict[str, str], List[str]]:
    """Collect the SET/RESET statements that precede the first other statement.

    Returns the collected settings and the remaining statements. Later SETs are applied at runtime.
    """
    settings: Dict[str, str] = {}
    for idx, stmt in enumerate(statements):
        if classify(stmt) != StatementKind.SET:
            return settings, list(statements[idx:])
        parsed = parse_set(stmt)
        if parsed is None:
            if head_words(stmt, 1) == ["RESET"]:
                settings.clear()
            continue
        key, value = parsed
        if value is None:
            settings.pop(key, None)
        else:
            settings[key] = value
    return settings, []


def resolve_mode(settings: Dict[str, str], context_mode: str = "") -> str:
    """``batch`` or ``streaming``: the script's leading SET wins over the job's Flink configuration."""
    value = settings.get(RUNTIME_MODE_KEY) or context_mode or ""
    return "batch" if value.strip().lower() == "batch" else "streaming"

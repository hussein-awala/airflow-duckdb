"""DuckDB CLI script construction, independent of Airflow and Kubernetes."""

from __future__ import annotations

import re
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Iterator

XCOM_PATH = "/airflow/xcom/return.json"


def literal(value: str) -> str:
    """Quote a string value as a DuckDB SQL literal."""
    return "'" + value.replace("'", "''") + "'"


# Scan only SQL boundaries. Formatting the script would alter dollar-quoted data.
_TOKEN = re.compile(r"--[^\r\n]*|/\*|[eE]'|'|\"|\$(?:[a-zA-Z_]\w*)?\$|[a-zA-Z_][\w$]*|\S")
_BLOCK = re.compile(r"/\*|\*/")
_RESULT_KEYWORDS = {"SELECT", "FROM", "VALUES"}


def _tokens(query: str) -> Iterator[tuple[int, int, str]]:
    """Yield the offsets and text of tokens outside comments and quoted values."""
    pos = 0
    while match := _TOKEN.search(query, pos):
        token = match[0]
        pos = match.end()
        if token.startswith("--"):
            continue
        if token == "/*":
            depth = 1
            for marker in _BLOCK.finditer(query, pos):
                depth += 1 if marker[0] == "/*" else -1
                if not depth:
                    pos = marker.end()
                    break
            else:
                raise ValueError("Unterminated SQL block comment")
            continue
        if token in {"'", '"', "E'", "e'"}:
            quote = token[-1]
            while pos < len(query):
                if query[pos] == quote:
                    if not query.startswith(quote * 2, pos):
                        pos += 1
                        break
                    pos += 2
                elif len(token) == 2 and query[pos] == "\\":
                    pos += 2
                else:
                    pos += 1
            else:
                raise ValueError("Unterminated SQL quote")
        elif token.startswith("$") and len(token) > 1:
            end = query.find(token, pos)
            if end < 0:
                raise ValueError("Unterminated dollar-quoted SQL string")
            pos = end + len(token)
        yield match.start(), pos, token


def _last_statement(query: str) -> tuple[int, int, str]:
    """Locate the last nonempty statement and its top-level command after any CTEs."""
    start = end = depth = 0
    command = ""
    boundary = True
    for offset, stop, token in _tokens(query):
        if token == ";":
            boundary = True
            continue
        if boundary:
            start, depth, command = offset, 0, token.upper()
            boundary = False
        elif (
            command == "WITH"
            and depth == 0
            and token.upper() in (_RESULT_KEYWORDS | {"DELETE", "UPDATE", "INSERT", "MERGE"})
        ):
            command = token.upper()
        depth += (token == "(") - (token == ")")
        end = stop
    if not end:
        raise ValueError("query must contain at least one SQL statement")
    return start, end, command


def prepare_query(
    query: str, *, push: bool, xcom_limit: int | None = None, max_xcom_bytes: int | None = None
) -> str:
    """Keep setup statements and export only the last result set to the sidecar."""
    if not isinstance(query, str):
        raise ValueError("query must render to a SQL string")
    if not push:
        if not any(token != ";" for _, _, token in _tokens(query)):
            raise ValueError("query must contain at least one SQL statement")
        return query

    start, end, command = _last_statement(query)
    if command not in _RESULT_KEYWORDS:
        raise ValueError("do_xcom_push requires a final SELECT, WITH ... SELECT, FROM or VALUES query")
    result = query[start:end]
    if xcom_limit is not None:
        if type(xcom_limit) is not int or xcom_limit < 1:
            raise ValueError("xcom_limit must be a positive integer")
        result = f"SELECT * FROM ({result}) LIMIT {xcom_limit}"
    target = XCOM_PATH if max_xcom_bytes is None else XCOM_PATH + ".pending"
    script = f"{query[:start]}COPY ({result}) TO {literal(target)} (FORMAT JSON, ARRAY true);"
    if max_xcom_bytes is None:
        return script
    if type(max_xcom_bytes) is not int or max_xcom_bytes < 1:
        raise ValueError("max_xcom_bytes must be a positive integer or None")
    # Check metadata before loading the payload. The sidecar only sees the final
    # path after the check passes. The original query runs exactly once.
    source = f"read_blob({literal(target)})"
    return (
        f"{script}\nSELECT CASE WHEN size > {max_xcom_bytes} "
        f"THEN error('Result exceeds max_xcom_bytes') END FROM {source};\n"
        f"COPY (SELECT content FROM {source}) TO {literal(XCOM_PATH)} (FORMAT BLOB);"
    )


def cli_arguments(
    sql: str,
    *,
    database: str | None,
    read_only: bool,
    threads: int | None,
    memory_limit: str | None,
    temp_directory: str | None,
) -> list[str]:
    """Build distinct argv entries for the DuckDB CLI without a shell."""
    arguments = []
    if read_only:
        if not database or database == ":memory:":
            raise ValueError("read_only requires a database file")
        arguments.append("-readonly")
    if database is not None:
        if not database.strip() or database.startswith("-"):
            raise ValueError("database must be a path, not a CLI option")
        arguments.append(database)
    settings = []
    if threads is not None:
        if type(threads) is not int or threads < 1:
            raise ValueError("threads must be a positive integer")
        settings.append(f"SET threads = {threads};")
    if memory_limit is not None:
        settings.append(f"SET memory_limit = {literal(memory_limit)};")
    if temp_directory is not None:
        settings.append(f"SET temp_directory = {literal(temp_directory)};")
    # Kubelet expands $(NAME) and collapses $$ even without a shell. Escape once
    # at the pod boundary so that dollar-quoted SQL and file paths survive intact.
    arguments.extend(["-s", "\n".join([*settings, sql])])
    return [arg.replace("$", "$$") for arg in arguments]

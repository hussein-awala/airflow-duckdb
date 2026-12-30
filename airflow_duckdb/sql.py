"""DuckDB CLI script construction, independent of Airflow and Kubernetes."""

from __future__ import annotations

import sqlparse

XCOM_PATH = "/airflow/xcom/return.json"


def literal(value: str) -> str:
    """Quote a string value as a DuckDB SQL literal."""
    return "'" + value.replace("'", "''") + "'"


def prepare_query(query: str, *, push: bool, xcom_limit: int | None = None) -> str:
    """Keep setup statements and export only the last result set to the sidecar."""
    if not isinstance(query, str):
        raise ValueError("query must render to a SQL string")
    statements = [
        sql.rstrip(";").strip()
        for sql in sqlparse.split(sqlparse.format(query, strip_comments=True))
        if sql.strip("; \t\r\n")
    ]
    if not statements:
        raise ValueError("query must contain at least one SQL statement")
    if not push:
        return query

    result = statements.pop()
    statement = sqlparse.parse(result)[0]
    if statement.get_type() != "SELECT" and next(statement.flatten()).normalized.upper() not in {
        "FROM",
        "VALUES",
    }:
        raise ValueError("do_xcom_push requires a final SELECT, WITH ... SELECT, FROM or VALUES query")
    if xcom_limit is not None:
        if type(xcom_limit) is not int or xcom_limit < 1:
            raise ValueError("xcom_limit must be a positive integer")
        result = f"SELECT * FROM ({result}) LIMIT {xcom_limit}"
    statements.append(f"COPY ({result}) TO {literal(XCOM_PATH)} (FORMAT JSON, ARRAY true)")
    return ";\n".join(statements) + ";"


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
    return [*arguments, "-s", "\n".join([*settings, sql])]

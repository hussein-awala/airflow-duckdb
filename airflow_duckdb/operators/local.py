"""DuckDB execution inside the Airflow worker."""

from __future__ import annotations

from typing import Any

from airflow.sdk import BaseOperator


class DuckDBOperator(BaseOperator):
    """Run trusted SQL in a fresh DuckDB connection on the worker.

    Bind positional or named parameters to the final statement with DuckDB's
    native driver. Enable do_xcom_push to return a small list of row dictionaries.
    """

    template_fields = ("query", "database", "parameters", "config")
    # Airflow applies template_ext recursively, including to bound data values.
    template_ext = ()
    template_fields_renderers = {"query": "sql", "parameters": "json", "config": "json"}

    def __init__(
        self,
        *,
        query: str,
        database: str = ":memory:",
        read_only: bool = False,
        transactional: bool = False,
        parameters: dict[str, Any] | list[Any] | tuple[Any, ...] | None = None,
        config: dict[str, Any] | None = None,
        do_xcom_push: bool = False,
        max_xcom_rows: int = 1000,
        **kwargs,
    ):
        super().__init__(do_xcom_push=do_xcom_push, **kwargs)
        self.query = query
        self.database = database
        self.read_only = read_only
        self.transactional = transactional
        self._connection = None
        self.parameters = parameters
        self.config = config
        self.max_xcom_rows = max_xcom_rows

    def render_template(self, content, context, jinja_env=None, seen_oids=None):
        """Load SQL files only for the query, even if a parameter looks like a path."""
        if content is self.query and isinstance(content, str) and content.endswith((".sql", ".sql.j2")):
            env = jinja_env or self.get_template_env()
            return self._render(env.get_template(content), context)
        return super().render_template(content, context, jinja_env, seen_oids)

    def on_kill(self):
        """Interrupt an active DuckDB query on task cancellation."""
        if self._connection is not None:
            self._connection.interrupt()

    def execute(self, context) -> list[dict[str, Any]] | None:
        try:
            import duckdb
        except ModuleNotFoundError as exc:
            if exc.name != "duckdb":
                raise
            raise ModuleNotFoundError("Install airflow-duckdb[local] on the worker") from exc

        if type(self.max_xcom_rows) is not int or self.max_xcom_rows < 1:
            raise ValueError("max_xcom_rows must be a positive integer")
        if not isinstance(self.query, str) or not self.query.strip():
            raise ValueError("query must render to a non-empty SQL string")
        with duckdb.connect(self.database, read_only=self.read_only, config=self.config or {}) as conn:
            statements = conn.extract_statements(self.query)
            if not statements:
                raise ValueError("query must contain at least one SQL statement")
            if self.transactional:
                if any(stmt.type == duckdb.StatementType.TRANSACTION for stmt in statements):
                    raise ValueError("Remove explicit transaction statements when transactional=True")
                conn.begin()
            # Closing the connection rolls back an uncommitted transaction, including
            # when result validation fails after an otherwise successful script.
            self._connection = conn
            try:
                conn.execute(self.query, self.parameters)
                result = self._fetch_result(conn) if self.do_xcom_push else None
                if self.transactional:
                    conn.commit()
                return result
            finally:
                self._connection = None

    def _fetch_result(self, conn) -> list[dict[str, Any]]:
        columns = [column[0] for column in conn.description]
        if len(set(columns)) != len(columns):
            raise ValueError("Use unique column aliases for XCom results")
        rows = conn.fetchmany(self.max_xcom_rows + 1)
        if len(rows) > self.max_xcom_rows:
            raise ValueError("Result exceeds max_xcom_rows. Use LIMIT or COPY the result to a file.")
        return [dict(zip(columns, row, strict=True)) for row in rows]

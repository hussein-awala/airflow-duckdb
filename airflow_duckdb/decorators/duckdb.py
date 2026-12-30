"""TaskFlow SQL functions for Airflow workers."""

from __future__ import annotations

from airflow.sdk.bases.decorator import DecoratedOperator, task_decorator_factory

from airflow_duckdb.operators.local import DuckDBOperator

try:
    from airflow.sdk.bases.decorator import determine_kwargs
except ImportError:  # Airflow 3.0
    from airflow.utils.operator_helpers import determine_kwargs


class _DuckDBDecoratedOperator(DecoratedOperator, DuckDBOperator):
    custom_operator_name = "@task.duckdb"
    template_fields = (*DecoratedOperator.template_fields, *DuckDBOperator.template_fields)
    template_fields_renderers = {
        **DecoratedOperator.template_fields_renderers,
        **DuckDBOperator.template_fields_renderers,
    }

    def __init__(self, *, python_callable, op_args=None, op_kwargs=None, **kwargs):
        kwargs.setdefault("do_xcom_push", True)
        super().__init__(
            python_callable=python_callable, op_args=op_args, op_kwargs=op_kwargs, query="", **kwargs
        )

    def execute(self, context):
        kwargs = determine_kwargs(self.python_callable, self.op_args, {**context, **self.op_kwargs})
        statement = self.python_callable(*self.op_args, **kwargs)
        if not isinstance(statement, str) or not statement.strip():
            raise TypeError("@task.duckdb must return a non-empty SQL string or SQL file name")
        self.query = statement
        self.query = self.render_template(self.query, context)
        # Rows are always dictionaries, never Asset objects. Airflow 3.0's
        # DecoratedOperator output handler expects the removed xcom_push method.
        return DuckDBOperator.execute(self, context=context)


def duckdb_task(python_callable=None, **kwargs):
    """Run the SQL returned by a Python function and expose its rows through XCom."""
    return task_decorator_factory(
        python_callable=python_callable, decorated_operator_class=_DuckDBDecoratedOperator, **kwargs
    )

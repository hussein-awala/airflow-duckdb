from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from airflow.sdk import BaseOperator as _TemplateBase
else:
    _TemplateBase = object


class SQLTemplateMixin(_TemplateBase):
    """Keep SQL file resolution separate from ordinary Airflow template values."""

    query: str | None

    def render_template(self, content, context, jinja_env=None, seen_oids=None):
        """Load SQL files only for the query, even if a parameter looks like a path."""
        if content is self.query and isinstance(content, str) and content.endswith((".sql", ".sql.j2")):
            env = jinja_env or self.get_template_env()
            return self._render(env.get_template(content), context)
        return super().render_template(content, context, jinja_env, seen_oids)

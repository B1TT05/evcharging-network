from __future__ import annotations

from alembic import context

from evcharging.db.engine import make_engine
from evcharging.db.models import Base

config = context.config
target_metadata = Base.metadata


def run_migrations_online() -> None:
    url = str(config.attributes.get("url") or config.get_main_option("sqlalchemy.url"))
    engine = make_engine(url)
    with engine.connect() as connection:
        context.configure(
            connection=connection,
            target_metadata=target_metadata,
            render_as_batch=connection.dialect.name == "sqlite",
            compare_type=True,
        )
        with context.begin_transaction():
            context.run_migrations()
    engine.dispose()


run_migrations_online()

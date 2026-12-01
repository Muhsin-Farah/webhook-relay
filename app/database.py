from psycopg.rows import dict_row
from psycopg_pool import AsyncConnectionPool

from app.config import settings


def create_pool() -> AsyncConnectionPool:
    """Create a configured async PostgreSQL connection pool."""
    return AsyncConnectionPool(
        conninfo=settings.database_url,
        min_size=settings.db_pool_min_size,
        max_size=settings.db_pool_max_size,
        kwargs={"row_factory": dict_row},
        open=False,
    )

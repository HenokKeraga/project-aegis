import os
from contextlib import contextmanager
from psycopg_pool import ConnectionPool

# Database configuration string pointing to our custom host port mapping
DB_CONN_STRING = "postgresql://aegis_admin:production_hardened_secret_pass@localhost:5433/aegis_enterprise"

print("[PLATFORM LEVERAGE] Initializing Thread-Safe Enterprise Database Connection Pool...")

# Configure a resilient pooling matrix to shield our storage instance from connection exhaustion cascades
pool = ConnectionPool(
    conninfo=DB_CONN_STRING,
    min_size=2,
    max_size=10,
    max_idle=30,
    open=True
)

@contextmanager
def get_pooled_connection():
    """Provides an isolated transactional database connection context manager."""
    with pool.connection() as conn:
        yield conn
import os

import psycopg

# Docker Compose sets DATABASE_URL; the default is the local dev instance (see README).
DSN = os.environ.get("DATABASE_URL", "postgresql://postgres@localhost:5433/postgres")


def connect(**kw):
    return psycopg.connect(DSN, **kw)

"""Write finished windows to PostgreSQL."""

from contextlib import closing

import psycopg2
from psycopg2.extras import execute_values

UPSERT = """
INSERT INTO edit_counts (window_start, wiki, is_bot, edits, bytes_changed) VALUES %s
ON CONFLICT (window_start, wiki, is_bot) DO UPDATE SET
    edits = EXCLUDED.edits, bytes_changed = EXCLUDED.bytes_changed, updated_at = now()
"""


def write_counts(batch, batch_id: int) -> None:
    """Upsert, because Spark may replay a batch after a crash."""
    rows = [tuple(row) for row in batch.collect()]  # a few hundred rows per minute
    if rows:
        # Connection settings come from the standard PG* environment variables.
        with closing(psycopg2.connect("")) as conn, conn, conn.cursor() as cur:
            execute_values(cur, UPSERT, rows, page_size=1000)
        print(f"Batch {batch_id}: wrote {len(rows)} counts", flush=True)

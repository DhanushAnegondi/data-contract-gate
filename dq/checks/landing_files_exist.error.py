import os
from pathlib import Path


def check(conn):
    root = Path(os.environ.get("LANDING_DIR", "."))
    rows = conn.execute("select file_id, path from landing_file order by file_id").fetchall()
    return [
        {"rule_id": "landing_file_missing", "file_id": file_id, "path": path}
        for file_id, path in rows
        if not (root / path).is_file()
    ]

import json
import sqlite3
import time
import uuid


class TaskQueue:
    def __init__(self, db_path: str = "tasks.db"):
        self.db_path = db_path
        self._init_db()

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self.db_path, timeout=10.0)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode=WAL;")
        conn.execute("PRAGMA synchronous=NORMAL;")
        return conn

    def _init_db(self) -> None:
        with self._connect() as conn:
            conn.execute("""
                CREATE TABLE IF NOT EXISTS jobs (
                    id TEXT PRIMARY KEY,
                    task_name TEXT NOT NULL,
                    payload TEXT NOT NULL,
                    status TEXT NOT NULL DEFAULT 'PENDING',
                    attempts INTEGER NOT NULL DEFAULT 0,
                    max_retries INTEGER NOT NULL DEFAULT 3,
                    created_at REAL NOT NULL,
                    updated_at REAL NOT NULL
                )
            """)

    def enqueue(self, task_name: str, payload: dict, max_retries: int = 3) -> str:
        job_id = str(uuid.uuid4())
        now = time.time()
        with self._connect() as conn:
            conn.execute(
                """
                INSERT INTO jobs (id, task_name, payload, status, max_retries, created_at, updated_at)
                VALUES (?, ?, ?, 'PENDING', ?, ?, ?)
                """,
                (job_id, task_name, json.dumps(payload), max_retries, now, now),
            )
        return job_id


if __name__ == "__main__":
    q = TaskQueue()
    jid = q.enqueue("send_welcome_email", {"user_id": 101, "email": "test@example.com"})
    print(f"Enqueued job: {jid}")

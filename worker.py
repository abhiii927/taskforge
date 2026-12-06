import os
import time
from typing import Callable
from queue_db import TaskQueue

TASK_REGISTRY: dict[str, Callable] = {}


def task(name: str):
    """Register a function as an executable background task."""
    def wrapper(fn: Callable):
        TASK_REGISTRY[name] = fn
        return fn
    return wrapper


@task("send_welcome_email")
def handle_welcome_email(payload: dict) -> None:
    print(f"  -> Sending welcome email to {payload.get('email')}...")
    time.sleep(1.5)
    print(f"  -> Email sent to user {payload.get('user_id')}!")


def run_worker(poll_interval: float = 0.5) -> None:
    worker_id = f"worker-{os.getpid()}"
    queue = TaskQueue()
    print(f"[{worker_id}] Started and waiting for jobs...")

    try:
        while True:
            recovered = queue.requeue_stale_jobs(timeout_seconds=10.0)
            if recovered:
                print(f"[{worker_id}] Re-queued {recovered} stale job(s)")
            job = queue.claim_job(worker_id)
            if not job:
                time.sleep(poll_interval)
                continue

            job_id = job["id"]
            task_name = job["task_name"]
            print(f"[{worker_id}] Claimed job {job_id[:8]} ({task_name})")

            handler = TASK_REGISTRY.get(task_name)
            if not handler:
                print(f"[{worker_id}] Unknown task '{task_name}', marking FAILED")
                queue.fail_job(job_id)
                continue

            try:
                handler(job["payload"])
                queue.complete_job(job_id)
                print(f"[{worker_id}] Completed job {job_id[:8]}")
            except Exception as exc:
                print(f"[{worker_id}] Error on job {job_id[:8]}: {exc}")
                queue.fail_job(job_id)
    except KeyboardInterrupt:
        print(f"\n[{worker_id}] Shutting down gracefully.")


if __name__ == "__main__":
    run_worker()

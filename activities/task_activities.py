import time

from temporalio import activity


@activity.defn
def post_task_to_user_app(payload: dict) -> str:
    """Activity A: POST the task to the user's app so it runs on their infra.

    This is the activity whose global in-flight count we cap at N. Replace the
    body with a real HTTP POST (use a sync client like httpx.Client here, since
    this is a sync activity running on the Worker's ThreadPoolExecutor).

    IMPORTANT: bound how long this can hold a concurrency slot. Give the
    activity a schedule_to_close_timeout at call time (see task.py) so total
    wall-clock time — including retries — is capped. The pool's lease TTL is
    derived from that bound.
    """
    task_id = payload.get("task_id")
    activity.logger.info(f"[A] POST task {task_id} to user app")
    time.sleep(2)  # simulate the remote call
    activity.logger.info(f"[A] task {task_id} accepted by user app")
    return f"accepted:{task_id}"


@activity.defn
def notify_feed(payload: dict) -> None:
    """Activity B: optional notification to a feed when the task completes.

    Not gated by the concurrency limit — only Activity A is.
    """
    task_id = payload.get("task_id")
    activity.logger.info(f"[B] notifying feed for task {task_id}")
    time.sleep(0.5)

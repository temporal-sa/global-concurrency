"""Task workflow: one execution per produced workqueue task.

It acquires a slot from its queue's ResourcePoolWorkflow, runs Activity A under
that slot, releases the slot, then optionally runs Activity B. Because the slot
is held only around Activity A, the pool's cap applies precisely to Activity A's
global in-flight count.
"""

import asyncio
from dataclasses import dataclass
from datetime import timedelta

from temporalio import workflow

with workflow.unsafe.imports_passed_through():
    from activities.task_activities import post_task_to_user_app, notify_feed
    # Imported for the signal-method references and the pool-id helper.
    from workflows.resource_pool import ResourcePoolWorkflow, pool_workflow_id


@dataclass
class TaskInput:
    queue: str            # which user queue this task belongs to
    payload: dict         # data for Activity A (the POST body, etc.)
    notify: bool = True   # whether to run Activity B afterwards


@workflow.defn
class TaskWorkflow:
    def __init__(self) -> None:
        self._granted = False
        self._request_id = ""

    @workflow.signal
    def slot_granted(self, request_id: str) -> None:
        # Confirm it matches the slot we asked for, then proceed.
        if request_id == self._request_id:
            self._granted = True

    @workflow.run
    async def run(self, params: TaskInput) -> str:
        self._request_id = str(workflow.uuid4())
        my_id = workflow.info().workflow_id
        pool = workflow.get_external_workflow_handle(pool_workflow_id(params.queue))

        # --- Acquire a slot ---
        await pool.signal(
            ResourcePoolWorkflow.request_slot,
            args=[my_id, self._request_id],
        )

        result: str
        try:
            # Block until the pool grants our slot.
            await workflow.wait_condition(lambda: self._granted)

            # --- Run Activity A while holding the slot ---
            # schedule_to_close_timeout bounds total time (incl. retries), which
            # is what the pool's lease TTL must stay above.
            result = await workflow.execute_activity(
                post_task_to_user_app,
                params.payload,
                start_to_close_timeout=timedelta(minutes=5),
                schedule_to_close_timeout=timedelta(minutes=8),
            )
        finally:
            # --- Release the slot, always ---
            # asyncio.shield ensures the release signal still goes out even if
            # the workflow is cancelled mid-flight. If it somehow doesn't, the
            # pool's lease TTL reclaims the slot as a backstop.
            await asyncio.shield(
                pool.signal(
                    ResourcePoolWorkflow.release_slot,
                    args=[self._request_id],
                )
            )

        # --- Optional Activity B (not gated by the concurrency limit) ---
        if params.notify:
            await workflow.execute_activity(
                notify_feed,
                params.payload,
                start_to_close_timeout=timedelta(seconds=30),
            )

        return result

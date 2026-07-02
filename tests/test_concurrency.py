"""Tests for the resource-pool concurrency guarantee.

Two tests, each using the environment that fits it:

  test_concurrency_cap_never_exceeded  (real-time local server)
      Runs many task workflows through a pool with a small N. A mock Activity A
      records how many copies are executing simultaneously and the peak seen.
      Asserts the peak never exceeds N. This is the core "the cap holds" proof,
      and it needs real concurrency, so it uses start_local() rather than
      time-skipping (with time-skipping the mock activities wouldn't overlap in
      a way that measures true simultaneity).

  test_expired_lease_is_reclaimed  (time-skipping server)
      A helper workflow acquires the only slot and never releases it (simulating
      a task that crashed mid-hold). A second task then waits. Time is fast-
      forwarded past the lease TTL; the pool must reclaim the leaked slot and
      grant it to the waiter. This is exactly what time-skipping is for: firing
      a 10-minute durable timer instantly.

Run from the resource_pool_app directory:
    uv pytest

(First run downloads the local + time-skipping test servers, so it needs
network access.)
"""

import asyncio
import uuid

from temporalio import activity, workflow
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Worker, UnsandboxedWorkflowRunner

from workflows.resource_pool import (
    ResourcePoolWorkflow,
    PoolInput,
    pool_workflow_id,
)
from workflows.task import TaskWorkflow, TaskInput


# Acquires the single slot and holds it forever without releasing — stands in
# for a task workflow that crashed mid-hold. Defined at module scope because
# Temporal requires workflow classes to be globally referenceable by name
# (@workflow.run cannot be on a local class).
@workflow.defn
class SlotHogWorkflow:
    def __init__(self) -> None:
        self._granted = False
        self._rid = ""

    @workflow.signal
    def slot_granted(self, request_id: str) -> None:
        if request_id == self._rid:
            self._granted = True

    @workflow.run
    async def run(self, q: str) -> None:
        self._rid = str(workflow.uuid4())
        pool = workflow.get_external_workflow_handle(pool_workflow_id(q))
        await pool.signal(
            ResourcePoolWorkflow.request_slot,
            args=[workflow.info().workflow_id, self._rid],
        )
        await workflow.wait_condition(lambda: self._granted)
        await workflow.wait_condition(lambda: False)  # hold the slot forever


async def test_concurrency_cap_never_exceeded():
    N = 3
    NUM_TASKS = 12
    queue = "test-queue"

    # Tracks live/peak concurrent Activity A executions. Safe without locks:
    # async activities share one event loop, and the only await is the sleep.
    counter = {"live": 0, "peak": 0}

    @activity.defn(name="post_task_to_user_app")
    async def mock_post_task(payload: dict) -> str:
        counter["live"] += 1
        counter["peak"] = max(counter["peak"], counter["live"])
        try:
            # Hold the slot well past the signal round-trip latency so multiple
            # grants are genuinely in flight at once; too short and the pool's
            # grant/run/release cycles serialize and no overlap is observed.
            await asyncio.sleep(0.5)
        finally:
            counter["live"] -= 1
        return f"ok:{payload.get('task_id')}"

    task_queue = str(uuid.uuid4())
    async with await WorkflowEnvironment.start_local() as env:
        async with Worker(
            env.client,
            task_queue=task_queue,
            workflows=[ResourcePoolWorkflow, TaskWorkflow],
            activities=[mock_post_task],
            workflow_runner=UnsandboxedWorkflowRunner(),
        ):
            # Start the queue's pool.
            await env.client.start_workflow(
                ResourcePoolWorkflow.run,
                PoolInput(max_concurrency=N),
                id=pool_workflow_id(queue),
                task_queue=task_queue,
            )

            # Produce tasks; each is an independent workflow execution.
            handles = []
            for i in range(NUM_TASKS):
                h = await env.client.start_workflow(
                    TaskWorkflow.run,
                    TaskInput(queue=queue, payload={"task_id": i}, notify=False),
                    id=f"task-{i}-{uuid.uuid4()}",
                    task_queue=task_queue,
                )
                handles.append(h)

            results = await asyncio.gather(*(h.result() for h in handles))

    assert len(results) == NUM_TASKS
    # The invariant: Activity A concurrency never exceeded the configured cap.
    assert counter["peak"] <= N, f"cap violated: peak={counter['peak']} > N={N}"
    # Sanity: the test actually exercised concurrency (a broken pool that
    # serialized everything would trivially satisfy peak <= N with peak == 1).
    assert counter["peak"] > 1, f"no real concurrency observed (peak={counter['peak']})"


async def test_expired_lease_is_reclaimed():
    queue = "leak-test-queue"

    # Activity A is instant here — once the surviving task is granted its slot
    # it finishes immediately.
    @activity.defn(name="post_task_to_user_app")
    async def mock_post_task(payload: dict) -> str:
        return "ok"

    task_queue = str(uuid.uuid4())
    async with await WorkflowEnvironment.start_time_skipping() as env:
        async with Worker(
            env.client,
            task_queue=task_queue,
            workflows=[ResourcePoolWorkflow, TaskWorkflow, SlotHogWorkflow],
            activities=[mock_post_task],
            workflow_runner=UnsandboxedWorkflowRunner(),
        ):
            # Pool with room for exactly one in-flight Activity A.
            pool = await env.client.start_workflow(
                ResourcePoolWorkflow.run,
                PoolInput(max_concurrency=1),
                id=pool_workflow_id(queue),
                task_queue=task_queue,
            )

            # Hog grabs the only slot and never gives it back.
            await env.client.start_workflow(
                SlotHogWorkflow.run,
                queue,
                id=f"hog-{uuid.uuid4()}",
                task_queue=task_queue,
            )

            # Wait until the pool reports the slot as taken.
            for _ in range(100):
                status = await pool.query(ResourcePoolWorkflow.status)
                if status["in_use"] == 1:
                    break
                await asyncio.sleep(0.05)
            assert status["in_use"] == 1, "hog did not acquire the slot"

            # A real task now requests the slot — it must wait, since the hog
            # holds the only one and won't release.
            r = await env.client.start_workflow(
                TaskWorkflow.run,
                TaskInput(queue=queue, payload={"task_id": "survivor"}, notify=False),
                id=f"task-survivor-{uuid.uuid4()}",
                task_queue=task_queue,
            )

            # Awaiting the result drives time-skipping: the only pending timer
            # is the pool's lease-expiry timer (~10 min). The server fast-
            # forwards to it, the pool reclaims the hog's leaked slot, and the
            # waiting task is granted and completes.
            result = await r.result()

    assert result == "ok"

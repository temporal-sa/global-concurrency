"""Demonstrates the workqueues flow:

  1. Ensure the queue's ResourcePoolWorkflow is running (idempotent).
  2. Produce many tasks — each starts its own TaskWorkflow execution.

With max_concurrency=3 and a ~2s Activity A, you'll see at most 3 Activity A
calls in flight at any instant across all 12 task workflows. Watch the Worker
logs (the "[A] POST task ..." lines) or query the pool's status.
"""

import asyncio
import uuid

from temporalio.client import Client
from temporalio.common import WorkflowIDConflictPolicy

from workflows.resource_pool import (
    ResourcePoolWorkflow,
    PoolInput,
    pool_workflow_id,
)
from workflows.task import TaskWorkflow, TaskInput
from worker import TASK_QUEUE

QUEUE = "customer-emails"
MAX_CONCURRENCY = 3
NUM_TASKS = 12


async def ensure_pool(client: Client, queue: str, max_concurrency: int):
    """Start the pool for a queue if it isn't already running."""
    return await client.start_workflow(
        ResourcePoolWorkflow.run,
        PoolInput(max_concurrency=max_concurrency),
        id=pool_workflow_id(queue),
        task_queue=TASK_QUEUE,
        # If the pool already runs, just return a handle to it.
        id_conflict_policy=WorkflowIDConflictPolicy.USE_EXISTING,
    )


async def produce_task(client: Client, queue: str, task_id: int):
    return await client.start_workflow(
        TaskWorkflow.run,
        TaskInput(queue=queue, payload={"task_id": task_id}, notify=True),
        id=f"task-{queue}-{task_id}-{uuid.uuid4()}",
        task_queue=TASK_QUEUE,
    )


async def main() -> None:
    client = await Client.connect("localhost:7233")

    pool = await ensure_pool(client, QUEUE, MAX_CONCURRENCY)
    print(f"Pool ready for queue '{QUEUE}' (max_concurrency={MAX_CONCURRENCY})")

    # Produce tasks — each is an independent workflow execution.
    handles = [await produce_task(client, QUEUE, i) for i in range(NUM_TASKS)]
    print(f"Produced {len(handles)} tasks")

    # Peek at the pool while work drains.
    for _ in range(3):
        await asyncio.sleep(2)
        print("pool status:", await pool.query(ResourcePoolWorkflow.status))

    # Wait for all task workflows to finish.
    results = await asyncio.gather(*(h.result() for h in handles))
    print(f"All {len(results)} tasks completed")

    # Example of changing concurrency live:
    # await pool.signal(ResourcePoolWorkflow.set_concurrency, 10)


if __name__ == "__main__":
    asyncio.run(main())

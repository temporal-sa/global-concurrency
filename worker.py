import asyncio
import concurrent.futures

from temporalio.client import Client
from temporalio.worker import Worker

from activities.task_activities import post_task_to_user_app, notify_feed
from workflows.resource_pool import ResourcePoolWorkflow
from workflows.task import TaskWorkflow

TASK_QUEUE = "workqueues-task-queue"


async def main() -> None:
    client = await Client.connect("localhost:7233")

    with concurrent.futures.ThreadPoolExecutor(max_workers=100) as activity_executor:
        worker = Worker(
            client,
            task_queue=TASK_QUEUE,
            workflows=[ResourcePoolWorkflow, TaskWorkflow],
            activities=[post_task_to_user_app, notify_feed],
            activity_executor=activity_executor,
        )
        print(f"Worker running on task queue '{TASK_QUEUE}'...")
        await worker.run()


if __name__ == "__main__":
    asyncio.run(main())

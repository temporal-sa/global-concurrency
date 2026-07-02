"""Resource-pool workflow: a per-queue distributed semaphore.

One long-lived ResourcePoolWorkflow runs per user queue and owns that queue's
concurrency budget N. Task workflows signal it to acquire a slot before running
Activity A and signal it to release afterwards. The pool guarantees that at most
N slots are held at any instant across ALL task workflows for the queue.

Workflow-to-workflow communication is signal-based: external workflow handles
support signal/cancel but not update, so acquisition is:
  task -> pool:  request_slot(requester_id, request_id)   (signal)
  pool -> task:  slot_granted(request_id)                 (signal back)
  task -> pool:  release_slot(request_id)                 (signal)

Robustness is built in:
  * Lease TTL — every granted slot has an expiry. If a task workflow dies after
    acquiring but before releasing, the pool reclaims the slot when the lease
    expires. This is the backstop that prevents permanent slot leaks.
  * continue-as-new — acquire/release traffic grows history, so the pool starts
    a fresh run when Temporal suggests it, carrying live state forward.
  * Dead-requester tolerance — if signaling a grant back fails (the task
    workflow no longer exists), the slot is immediately freed.
"""

import asyncio
from dataclasses import dataclass, field
from datetime import timedelta

from temporalio import workflow

# The grant-back signal is sent by name ("slot_granted") rather than via a
# TaskWorkflow method reference. TaskWorkflow imports this module for its own
# signal references and pool_workflow_id, so importing TaskWorkflow here would
# create a circular import between the two workflow modules.
SLOT_GRANTED_SIGNAL = "slot_granted"

POOL_ID_PREFIX = "resource-pool-"


def pool_workflow_id(queue: str) -> str:
    """Deterministic pool workflow id for a queue (one pool per queue)."""
    return f"{POOL_ID_PREFIX}{queue}"


@dataclass
class PoolInput:
    """Input to the pool. On first start, holders/waiters are empty.

    On continue-as-new the live state is carried forward via these fields.
    Times are epoch seconds (floats) so they serialize cleanly across runs.
    """
    max_concurrency: int
    # request_id -> [holder_workflow_id, lease_expiry_epoch_seconds]
    holders: dict[str, list] = field(default_factory=dict)
    # FIFO of [requester_workflow_id, request_id]
    waiters: list[list] = field(default_factory=list)


@workflow.defn
class ResourcePoolWorkflow:
    @workflow.init
    def __init__(self, params: PoolInput) -> None:
        self.max_concurrency: int = params.max_concurrency
        self.holders: dict[str, list] = dict(params.holders)
        self.waiters: list[list] = list(params.waiters)
        # Buffers filled by signal handlers, drained by the run loop so the
        # loop stays the single place that mutates holders/waiters ordering.
        self._pending_requests: list[list] = []
        self._pending_releases: list[str] = []

    # ---- Signals (kept trivial; all real work happens in the run loop) ----

    @workflow.signal
    def request_slot(self, requester_id: str, request_id: str) -> None:
        self._pending_requests.append([requester_id, request_id])

    @workflow.signal
    def release_slot(self, request_id: str) -> None:
        self._pending_releases.append(request_id)

    @workflow.signal
    def set_concurrency(self, new_max: int) -> None:
        """Let users change the queue's concurrency at runtime."""
        if new_max >= 1:
            self.max_concurrency = new_max

    # ---- Query for observability ----

    @workflow.query
    def status(self) -> dict:
        return {
            "max_concurrency": self.max_concurrency,
            "in_use": len(self.holders),
            "waiting": len(self.waiters),
        }

    # ---- Main loop ----

    @workflow.run
    async def run(self, params: PoolInput) -> None:
        # Lease TTL must exceed the maximum time a task can hold a slot, which
        # is bounded by Activity A's schedule_to_close_timeout (see task.py).
        # Set it comfortably above that so a slow-but-legitimate task is never
        # evicted early.
        lease_ttl = timedelta(minutes=10)

        while True:
            # Sleep until either something changes (a request/release arrives)
            # or the earliest lease is due to expire, whichever comes first.
            timeout = self._next_wakeup()
            try:
                await workflow.wait_condition(
                    lambda: bool(self._pending_requests or self._pending_releases),
                    timeout=timeout,
                )
            except asyncio.TimeoutError:
                pass  # woke up to sweep expired leases

            now = workflow.now().timestamp()

            # 1) Process releases.
            for request_id in self._pending_releases:
                self.holders.pop(request_id, None)
            self._pending_releases.clear()

            # 2) Reclaim expired leases (leak protection).
            expired = [rid for rid, h in self.holders.items() if h[1] <= now]
            for rid in expired:
                workflow.logger.warning(f"lease expired, reclaiming slot: {rid}")
                self.holders.pop(rid, None)

            # 3) Enqueue newly requested slots (FIFO).
            self.waiters.extend(self._pending_requests)
            self._pending_requests.clear()

            # 4) Grant while capacity is available.
            await self._grant_available(lease_ttl)

            # 5) Bound history by starting a fresh run, carrying live state.
            #    Only do so when nothing is buffered, so no signal is dropped.
            if (
                workflow.info().is_continue_as_new_suggested()
                and not self._pending_requests
                and not self._pending_releases
            ):
                workflow.continue_as_new(
                    args=[
                        PoolInput(
                            max_concurrency=self.max_concurrency,
                            holders=self.holders,
                            waiters=self.waiters,
                        )
                    ]
                )

    def _next_wakeup(self):
        """Timeout until the earliest lease expiry, or None if no holders."""
        if not self.holders:
            return None
        earliest = min(h[1] for h in self.holders.values())
        secs = earliest - workflow.now().timestamp()
        return timedelta(seconds=secs) if secs > 0 else timedelta(milliseconds=1)

    async def _grant_available(self, lease_ttl: timedelta) -> None:
        while len(self.holders) < self.max_concurrency and self.waiters:
            requester_id, request_id = self.waiters.pop(0)
            expiry = workflow.now().timestamp() + lease_ttl.total_seconds()
            # Reserve the slot before signaling, so a burst of grants in this
            # loop respects the cap; roll back if the requester is gone.
            self.holders[request_id] = [requester_id, expiry]
            try:
                handle = workflow.get_external_workflow_handle(requester_id)
                await handle.signal(SLOT_GRANTED_SIGNAL, request_id)
            except Exception as e:
                # Requester no longer exists (completed/terminated). Free the
                # slot and move on rather than failing the pool.
                workflow.logger.warning(f"grant to {requester_id} failed: {e}")
                self.holders.pop(request_id, None)

"""Manager for multiple worker processes"""
import asyncio
import logging
from typing import Dict, List
import uuid
from .worker import Worker
from .storage import Storage

logger = logging.getLogger(__name__)

class WorkerManager:
    """Manages multiple worker processes"""
    def __init__(self, storage: Storage):
        self.storage = storage
        self.workers: Dict[str, Worker] = {}
        self._running_tasks: List[asyncio.Task] = []

    async def start_workers(self, count: int = 1):
        """Start the specified number of workers"""
        # Read backoff-base from persistent config if available
        backoff_base = await self.storage.get_config('backoff-base')
        try:
            backoff_base = int(backoff_base) if backoff_base is not None else 2
        except Exception:
            backoff_base = 2

        for _ in range(count):
            worker_id = str(uuid.uuid4())
            worker = Worker(self.storage, worker_id, backoff_base=backoff_base)
            self.workers[worker_id] = worker
            task = asyncio.create_task(worker.run())
            self._running_tasks.append(task)
            logger.info(f"Started worker {worker_id} (backoff_base={backoff_base})")

    async def stop_workers(self):
        """Stop all workers gracefully"""
        # Signal all workers to stop
        for worker in self.workers.values():
            worker.shutdown()

        # Wait for all workers to complete their current jobs
        if self._running_tasks:
            await asyncio.gather(*self._running_tasks)
        
        self.workers.clear()
        self._running_tasks.clear()
        logger.info("All workers stopped")
"""Queue manager for job operations"""
import asyncio
import json
import logging
import uuid
from datetime import datetime, UTC
from typing import Dict, List, Optional
from .models import Job, JobState
from .storage import Storage
from .worker_manager import WorkerManager

logger = logging.getLogger(__name__)

class QueueManager:
    """Manages job queue operations"""
    def __init__(self, storage: Storage):
        self.storage = storage
        self.worker_manager = WorkerManager(storage)
        self._config: Dict = {
            "max-retries": 3,
            "backoff-base": 2,
            "default-timeout": None
        }

    async def initialize(self):
        """Initialize the queue manager"""
        await self.storage.initialize()
        # Load persisted config if present
        try:
            max_retries = await self.storage.get_config('max-retries')
            if max_retries is not None:
                self._config['max-retries'] = int(max_retries)
        except Exception:
            pass

        try:
            backoff = await self.storage.get_config('backoff-base')
            if backoff is not None:
                self._config['backoff-base'] = int(backoff)
        except Exception:
            pass

        try:
            default_timeout = await self.storage.get_config('default-timeout')
            if default_timeout is not None:
                # allow null or integer
                self._config['default-timeout'] = int(default_timeout) if default_timeout != 'None' else None
        except Exception:
            pass

    async def enqueue(self, command: str, job_id: Optional[str] = None, **kwargs) -> Job:
        """Add a new job to the queue"""
        job_data = {
            "id": job_id or str(uuid.uuid4()),
            "command": command,
            "state": JobState.PENDING,
            "max_retries": kwargs.get("max_retries", self._config["max-retries"]),
            "timeout": kwargs.get("timeout", self._config["default-timeout"]),
            "created_at": datetime.now(UTC),
            "updated_at": datetime.now(UTC)
        }
        
        job = Job(**job_data)
        await self.storage.save_job(job.model_dump())
        return job

    async def get_job(self, job_id: str) -> Optional[Job]:
        """Get a job by ID"""
        job_data = await self.storage.get_job(job_id)
        return Job(**job_data) if job_data else None

    async def list_jobs(self, state: Optional[str] = None) -> List[Job]:
        """List jobs, optionally filtered by state"""
        jobs = await self.storage.list_jobs(state)
        return [Job(**job_data) for job_data in jobs]

    async def retry_job(self, job_id: str) -> Optional[Job]:
        """Retry a failed or dead job"""
        job = await self.get_job(job_id)
        if not job:
            return None

        if job.state not in [JobState.FAILED, JobState.DEAD]:
            raise ValueError(f"Can only retry failed or dead jobs, not {job.state}")

        job.state = JobState.PENDING
        job.attempts = 0
        job.next_retry_at = None
        job.updated_at = datetime.now(UTC)
        
        await self.storage.update_job(job.id, job.model_dump())
        return job

    async def start_workers(self, count: int = 1):
        """Start worker processes"""
        await self.worker_manager.start_workers(count)

    async def stop_workers(self):
        """Stop all workers gracefully"""
        await self.worker_manager.stop_workers()

    async def update_config(self, key: str, value: any):
        """Update configuration value and persist it"""
        if key not in self._config:
            raise ValueError(f"Invalid configuration key: {key}")
        self._config[key] = value
        # persist
        await self.storage.set_config(key, value)

    async def get_config(self, key: str) -> any:
        """Get configuration value (from memory)"""
        if key not in self._config:
            raise ValueError(f"Invalid configuration key: {key}")
        return self._config[key]

    async def get_queue_status(self) -> Dict:
        """Get current status of the queue"""
        states = [state.value for state in JobState]
        status = {}
        
        # Count jobs in each state
        for state in states:
            jobs = await self.storage.list_jobs(state)
            status[state] = len(jobs)
        
        # Add worker count
        status["active_workers"] = len(self.worker_manager.workers)
        
        return status
        
    async def clear_jobs(self, state: Optional[str] = None) -> int:
        """Clear jobs in a specific state or all jobs if state is None"""
        jobs = await self.list_jobs(state)
        count = 0
        for job in jobs:
            await self.storage.delete_job(job.id)
            count += 1
        return count
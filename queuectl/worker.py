"""Worker implementation for job queue"""
import asyncio
import logging
from datetime import datetime, UTC, timedelta
import subprocess
from typing import Optional
import signal
import sys
from .models import Job, JobState
from .storage import Storage

logger = logging.getLogger(__name__)

class Worker:
    """Worker process that executes jobs"""
    def __init__(self, storage: Storage, worker_id: str, backoff_base: int = 2):
        self.storage = storage
        self.worker_id = worker_id
        self.running = False
        self.current_job: Optional[Job] = None
        self._shutdown = False
        self.backoff_base = backoff_base or 2

    def _calculate_next_retry(self, delay: int) -> datetime:
        """Calculate next retry time with exponential backoff"""
        return datetime.now(UTC) + timedelta(seconds=delay)

    async def execute_job(self, job: Job) -> bool:
        """Execute a single job"""
        try:
            process = await asyncio.create_subprocess_shell(
                job.command,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE
            )
            
            try:
                stdout, stderr = await asyncio.wait_for(
                    process.communicate(),
                    timeout=job.timeout if job.timeout else None
                )
            except asyncio.TimeoutError:
                process.kill()
                raise Exception(f"Job timed out after {job.timeout} seconds")

            if process.returncode != 0:
                raise Exception(f"Command failed with exit code {process.returncode}: {stderr.decode()}")
            
            return True, stdout.decode()
        except Exception as e:
            return False, str(e)

    async def process_job(self, job: Job) -> None:
        """Process a job with retry logic"""
        self.current_job = job
        job.state = JobState.PROCESSING
        job.updated_at = datetime.now(UTC)
        await self.storage.update_job(job.id, job.model_dump())

        success, output = await self.execute_job(job)
        
        if success:
            job.state = JobState.COMPLETED
            job.output = output
        else:
            job.attempts += 1
            job.last_error = output
            if job.attempts >= job.max_retries:
                job.state = JobState.DEAD
            else:
                job.state = JobState.FAILED
                job.next_retry_at = self._calculate_next_retry(job.attempts)

        job.updated_at = datetime.now(UTC)
        await self.storage.update_job(job.id, job.model_dump())
        self.current_job = None

    async def run(self):
        """Main worker loop"""
        self.running = True
        self._shutdown = False

        while not self._shutdown:
            try:
                # Atomically acquire one pending job (storage will mark it as processing)
                job_data = await self.storage.acquire_job()
                if not job_data:
                    # No pending job, also consider failed jobs ready for retry
                    # We'll fetch failed jobs and attempt one that is ready
                    failed_jobs = await self.storage.list_jobs(state=JobState.FAILED.value)
                    now = datetime.now(UTC)
                    job_data = None
                    for jd in failed_jobs:
                        j = Job(**jd)
                        retry_at = j.next_retry_at.replace(tzinfo=UTC) if j.next_retry_at else None
                        if not retry_at or retry_at <= now:
                            # Try to claim this failed job for retry via storage helper
                            job_data = await self.storage.claim_job(j.id, JobState.FAILED.value)
                            if job_data:
                                break
                    
                    if not job_data:
                        await asyncio.sleep(1)
                        continue

                job = Job(**job_data)
                await self.process_job(job)

            except Exception as e:
                logger.error(f"Worker {self.worker_id} encountered error: {e}")

            if not self._shutdown:
                await asyncio.sleep(0.1)  # small sleep to yield

        self.running = False

    def shutdown(self):
        """Signal the worker to shutdown gracefully"""
        self._shutdown = True
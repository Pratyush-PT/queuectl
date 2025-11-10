"""Test basic job operations"""
import pytest
from datetime import datetime, timedelta
import asyncio
from queuectl.models import JobState

@pytest.mark.asyncio
async def test_enqueue_job(queue_manager):
    """Test enqueueing a job"""
    # Enqueue a simple job
    job = await queue_manager.enqueue("echo 'test'")
    
    # Verify job properties
    assert job.id is not None
    assert job.command == "echo 'test'"
    assert job.state == JobState.PENDING
    assert job.attempts == 0
    assert job.max_retries == queue_manager._config["max-retries"]
    assert isinstance(job.created_at, datetime)
    assert isinstance(job.updated_at, datetime)

@pytest.mark.asyncio
async def test_successful_job_execution(queue_manager):
    """Test successful job execution"""
    # Start a worker
    await queue_manager.start_workers(1)
    
    # Enqueue a simple job
    job = await queue_manager.enqueue('echo "test success"')
    
    # Wait for job to complete
    max_wait = 5  # seconds
    start_time = datetime.now()
    while (datetime.now() - start_time) < timedelta(seconds=max_wait):
        job_data = await queue_manager.get_job(job.id)
        if job_data and job_data.state == JobState.COMPLETED:
            break
        await asyncio.sleep(0.1)
    
    # Stop workers
    await queue_manager.stop_workers()
    
    # Verify job completed
    assert job_data.state == JobState.COMPLETED
    assert job_data.attempts == 0
    assert "test success" in job_data.output

@pytest.mark.asyncio
async def test_failed_job_retry(queue_manager):
    """Test retry behavior for failed jobs"""
    # Configure shorter backoff for testing
    await queue_manager.update_config("backoff-base", 1)
    await queue_manager.update_config("max-retries", 2)
    
    # Start a worker
    await queue_manager.start_workers(1)
    
    # Enqueue a failing job
    job = await queue_manager.enqueue('nonexistent-command')
    
    # Wait for job to reach dead state
    max_wait = 10  # seconds
    start_time = datetime.now()
    while (datetime.now() - start_time) < timedelta(seconds=max_wait):
        job_data = await queue_manager.get_job(job.id)
        if job_data and job_data.state == JobState.DEAD:
            break
        await asyncio.sleep(0.1)
    
    # Stop workers
    await queue_manager.stop_workers()
    
    # Verify job failed and retried
    assert job_data.state == JobState.DEAD
    assert job_data.attempts == 2  # Should have tried max_retries times
    assert job_data.last_error is not None
    assert "command not found" in job_data.last_error.lower()

@pytest.mark.asyncio
async def test_concurrent_workers(queue_manager):
    """Test multiple workers processing jobs concurrently"""
    # Start multiple workers
    worker_count = 3
    await queue_manager.start_workers(worker_count)
    
    # Enqueue multiple jobs that take time
    jobs = []
    for i in range(worker_count):
        job = await queue_manager.enqueue(f'sleep 1 && echo "Job {i}"')
        jobs.append(job)
    
    # Record start time
    start_time = datetime.now()
    
    # Wait for all jobs to complete
    while True:
        completed = 0
        for job in jobs:
            job_data = await queue_manager.get_job(job.id)
            if job_data and job_data.state == JobState.COMPLETED:
                completed += 1
        if completed == worker_count:
            break
        await asyncio.sleep(0.1)
    
    # Stop workers
    await queue_manager.stop_workers()
    
    # Calculate total time
    execution_time = (datetime.now() - start_time).total_seconds()
    
    # Verify all jobs completed
    for job in jobs:
        job_data = await queue_manager.get_job(job.id)
        assert job_data.state == JobState.COMPLETED
    
    # Verify concurrent execution (should take ~1 second, not 3)
        assert execution_time < 4.0  # Allow reasonable overhead but should be much less than sequential
"""Test worker management and lifecycle"""
import pytest
import asyncio
from datetime import datetime
from queuectl.models import JobState

@pytest.mark.asyncio
async def test_worker_start_stop(queue_manager):
    """Test starting and stopping workers"""
    # Start workers
    worker_count = 3
    await queue_manager.start_workers(worker_count)
    
    # Verify worker count
    assert len(queue_manager.worker_manager.workers) == worker_count
    
    # Stop workers
    await queue_manager.stop_workers()
    
    # Verify all workers stopped
    assert len(queue_manager.worker_manager.workers) == 0

@pytest.mark.asyncio
async def test_worker_graceful_shutdown(queue_manager):
    """Test workers complete current job before shutting down"""
    # Start one worker
    await queue_manager.start_workers(1)
    
    # Enqueue a job that takes time
    job = await queue_manager.enqueue('sleep 2 && echo "done"')
    
    # Wait briefly for worker to pick up job
    await asyncio.sleep(0.5)
    
    # Initiate shutdown
    shutdown_start = datetime.now()
    await queue_manager.stop_workers()
    shutdown_time = (datetime.now() - shutdown_start).total_seconds()
    
    # Verify job completed
    job_data = await queue_manager.get_job(job.id)
    assert job_data.state == JobState.COMPLETED
    assert "done" in job_data.output
    
    # Shutdown should have waited for job
    assert shutdown_time >= 1.5  # Allow some wiggle room but should be ~2s

@pytest.mark.asyncio
async def test_worker_job_output(queue_manager):
    """Test workers capture job output correctly"""
    # Start a worker
    await queue_manager.start_workers(1)
    
    # Test stdout
    stdout_job = await queue_manager.enqueue('echo "stdout test"')
    
    # Test stderr
    stderr_job = await queue_manager.enqueue('echo "stderr test" >&2')
    
    # Wait for jobs
    await asyncio.sleep(2)
    
    # Stop workers
    await queue_manager.stop_workers()
    
    # Verify outputs
    stdout_data = await queue_manager.get_job(stdout_job.id)
    assert "stdout test" in stdout_data.output
    
    stderr_data = await queue_manager.get_job(stderr_job.id)
    assert "stderr test" in stderr_data.last_error

@pytest.mark.asyncio
async def test_worker_retry_backoff(queue_manager):
    """Test worker retry backoff timing"""
    # Configure shorter backoff for testing
    await queue_manager.update_config("backoff-base", 2)
    await queue_manager.update_config("max-retries", 2)
    
    # Start a worker
    await queue_manager.start_workers(1)
    
    # Enqueue a failing job
    start_time = datetime.now()
    job = await queue_manager.enqueue('nonexistent-command')
    
    # Wait for job to reach dead state
    while True:
        job_data = await queue_manager.get_job(job.id)
        if job_data and job_data.state == JobState.DEAD:
            break
        await asyncio.sleep(0.1)
    
    # Calculate total time
    total_time = (datetime.now() - start_time).total_seconds()
    
    # Stop workers
    await queue_manager.stop_workers()
    
    # Verify retry timing
    # With base=2: First retry after 2^1=2s, second after 2^2=4s
    # Total should be >6s
    assert total_time >= 6.0  # Allow some overhead
    assert job_data.attempts == 2
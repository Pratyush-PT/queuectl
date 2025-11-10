"""Test storage and persistence"""
import pytest
from datetime import datetime, UTC
from queuectl.models import JobState

@pytest.mark.asyncio
async def test_job_persistence(storage):
    """Test that jobs persist in storage"""
    # Create a job record
    job_data = {
        "id": "test-job-1",
        "command": "echo test",
        "state": JobState.PENDING.value,
        "attempts": 0,
        "max_retries": 3,
        "created_at": datetime.now(UTC),
        "updated_at": datetime.now(UTC)
    }
    
    # Save it
    await storage.save_job(job_data)
    
    # Retrieve it
    stored_job = await storage.get_job("test-job-1")
    assert stored_job is not None
    assert stored_job["id"] == job_data["id"]
    assert stored_job["command"] == job_data["command"]
    assert stored_job["state"] == job_data["state"]

@pytest.mark.asyncio
async def test_atomic_job_claim(storage):
    """Test atomic job claiming prevents duplicates"""
    # Create multiple pending jobs
    jobs = []
    for i in range(3):
        job_data = {
            "id": f"claim-test-{i}",
            "command": f"echo {i}",
            "state": JobState.PENDING.value,
            "attempts": 0,
            "max_retries": 3,
            "created_at": datetime.now(UTC),
            "updated_at": datetime.now(UTC)
        }
        await storage.save_job(job_data)
        jobs.append(job_data)
    
    # Try to claim jobs concurrently
    claimed = []
    for _ in range(5):  # Try more times than jobs
        job = await storage.acquire_job()
        if job:
            claimed.append(job)
    
    # Verify each job was claimed exactly once
    claimed_ids = [j["id"] for j in claimed]
    assert len(claimed_ids) == 3  # Should get all jobs
    assert len(set(claimed_ids)) == 3  # No duplicates
    for job in jobs:
        assert job["id"] in claimed_ids

@pytest.mark.asyncio
async def test_config_persistence(storage):
    """Test configuration persistence"""
    # Set some config values
    await storage.set_config("test-key-1", "value1")
    await storage.set_config("test-key-2", 42)
    
    # Read them back
    val1 = await storage.get_config("test-key-1")
    val2 = await storage.get_config("test-key-2")
    
    assert val1 == "value1"
    assert val2 == 42
    
    # Update a value
    await storage.set_config("test-key-1", "new-value")
    val1_updated = await storage.get_config("test-key-1")
    assert val1_updated == "new-value"

@pytest.mark.asyncio
async def test_job_state_transitions(storage):
    """Test job state transitions are recorded"""
    # Create a job
    job_id = "transition-test"
    initial_job = {
        "id": job_id,
        "command": "echo test",
        "state": JobState.PENDING.value,
        "attempts": 0,
        "max_retries": 3,
        "created_at": datetime.now(UTC),
        "updated_at": datetime.now(UTC)
    }
    await storage.save_job(initial_job)
    
    # Transition through states
    states = [
        JobState.PROCESSING.value,
        JobState.FAILED.value,
        JobState.PENDING.value,
        JobState.PROCESSING.value,
        JobState.COMPLETED.value
    ]
    
    for state in states:
        # Update state
        await storage.update_job(job_id,             {"state": state, "updated_at": datetime.now(UTC)})
        
        # Verify state changed
        job = await storage.get_job(job_id)
        assert job["state"] == state
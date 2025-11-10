"""Test configuration and fixtures"""
import os
pytest_plugins = ["pytest_asyncio"]
import pytest
import pytest_asyncio
import tempfile
from pathlib import Path
import asyncio
from queuectl.storage import Storage
from queuectl.queue_manager import QueueManager

@pytest.fixture(scope="function")
def event_loop():
    """Create an instance of the default event loop for each test case."""
    policy = asyncio.get_event_loop_policy()
    loop = policy.new_event_loop()
    asyncio.set_event_loop(loop)
    yield loop
    loop.close()

@pytest.fixture(scope="session")
def anyio_backend():
    """Use asyncio as the backend for async tests."""
    return "asyncio"

@pytest_asyncio.fixture
async def storage():
    """Create a temporary storage for testing."""
    # Use temp file for test database
    db_fd, db_path = tempfile.mkstemp(suffix='.db')
    os.close(db_fd)
    
    storage = Storage(db_path=db_path)
    await storage.initialize()
    
    yield storage
    
    # Cleanup
    try:
        os.unlink(db_path)
    except OSError:
        pass

@pytest_asyncio.fixture
async def queue_manager(storage):
    """Create a QueueManager instance for testing."""
    manager = QueueManager(storage)
    await manager.initialize()
    yield manager
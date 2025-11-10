"""Worker daemon process"""
import asyncio
import logging
import sys
from rich.logging import RichHandler
from .queue_manager import QueueManager
from .storage import Storage

# Set up logging
logging.basicConfig(
    level=logging.INFO,
    format="%(message)s",
    datefmt="[%X]",
    handlers=[RichHandler(rich_tracebacks=True)]
)

logger = logging.getLogger(__name__)

async def run_workers(count: int):
    """Run workers in daemon mode"""
    storage = Storage()
    queue_manager = QueueManager(storage)
    
    await queue_manager.initialize()
    await queue_manager.start_workers(count)
    
    try:
        while True:
            await asyncio.sleep(1)
    except (KeyboardInterrupt, asyncio.CancelledError):
        await queue_manager.stop_workers()
        logger.info("Workers stopped gracefully")

def main():
    """Main entry point for worker daemon"""
    if len(sys.argv) != 2:
        print("Usage: python -m queuectl.worker_daemon <worker_count>")
        sys.exit(1)
    
    try:
        worker_count = int(sys.argv[1])
    except ValueError:
        print("Worker count must be a number")
        sys.exit(1)
    
    asyncio.run(run_workers(worker_count))

if __name__ == "__main__":
    main()
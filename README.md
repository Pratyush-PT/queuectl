# QueueCTL - Background Job Queue System

A production-grade job queue system implemented in Python that supports background job processing with automatic retries, Dead Letter Queue (DLQ), and persistent storage.

## Tech Stack

- Python 3.8+
- SQLAlchemy (with SQLite)
- Click (CLI framework)
- Rich (terminal formatting)
- Pydantic (data models)
- Asyncio (async/await support)

## Setup Instructions

1. Clone the repository:
```bash
git clone https://github.com/yourusername/queuectl.git
cd queuectl
```

2. Create and activate a virtual environment:
```bash
python -m venv .venv
source .venv/bin/activate  # On Windows: .venv\Scripts\activate
```

3. Install dependencies:
```bash
pip install -r requirements.txt
```

4. Install the package in development mode:
```bash
pip install -e .
```

The CLI tool will be available as `queuectl` in your environment.

## Usage Examples

### 1. Basic Job Management
```bash
# Enqueue a simple job
queuectl enqueue 'echo "Hello, World!"'

# Enqueue with options
queuectl enqueue '{
    "command": "sleep 5 && echo Done",
    "max_retries": 3,
    "timeout": 10
}'

# Check queue status
queuectl status
# Output:
#        Queue Status       
# ┏━━━━━━━━━━━━━━━━┳━━━━━━━┓
# ┃ State          ┃ Count ┃
# ┡━━━━━━━━━━━━━━━━╇━━━━━━━┩
# │ pending        │ 1     │
# │ processing     │ 0     │
# │ completed      │ 0     │
# │ failed         │ 0     │
# │ dead          │ 0     │
# │ Active Workers │ 0     │
# └────────────────┴───────┘

# List all jobs
queuectl list
```

### 2. Worker Management
```bash
# Start 3 workers in daemon mode
queuectl worker start --count 3 --daemon

# Check active workers
queuectl status

# Stop all workers gracefully
queuectl worker stop
```

### 3. Dead Letter Queue Operations
```bash
# List failed jobs
queuectl dlq list

# Retry a specific job
queuectl dlq retry f47ac10b-58cc-4372-a567-0e02b2c3d479
```

### 4. Configuration Management
```bash
# Set max retries
queuectl config set max-retries 5

# Set exponential backoff base
queuectl config set backoff-base 2

# View current settings
queuectl config get max-retries
queuectl config get backoff-base
```

## Architecture Overview

### Job Lifecycle
1. **Job Creation**: Jobs are created in `pending` state with a unique ID, command, and retry settings
2. **Job Acquisition**: Workers atomically claim pending jobs to prevent duplicate processing
3. **Execution**: Worker executes the command and captures output/errors
4. **Completion/Failure**:
   - Success → `completed` state
   - Failure → `failed` state, scheduled for retry with exponential backoff
   - Max retries exhausted → `dead` state (moved to DLQ)

### Core Components

1. **Storage Layer** (`storage.py`)
   - SQLite database for persistence
   - Atomic job claiming via transactions
   - Async operations with SQLAlchemy
   - Config persistence in JSON

2. **Worker System** (`worker.py`, `worker_manager.py`)
   - Multiple concurrent workers
   - Safe job acquisition
   - Exponential backoff retry
   - Graceful shutdown
   - Process isolation (daemon mode)

3. **Queue Manager** (`queue_manager.py`)
   - Job lifecycle management
   - Worker coordination
   - Configuration management
   - DLQ operations

4. **CLI Interface** (`cli.py`)
   - Rich terminal UI
   - Job management commands
   - Worker controls
   - Status monitoring

## Testing Instructions

Run these scenarios to verify core functionality:

1. **Basic Job Flow**
```bash
# Start a worker
queuectl worker start --daemon

# Run a simple job
queuectl enqueue 'echo "Test job"'

# Verify completion
queuectl status
queuectl list --state completed
```

2. **Retry Mechanism**
```bash
# Enqueue a failing job
queuectl enqueue '{
    "command": "nonexistent-command",
    "max_retries": 2
}'

# Watch retry attempts
queuectl list
queuectl dlq list  # Check DLQ after retries
```

3. **Concurrent Processing**
```bash
# Start multiple workers
queuectl worker start --count 3 --daemon

# Enqueue several jobs
for i in {1..5}; do
    queuectl enqueue "sleep 2 && echo Job $i"
done

# Monitor parallel execution
queuectl status
```

## Assumptions & Trade-offs

1. **Storage Choice**
   - SQLite for zero-dependency persistence
   - Single file database for simplicity
   - Suitable for moderate throughput
   - Consider PostgreSQL/Redis for high scale

2. **Job Processing**
   - Shell command execution only
   - Process-level isolation
   - Job timeout support
   - No job dependencies/DAGs

3. **Concurrency Model**
   - Async/await for I/O operations
   - Process-based workers
   - Atomic job claiming
   - Local-only deployment

4. **Configuration**
   - File-based persistence
   - Runtime updates supported
   - No hot reloading
   - Basic settings only

## Demo Video

A demonstration of core features is available here: [Demo Link](https://drive.google.com/file/xxx)

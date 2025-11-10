"""CLI interface for queuectl"""
import asyncio
import json
import logging
import sys
from typing import Optional
import click
from rich.console import Console
from rich.table import Table, box
from rich.logging import RichHandler
from .queue_manager import QueueManager
from .storage import Storage
from .models import JobState

# Set up logging
logging.basicConfig(
    level=logging.INFO,
    format="%(message)s",
    datefmt="[%X]",
    handlers=[RichHandler(rich_tracebacks=True)]
)

console = Console()

# Create global queue manager instance
storage = Storage()
queue_manager = QueueManager(storage)

@click.group()
def cli():
    """queuectl - Background Job Queue System"""
    pass

@cli.command()
@click.argument('job_data')
@click.option('--quiet', is_flag=True, help='Minimal output (just job ID)')
def enqueue(job_data: str, quiet: bool):
    """Enqueue a new job.
    
    Examples:
        queuectl enqueue 'echo "Hello World"'
        queuectl enqueue '{"command": "sleep 5", "max_retries": 3}'
    """
    try:
        # Parse either JSON or plain command string
        data = json.loads(job_data)
        if isinstance(data, str):
            # If just a command string is provided
            data = {"command": data}
        elif not isinstance(data, dict):
            raise ValueError("Job data must be a JSON object or command string")

        async def _enqueue():
            await queue_manager.initialize()
            job = await queue_manager.enqueue(**data)
            if quiet:
                console.print(job.id)
            else:
                # Show a nice summary of the enqueued job
                table = Table(title="Job Enqueued", show_header=False, box=box.ROUNDED)
                table.add_column("Field", style="cyan")
                table.add_column("Value", style="green")
                
                table.add_row("Job ID", job.id)
                table.add_row("Command", job.command)
                table.add_row("Max Retries", str(job.max_retries))
                table.add_row("Created At", job.created_at.strftime("%Y-%m-%d %H:%M:%S"))
                
                console.print(table)

        asyncio.run(_enqueue())
    except Exception as e:
        console.print(f"[red]Error enqueueing job:[/red] {str(e)}")
        sys.exit(1)

@cli.group()
def worker():
    """Manage worker processes"""
    pass

@worker.command("start")
@click.option('--count', default=1, help='Number of workers to start')
@click.option('--daemon', is_flag=True, help='Run workers in the background')
def worker_start(count: int, daemon: bool):
    """Start worker processes"""
    try:
        if daemon:
            # Start workers in background
            import subprocess
            import sys

            cmd = [sys.executable, "-m", "queuectl.worker_daemon", str(count)]
            subprocess.Popen(cmd, start_new_session=True)
            console.print(f"[green]Started {count} worker(s) in daemon mode[/green]")
        else:
            async def _start_workers():
                await queue_manager.initialize()
                await queue_manager.start_workers(count)
                console.print(f"[green]Started {count} worker(s)[/green]")
                try:
                    # Keep the process running
                    while True:
                        await asyncio.sleep(1)
                except asyncio.CancelledError:
                    # Handle the cancellation gracefully
                    await queue_manager.stop_workers()
                    console.print("\n[yellow]Workers stopped gracefully[/yellow]")

            asyncio.run(_start_workers())
    except KeyboardInterrupt:
        # Already handled in _start_workers
        pass
    except Exception as e:
        console.print(f"[red]Error starting workers:[/red] {str(e)}")
        sys.exit(1)

@worker.command("stop")
def worker_stop():
    """Stop all workers"""
    try:
        async def _stop_workers():
            await queue_manager.stop_workers()
            console.print("[green]All workers stopped[/green]")

        asyncio.run(_stop_workers())
    except Exception as e:
        console.print(f"[red]Error stopping workers:[/red] {str(e)}")
        sys.exit(1)

@cli.command()
@click.option('--watch', is_flag=True, help='Watch mode: update status every second')
def status(watch: bool):
    """Show queue status with job counts and worker info.
    
    Examples:
        queuectl status
        queuectl status --watch
    """
    try:
        async def _status():
            while True:
                await queue_manager.initialize()
                status = await queue_manager.get_queue_status()
                
                # Clear screen in watch mode
                if watch:
                    console.clear()
                    console.print("[yellow]Press Ctrl+C to stop watching[/yellow]\n")
                
                # Main status table
                table = Table(title="Queue Status", box=box.ROUNDED)
                table.add_column("State", style="cyan", justify="right")
                table.add_column("Count", style="magenta")
                table.add_column("Description", style="green")
                
                descriptions = {
                    'pending': 'Waiting to be picked up',
                    'processing': 'Currently being executed',
                    'completed': 'Successfully finished',
                    'failed': 'Failed, will be retried',
                    'dead': 'Failed permanently (in DLQ)'
                }
                
                states = ['pending', 'processing', 'completed', 'failed', 'dead']
                for state in states:
                    count = str(status.get(state, 0))
                    # Highlight non-zero counts
                    if count != '0':
                        count = f"[bold]{count}[/bold]"
                    table.add_row(
                        state.title(),
                        count,
                        descriptions.get(state, '')
                    )
                
                workers = status.get("active_workers", 0)
                table.add_row(
                    "Active Workers",
                    str(workers),
                    "Processing jobs in parallel" if workers > 0 else "No workers running"
                )
                
                console.print(table)
                
                if not watch:
                    break
                    
                await asyncio.sleep(1)

        asyncio.run(_status())
    except KeyboardInterrupt:
        if watch:
            console.print("\n[yellow]Stopped watching queue status[/yellow]")
    except Exception as e:
        console.print(f"[red]Error getting status:[/red] {str(e)}")
        sys.exit(1)

@cli.command()
@click.option('--state', help='Filter jobs by state (pending/processing/completed/failed/dead)')
@click.option('--limit', type=int, help='Maximum number of jobs to show')
@click.option('--recent', is_flag=True, help='Sort by most recent first')
def list(state: Optional[str], limit: Optional[int], recent: bool):
    """List jobs with details and filtering options.
    
    Examples:
        queuectl list
        queuectl list --state completed
        queuectl list --recent --limit 5
    """
    try:
        async def _list():
            await queue_manager.initialize()
            jobs = await queue_manager.list_jobs(state)
            
            if not jobs:
                console.print("[yellow]No jobs found[/yellow]")
                return

            table = Table(title="Jobs")
            table.add_column("ID", style="cyan")
            table.add_column("Command", style="magenta")
            table.add_column("State", style="green")
            table.add_column("Attempts", style="yellow")
            table.add_column("Created At", style="blue")
            
            for job in jobs:
                table.add_row(
                    job.id,
                    job.command,
                    job.state.value,
                    str(job.attempts),
                    job.created_at.isoformat()
                )
            
            console.print(table)

        asyncio.run(_list())
    except Exception as e:
        console.print(f"[red]Error listing jobs:[/red] {str(e)}")
        sys.exit(1)

@cli.group()
def dlq():
    """Manage Dead Letter Queue"""
    pass

@dlq.command("list")
def dlq_list():
    """List jobs in Dead Letter Queue"""
    try:
        async def _dlq_list():
            await queue_manager.initialize()
            jobs = await queue_manager.list_jobs(JobState.DEAD.value)
            
            if not jobs:
                console.print("[yellow]No jobs in DLQ[/yellow]")
                return

            table = Table(title="Dead Letter Queue")
            table.add_column("ID", style="cyan")
            table.add_column("Command", style="magenta")
            table.add_column("Attempts", style="yellow")
            table.add_column("Last Error", style="red")
            
            for job in jobs:
                table.add_row(
                    job.id,
                    job.command,
                    str(job.attempts),
                    job.last_error or "N/A"
                )
            
            console.print(table)

        asyncio.run(_dlq_list())
    except Exception as e:
        console.print(f"[red]Error listing DLQ:[/red] {str(e)}")
        sys.exit(1)

@dlq.command("retry")
@click.argument('job_id')
def dlq_retry(job_id: str):
    """Retry a job from Dead Letter Queue.
    
    Moves the job back to pending state and resets its retry counter.
    The job will be picked up by an available worker.
    
    Example:
        queuectl dlq retry f47ac10b-58cc
    """
    try:
        async def _dlq_retry():
            await queue_manager.initialize()
            
            # Show what we're about to do
            console.print(f"[cyan]Attempting to retry job {job_id}...[/cyan]")
            
            # Get current job info
            job_before = await queue_manager.get_job(job_id)
            if not job_before:
                console.print(f"[red]Error:[/red] Job {job_id} not found")
                return
            
            if job_before.state != JobState.DEAD:
                console.print(f"[yellow]Warning:[/yellow] Job {job_id} is not in DLQ (state: {job_before.state})")
                return
                
            # Perform the retry
            job = await queue_manager.retry_job(job_id)
            if job:
                # Show a nice summary of what changed
                table = Table(title="Job Retry Summary", box=box.ROUNDED)
                table.add_column("Field", style="cyan")
                table.add_column("Before", style="yellow")
                table.add_column("After", style="green")
                
                table.add_row("State", job_before.state.value, job.state.value)
                table.add_row("Attempts", str(job_before.attempts), str(job.attempts))
                table.add_row("Last Error", job_before.last_error or "N/A", "Reset")
                
                console.print(table)
                console.print("\n[green]✓ Job queued for retry successfully[/green]")
            else:
                console.print(f"[red]Error:[/red] Failed to retry job {job_id}")

        asyncio.run(_dlq_retry())
    except Exception as e:
        console.print(f"[red]Error retrying job:[/red] {str(e)}")
        sys.exit(1)

@cli.group()
def config():
    """Manage configuration"""
    pass

@config.command("set")
@click.argument('key')
@click.argument('value')
def config_set(key: str, value: str):
    """Set configuration value"""
    try:
        # Convert string value to appropriate type
        if value.isdigit():
            value = int(value)
        elif value.lower() in ['true', 'false']:
            value = value.lower() == 'true'
        
        async def _config_set():
            await queue_manager.initialize()
            await queue_manager.update_config(key, value)
            console.print(f"[green]Configuration updated:[/green] {key} = {value}")

        asyncio.run(_config_set())
    except Exception as e:
        console.print(f"[red]Error updating configuration:[/red] {str(e)}")
        sys.exit(1)

@config.command("get")
@click.argument('key')
def config_get(key: str):
    """Get configuration value"""
    try:
        async def _config_get():
            await queue_manager.initialize()
            value = await queue_manager.get_config(key)
            console.print(f"[green]{key}:[/green] {value}")

        asyncio.run(_config_get())
    except Exception as e:
        console.print(f"[red]Error getting configuration:[/red] {str(e)}")
        sys.exit(1)

@cli.command()
@click.option('--state', help='State of jobs to clear (e.g., completed, dead). If not specified, clears all jobs')
def clear(state: Optional[str]):
    """Clear jobs in a specific state or all jobs"""
    try:
        async def _clear():
            await queue_manager.initialize()
            count = await queue_manager.clear_jobs(state)
            if state:
                console.print(f"[green]Cleared {count} {state} jobs[/green]")
            else:
                console.print(f"[green]Cleared {count} jobs[/green]")

        asyncio.run(_clear())
    except Exception as e:
        console.print(f"[red]Error clearing jobs:[/red] {str(e)}")
        sys.exit(1)

if __name__ == "__main__":
    cli()
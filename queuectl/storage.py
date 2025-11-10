"""Database storage layer for job queue"""
import os
from datetime import datetime, UTC
import json
from pathlib import Path
from typing import List, Optional
import aiosqlite
from sqlalchemy.ext.asyncio import create_async_engine, AsyncSession
from sqlalchemy.orm import sessionmaker
from sqlalchemy import Column, String, Integer, DateTime, Text, select, update as sa_update
from sqlalchemy.orm import declarative_base

Base = declarative_base()

class JobRecord(Base):
    """SQLAlchemy model for job records"""
    __tablename__ = "jobs"

    id = Column(String, primary_key=True)
    command = Column(String, nullable=False)
    state = Column(String, nullable=False)
    attempts = Column(Integer, default=0)
    max_retries = Column(Integer, default=3)
    created_at = Column(DateTime, default=lambda: datetime.now(UTC))
    updated_at = Column(DateTime, default=lambda: datetime.now(UTC), onupdate=lambda: datetime.now(UTC))
    last_error = Column(Text, nullable=True)
    next_retry_at = Column(DateTime, nullable=True)
    timeout = Column(Integer, nullable=True)
    output = Column(Text, nullable=True)

class Storage:
    """Storage interface for job queue"""
    def __init__(self, db_path: str = None):
        if not db_path:
            data_dir = Path(os.path.expanduser("~/.queuectl"))
            data_dir.mkdir(exist_ok=True)
            db_path = str(data_dir / "jobs.db")
        
        self.engine = create_async_engine(f"sqlite+aiosqlite:///{db_path}")
        self.async_session = sessionmaker(
            self.engine, class_=AsyncSession, expire_on_commit=False
        )
        # Config file for simple key/value persistence
        self._data_dir = Path(os.path.expanduser("~/.queuectl"))
        self.config_path = self._data_dir / "config.json"

    async def initialize(self):
        """Initialize the database"""
        async with self.engine.begin() as conn:
            await conn.run_sync(Base.metadata.create_all)

    async def save_job(self, job_data: dict) -> None:
        """Save a job to storage"""
        async with self.async_session() as session:
            job = JobRecord(**job_data)
            session.add(job)
            await session.commit()

    async def acquire_job(self) -> Optional[dict]:
        """Atomically acquire one pending job and mark it as processing.

        Returns the acquired job data dict, or None if no pending job.
        """
        async with self.async_session() as session:
            async with session.begin():
                # Select one pending job id ordered by created_at
                result = await session.execute(
                    select(JobRecord.id).where(JobRecord.state == 'pending').order_by(JobRecord.created_at).limit(1)
                )
                job_id = result.scalar_one_or_none()
                if not job_id:
                    return None

                # Try to atomically update the row to processing only if still pending
                now = datetime.now(UTC)
                upd = sa_update(JobRecord).where(JobRecord.id == job_id, JobRecord.state == 'pending').values(state='processing', updated_at=now)
                res = await session.execute(upd)
                # rowcount may not be available in some SQLAlchemy combinations; fetch the job to be safe
                if getattr(res, 'rowcount', None) == 0:
                    # Someone else claimed it
                    return None

                job = await session.get(JobRecord, job_id)
                if job:
                    return {c.name: getattr(job, c.name) for c in job.__table__.columns}
                return None

    async def claim_job(self, job_id: str, expected_state: str) -> Optional[dict]:
        """Attempt to claim a specific job by id if its current state matches expected_state.

        If successful, sets state to processing and returns the job dict. Otherwise returns None.
        """
        async with self.async_session() as session:
            async with session.begin():
                now = datetime.now(UTC)
                upd = sa_update(JobRecord).where(JobRecord.id == job_id, JobRecord.state == expected_state).values(state='processing', updated_at=now)
                res = await session.execute(upd)
                if getattr(res, 'rowcount', None) == 0:
                    return None
                job = await session.get(JobRecord, job_id)
                if job:
                    return {c.name: getattr(job, c.name) for c in job.__table__.columns}
                return None

    async def get_config(self, key: str):
        """Get a configuration value from the JSON config file.

        Returns None if not present.
        """
        try:
            if not self.config_path.exists():
                return None
            with open(self.config_path, 'r') as f:
                data = json.load(f)
            return data.get(key)
        except Exception:
            return None

    async def set_config(self, key: str, value) -> None:
        """Set a configuration value in the JSON config file."""
        try:
            # Ensure data dir exists
            self._data_dir.mkdir(parents=True, exist_ok=True)
            data = {}
            if self.config_path.exists():
                with open(self.config_path, 'r') as f:
                    try:
                        data = json.load(f)
                    except Exception:
                        data = {}
            data[key] = value
            with open(self.config_path, 'w') as f:
                json.dump(data, f)
        except Exception:
            # Best effort; do not raise so callers stay resilient
            pass

    async def get_job(self, job_id: str) -> Optional[dict]:
        """Get a job by ID"""
        async with self.async_session() as session:
            result = await session.get(JobRecord, job_id)
            if result:
                return {c.name: getattr(result, c.name) for c in result.__table__.columns}
            return None

    async def update_job(self, job_id: str, updates: dict) -> None:
        """Update a job"""
        async with self.async_session() as session:
            job = await session.get(JobRecord, job_id)
            if job:
                for key, value in updates.items():
                    setattr(job, key, value)
                await session.commit()

    async def list_jobs(self, state: Optional[str] = None) -> List[dict]:
        """List jobs, optionally filtered by state"""
        async with self.async_session() as session:
            if state:
                stmt = select(JobRecord).where(JobRecord.state == state)
            else:
                stmt = select(JobRecord)
            
            result = await session.execute(stmt)
            jobs = result.scalars().all()
            
            return [
                {c.name: getattr(r, c.name) for c in r.__table__.columns}
                for r in jobs
            ]

    async def delete_job(self, job_id: str) -> None:
        """Delete a job"""
        async with self.async_session() as session:
            job = await session.get(JobRecord, job_id)
            if job:
                await session.delete(job)
                await session.commit()
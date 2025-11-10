"""Models for job queue system"""
from datetime import datetime
from enum import Enum
from typing import Optional
from pydantic import BaseModel, Field

class JobState(str, Enum):
    """Possible states for a job"""
    PENDING = "pending"
    PROCESSING = "processing"
    COMPLETED = "completed"
    FAILED = "failed"
    DEAD = "dead"

class Job(BaseModel):
    """Represents a job in the queue"""
    id: str
    command: str
    state: JobState = Field(default=JobState.PENDING)
    attempts: int = Field(default=0)
    max_retries: int = Field(default=3)
    created_at: datetime = Field(default_factory=datetime.utcnow)
    updated_at: datetime = Field(default_factory=datetime.utcnow)
    last_error: Optional[str] = Field(default=None)
    next_retry_at: Optional[datetime] = Field(default=None)
    timeout: Optional[int] = Field(default=None)  # in seconds
    output: Optional[str] = Field(default=None)

    @classmethod
    def model_serializer(cls, _obj):
        """Custom serializer for datetime fields"""
        # Convert all datetime fields to ISO format
        data = {}
        for field in _obj.__fields__.values():
            value = getattr(_obj, field.name)
            if isinstance(value, datetime):
                data[field.name] = value.isoformat()
            else:
                data[field.name] = value
        return data
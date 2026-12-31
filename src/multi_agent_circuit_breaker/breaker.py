import asyncio
import logging
import os
import math
import time
import random
from collections import  Counter
from dataclasses import dataclass


import openai

logger = logging.getLogger(__name__)

TRANSIENT_ERRORS  = (
    openai.APIConnectionError,
    openai.InternalServerError,
    openai.RateLimitError,
    TimeoutError
)

class CircuitOpenError(RuntimeError):

    def __init__(self , retry_after : float | None ) :
        super().__init__("Circuit is open")
        self.retry_after = retry_after  # None : a test call is in process


class ModelBusyError(RuntimeError):
    """local queue is full , the provider was not called"""


@dataclass(frozen=True)
class BreakerConfig:
    failure_threshold: int = 5
    cooldown: float = 30.0
    max_cooldown: float = 300.0
    attempts: int = 3
    backoff: float = 0.5
    attempt_timeout: float = 20.0
    total_timeout: float = 45.0
    queue_timeout: float = 2.0
    max_concurrency: int = 5

    def __post_init__(self):
        if any(value <=0 for value in vars(self).values()):
            raise ValueError("All fields must be non-negative")






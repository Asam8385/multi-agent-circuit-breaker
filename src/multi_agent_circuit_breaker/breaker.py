import asyncio
import logging
import os
import math
import time
import random
from collections import  Counter
from dataclasses import dataclass
from urllib import response

import openai

logger = logging.getLogger(__name__)

TRANSIENT_ERRORS  = (
    openai.APIConnectionError, # includes APITimeoutError
    openai.InternalServerError, # 5XX
    openai.RateLimitError, # 429
    TimeoutError # own attempted timeout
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





def _retry_after(error : Exception) -> float:
    """Seconds the server asked us to wait , or 0."""
    response = getattr(error, "response", None)
    if response is None:
        return 0.0

    try:
        return max(0.0 , float(response.headers.get("retry-after", 0.0)))
    except (AttributeError, ValueError):
        return 0.0


def _quota_exhausted(error : Exception) -> bool:

    return getattr(error , "code" , None) == "insufficient_quota"

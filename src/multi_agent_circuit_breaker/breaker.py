import asyncio
import logging
import time
import random
from collections import  Counter
from dataclasses import dataclass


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
    max_backoff: float = 5.0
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



class CircuitBreaker:

    def __init__(self , model , config : BreakerConfig = BreakerConfig(), fallback = None) -> None:

        if model.max_retries !=0 or model.cache is not None:
            raise ValueError("Model needs max_retries=0 and cache=False")
        self.model , self.config , self.fallback = model , config , fallback
        self.state = "closed"
        self.metrics = Counter()
        self._failures = 0
        self._retry_after = 0.0
        self._version = 0 # very-very important variable
        self._slots = asyncio.Semaphore(config.max_concurrency)


    async def ask(self , prompt):

        try:
            return await self._guarded_call(prompt)
        except (CircuitOpenError , ModuleNotFoundError , *TRANSIENT_ERRORS):
            if self.fallback is None:
                raise
            self.metrics["failure"] += 1
            return  await self.fallback(prompt)


    async def _guarded_call(self , prompt):

        self._check_available()

        try:
            async with asyncio.timeout(self.config.queue_timeout):
                await self._slots.acquire()
        except TimeoutError:
            self.metrics["timeout"] += 1
            raise ModelBusyError("Model queue is full") from None


        try:
            self._check_available() # may have opened while we waited for the slot obtain

            if self.state == "opened":
                self._move("half_opened")
            version = self._version

            try:
                response = await self._call_with_retries(prompt , version) # this allows the first probe request

            except TRANSIENT_ERRORS as error:
                self._on_failure(version , error)
                raise

            except Exception as error:
                self.metrics["client_errors"] += 1
                logger.error("Non-transient error: %s", type(error).__name__)
                raise

                # don't confuse with this if ,
                # this is part of try , except , else ,
                # finally and this is use for the call succeeds

            else:
                self._on_success(version)
                return response

            finally:

                if version == self._version and self.state == "half_opened":
                    self._move("open")

        finally:
            self._slots.release()



    def _check_available(self):
        remaining = self._retry_after - time.monotonic()

        if self.state == "half_opened" or (self.state == "opened" and remaining > 0):
            self.metrics["rejected"] += 1
            raise CircuitOpenError(None if self.state == "half_opened" else remaining)


    def _move(self , state):

        logger.warning("circuit %s -> %s" , self.state ,  state)

        self.state = state
        self._version +=1
        self.metrics[f"to_{state}"] += 1


    def _on_success(self , version):
        self.metrics["success"] += 1

        if version == self._version:
            return
        self._failures = 0

        if self.state == "half_opened":
            self._move("closed")



    async def _call_with_retries(self , prompt , version):
        cfg = self.config
        deadline = time.monotonic() + cfg.total_timeout
        attempts = 1 if self.state == "half_opened" else cfg.attempts

        for attempt in range(
                1,
                attempts + 1,
        ):
            try:
                remaining = deadline - time.monotonic()

                async with asyncio.timeout(min(cfg.attempt_timeout , remaining)):
                    return await self.model.ainvoke(prompt)


            except TRANSIENT_ERRORS as error:
                wait = min(cfg.backoff * 2 ** (attempt - 1), cfg.max_backoff)
                wait = max(wait * random.uniform(0.5, 1.0), _retry_after(error))
                if (attempt == attempts or _quota_exhausted(error)
                        or wait > cfg.max_backoff
                        or time.monotonic() + wait >= deadline):
                    raise
                self.metrics["retries"] += 1
                await asyncio.sleep(wait)
                if version != self._version:  # circuit opened meanwhile
                    raise
        return None

    def _on_failure(self , version , error):
        self.metrics["failures"] += 1

        if _quota_exhausted(error):
            logger.critical("Api quota exhausted")

        if version != self._version:
            return

        if self.state == "half_opened" or self._failures >= self.config.failure_threshold:
            cooldown = max(self.config.cooldown , min(_retry_after(error) , self.config.max_cooldown))

            self._retry_after = time.monotonic() + cooldown
            self._failures = 0
            self._move("opened")



async def main():

    from langchain_openai import ChatOpenAI

    model = ChatOpenAI(
        model="",
        temperature=1.0,
        max_retries=0,
        cache=False,
        max_tokens=300,
    )

    interact = CircuitBreaker(model) #fallback doesn't added yet

    try:
        response = await interact.ask("Explain circuit breakers in three sentences.")
        print(response.content)

    except Exception as error:
        print(f"Request failed: {type(error).__name__}")

    print(interact.state , dict(interact.metrics))


if __name__ == "__main__":
    asyncio.run(main())






































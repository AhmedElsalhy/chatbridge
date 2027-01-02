"""Per-channel send rate limiting: a Redis token bucket shared by
every worker, so the limit holds across processes, not per worker."""
from __future__ import annotations

# Atomic token bucket: refill by elapsed time, spend one token if
# available, otherwise report how long until the next token.
_LUA = """
local key = KEYS[1]
local rate = tonumber(ARGV[1])
local burst = tonumber(ARGV[2])
local now = tonumber(ARGV[3])
local data = redis.call('HMGET', key, 'tokens', 'ts')
local tokens = tonumber(data[1]) or burst
local ts = tonumber(data[2]) or now
tokens = math.min(burst, tokens + (now - ts) * rate)
local wait = 0
if tokens >= 1 then
  tokens = tokens - 1
else
  wait = (1 - tokens) / rate
end
redis.call('HMSET', key, 'tokens', tokens, 'ts', now)
redis.call('EXPIRE', key, 3600)
return tostring(wait)
"""


def parse_rate(value: str | float | int) -> float:
    """Parse a rate like '20/s', '600/m', or a plain per-second number."""
    if isinstance(value, (int, float)):
        return float(value)
    text = value.strip().lower()
    if text.endswith("/s"):
        return float(text[:-2])
    if text.endswith("/m"):
        return float(text[:-2]) / 60
    if text.endswith("/h"):
        return float(text[:-2]) / 3600
    return float(text)


class RedisRateLimiter:
    """Token-bucket limiter; acquire() returns seconds to wait."""

    def __init__(self, redis_url: str) -> None:
        """Connect lazily to Redis and register the bucket script."""
        import redis
        self._redis = redis.Redis.from_url(redis_url)
        self._script = self._redis.register_script(_LUA)

    def acquire(self, channel: str, rate_per_second: float) -> float:
        """Spend one send token; 0.0 when allowed now, else the wait."""
        import time
        burst = max(1.0, rate_per_second)
        wait = self._script(
            keys=[f"chatbridge:ratelimit:{channel}"],
            args=[rate_per_second, burst, time.time()])
        return float(wait)


class NullRateLimiter:
    """No-op limiter, used when no Redis backend is configured."""

    def acquire(self, channel: str, rate_per_second: float) -> float:
        """Always allow sending immediately."""
        return 0.0

"""Built-in Redis support, implemented with the standard library only."""

from syntasks.redis.broker import (
    BaseRedisBroker,
    RedisListBroker,
    RedisPubSubBroker,
    RedisStreamBroker,
)
from syntasks.redis.client import Pipeline, PubSub, PubSubMessage, Redis
from syntasks.redis.connection import Connection, ConnectionOptions
from syntasks.redis.errors import (
    AuthenticationError,
    MasterNotFoundError,
    ProtocolError,
    RedisConnectionError,
    RedisError,
    RedisTimeoutError,
    ResponseError,
)
from syntasks.redis.pool import ConnectionPool, SentinelConnectionPool
from syntasks.redis.result_backend import RedisResultBackend

__all__ = [
    "AuthenticationError",
    "BaseRedisBroker",
    "Connection",
    "ConnectionOptions",
    "ConnectionPool",
    "MasterNotFoundError",
    "Pipeline",
    "ProtocolError",
    "PubSub",
    "PubSubMessage",
    "Redis",
    "RedisConnectionError",
    "RedisError",
    "RedisListBroker",
    "RedisPubSubBroker",
    "RedisResultBackend",
    "RedisStreamBroker",
    "RedisTimeoutError",
    "ResponseError",
    "SentinelConnectionPool",
]

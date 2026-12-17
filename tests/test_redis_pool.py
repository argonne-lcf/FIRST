"""The gateway's Redis pool waits for a free connection instead of failing, and
its commands and subscriptions ride out a Redis restart."""

import asyncio
import time
from typing import AsyncGenerator, cast
from urllib.parse import urlparse

import pytest
from redis.asyncio import BlockingConnectionPool
from redis.exceptions import BusyLoadingError
from redis.exceptions import ConnectionError as RedisConnectionError

from first_gateway import Settings
from first_gateway.database.redis.pubsub import Channel, RedisPubSub

HOLD_SEC = 0.2  # each BLPOP on an empty key keeps its connection this long


def _settings(max_connections: int, timeout: float) -> Settings:
    return Settings().model_copy(
        update={"redis_max_connections": max_connections, "redis_pool_timeout": timeout}
    )


async def _hold(redis_key: str, settings: Settings, users: int) -> None:
    redis = settings.build_redis()
    try:
        await asyncio.gather(
            *(redis.blpop([redis_key], timeout=HOLD_SEC) for _ in range(users))
        )
    finally:
        await redis.aclose()


def test_pool_is_bounded_and_blocking() -> None:
    redis = _settings(7, 1.5).build_redis()
    pool = redis.connection_pool
    assert isinstance(pool, BlockingConnectionPool)
    assert pool.max_connections == 7
    assert pool.timeout == 1.5


async def test_more_users_than_connections_wait_instead_of_failing() -> None:
    # 6 concurrent calls on 2 connections: three rounds of HOLD_SEC, no errors.
    start = time.perf_counter()
    await _hold("test:redis-pool:wait", _settings(2, 5.0), users=6)
    assert time.perf_counter() - start >= 3 * HOLD_SEC * 0.9


async def test_wait_is_bounded_by_pool_timeout() -> None:
    with pytest.raises(RedisConnectionError, match="No connection available"):
        await _hold("test:redis-pool:timeout", _settings(1, HOLD_SEC / 4), users=2)


# ---------------------------------------------------------------------------
# Riding out a Redis restart: retries, LOADING, pub/sub resubscribe
# ---------------------------------------------------------------------------

LOADING_REPLY = b"-LOADING Redis is loading the dataset in memory\r\n"


class _FlakyProxy:
    """TCP forwarder to the test Redis that can play a restarting server:
    `down()` drops every connection and refuses new ones; `loading` answers
    every request with LOADING instead of forwarding it."""

    def __init__(self, target_host: str, target_port: int) -> None:
        self.target = (target_host, target_port)
        self.loading = False
        self.port = 0
        self._server: asyncio.Server | None = None
        self._writers: set[asyncio.StreamWriter] = set()

    async def up(self) -> None:
        self._server = await asyncio.start_server(self._handle, "127.0.0.1", self.port)
        self.port = self._server.sockets[0].getsockname()[1]

    async def down(self) -> None:
        assert self._server is not None
        self._server.close()
        for w in list(self._writers):
            w.close()
        await self._server.wait_closed()
        self._server = None

    async def _handle(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        self._writers.add(writer)
        up_reader, up_writer = await asyncio.open_connection(*self.target)
        self._writers.add(up_writer)

        async def pump(src: asyncio.StreamReader, dst: asyncio.StreamWriter) -> None:
            try:
                while chunk := await src.read(65536):
                    if self.loading and dst is up_writer:
                        writer.write(LOADING_REPLY)
                    else:
                        dst.write(chunk)
                    await dst.drain()
            except (ConnectionError, OSError):
                pass
            finally:
                writer.close()
                up_writer.close()

        await asyncio.gather(pump(reader, up_writer), pump(up_reader, writer))
        self._writers.discard(writer)
        self._writers.discard(up_writer)


@pytest.fixture
async def proxy() -> AsyncGenerator[_FlakyProxy, None]:
    url = urlparse(Settings().redis_url)
    p = _FlakyProxy(url.hostname or "localhost", url.port or 6379)
    await p.up()
    try:
        yield p
    finally:
        if p._server is not None:
            await p.down()


def _via(proxy: _FlakyProxy, **update: object) -> Settings:
    url = urlparse(Settings().redis_url)
    return Settings().model_copy(
        update={
            "redis_url": url._replace(netloc=f"127.0.0.1:{proxy.port}").geturl(),
            **update,
        }
    )


def test_connections_carry_retry_and_health_check() -> None:
    redis = Settings().build_redis()
    kwargs = redis.connection_pool.connection_kwargs
    retry = kwargs["retry"]
    assert retry.get_retries() == 10
    assert BusyLoadingError in retry._supported_errors
    assert kwargs["health_check_interval"] == 10.0


async def test_command_waits_out_a_restart(proxy: _FlakyProxy) -> None:
    redis = _via(proxy).build_redis()
    try:
        await redis.set("test:redis-pool:restart", "before")
        await proxy.down()  # the pooled connection dies with the old server
        restart = asyncio.create_task(asyncio.sleep(1.0))
        restart.add_done_callback(lambda _: asyncio.ensure_future(proxy.up()))
        start = time.perf_counter()
        assert await redis.get("test:redis-pool:restart") == "before"
        assert time.perf_counter() - start >= 0.9
    finally:
        await redis.aclose()


async def test_command_retries_while_server_is_loading(proxy: _FlakyProxy) -> None:
    redis = _via(proxy).build_redis()
    try:
        await redis.set("test:redis-pool:loading", "ok")
        proxy.loading = True
        asyncio.get_running_loop().call_later(1.0, setattr, proxy, "loading", False)
        assert await redis.get("test:redis-pool:loading") == "ok"
    finally:
        await redis.aclose()


async def test_retries_are_bounded(proxy: _FlakyProxy) -> None:
    redis = _via(
        proxy,
        redis_retries=3,
        redis_retry_backoff_base=0.01,
        redis_retry_backoff_cap=0.05,
    ).build_redis()
    try:
        await redis.ping()
        await proxy.down()
        with pytest.raises(RedisConnectionError):
            await asyncio.wait_for(redis.ping(), timeout=5)
    finally:
        await redis.aclose()


async def test_pubsub_resubscribes_and_announces_it(proxy: _FlakyProxy) -> None:
    redis = _via(proxy).build_redis()
    publisher = Settings().build_redis()
    events = cast(
        AsyncGenerator[tuple[Channel, str], None],
        RedisPubSub(redis).subscribe(Channel.replica_started),
    )
    try:
        assert await anext(events) == (Channel.replica_started, "")  # subscribed
        await proxy.down()
        await proxy.up()
        # The retry policy reconnects and resubscribes; the confirmation tells
        # the consumer it may have missed messages while disconnected.
        assert await asyncio.wait_for(anext(events), timeout=10) == (
            Channel.replica_started,
            "",
        )
        await publisher.publish(Channel.replica_started.value, "hello")
        assert await asyncio.wait_for(anext(events), timeout=5) == (
            Channel.replica_started,
            "hello",
        )
    finally:
        await events.aclose()
        await publisher.aclose()
        await redis.aclose()

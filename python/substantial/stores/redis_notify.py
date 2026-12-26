"""The notifications behind the waiting listings of the Redis store."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from typing import Any

from redis.asyncio import Redis

from substantial.stores.retry import Transient
from substantial.stores.waiting import CONNECT_TIMEOUT, Subscription

# A subscription silent this long gets a PING; one silent twice as long is lost.
PING_EVERY = 10.0


class Notifications(Subscription):
    """The subscription to the channel of the namespace, where every create, compare-and-set and
    delete publishes its key."""

    def __init__(
        self,
        primary: Callable[[], Awaitable[Any]],
        lost: Callable[[Any], None],
        client: Callable[[Any], Redis],
        channel: str,
        sharded: bool,
    ) -> None:
        super().__init__(channel, self._subscribed)
        # A refusal is checked at open, so here it is a server that changed, which may change back.
        self._subscribed_once = True
        self._primary = primary
        self._lost = lost
        self._client = client
        self._subscribe = "SSUBSCRIBE" if sharded else "SUBSCRIBE"
        self._message = b"smessage" if sharded else b"message"

    async def _subscribed(self, ready: Callable[[], None]) -> None:
        primary = None
        client = None
        try:
            async with asyncio.timeout(2 * CONNECT_TIMEOUT):
                primary = await self._primary()
            client = self._client(primary)
            await self._messages(await client.connection_pool.get_connection(), ready)
        except Exception:
            if primary is not None:
                self._lost(primary)
            raise
        finally:
            if client is not None:
                await client.aclose()

    async def _messages(self, conn: Any, ready: Callable[[], None]) -> None:
        await conn.send_command(self._subscribe, self._channel)
        reply = await conn.read_response(timeout=CONNECT_TIMEOUT)
        if not reply or reply[0] != self._subscribe.lower().encode():
            raise Transient(f"{self._subscribe} {self._channel} answered {reply!r}")
        ready()
        pinged = False
        while True:
            message = await conn.read_response(timeout=PING_EVERY)
            if message is None:
                if pinged:
                    raise Transient(f"the subscription answered no PING in {PING_EVERY} s")
                await conn.send_command("PING")
                pinged = True
            elif message[0] == self._message:
                self.wake([message[2].decode()])
            elif message[0] == b"pong":
                pinged = False
            else:
                # An unsubscribe the server sent, as when the slot moved to another node.
                raise Transient(f"the subscription ended with {message!r}")

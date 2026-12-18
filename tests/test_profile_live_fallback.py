import asyncio
import json
from types import SimpleNamespace
from unittest.mock import AsyncMock

import httpx
import pytest

from app.infrastructure.checkers import tiktok as tt


def test_avatar_stream_stops_and_closes_at_profile_limit(monkeypatch):
    class Oversized(httpx.AsyncByteStream):
        closed = False

        async def __aiter__(self):
            for _ in range(65):
                yield b"x" * 32768
            pytest.fail("continued reading an oversized profile")

        async def aclose(self):
            self.closed = True

    async def run():
        stream = Oversized()
        transport = httpx.MockTransport(lambda request: httpx.Response(200, stream=stream))
        async with httpx.AsyncClient(transport=transport) as client:
            monkeypatch.setattr(tt, "_profile_http", lambda: client)
            assert await tt.fetch_tiktok_profile("creator") is None
            assert stream.closed
    asyncio.run(run())


@pytest.mark.parametrize("identity,room,alive,expected", [
    ("creator", "123456789", True, "123456789"),
    ("other", "123456789", True, None),
    ("creator", "123456789", False, None),
    ("creator", "", True, None),
    ("creator", "-1", True, None),
    ("creator", "9" * 21, True, None),
    ("creator", "123456789", 1, None),
])
def test_profile_fallback_requires_identity_and_alive_room(monkeypatch, identity, room, alive, expected):
    state = {"__DEFAULT_SCOPE__": {"webapp.user-detail": {"userInfo": {"user": {
        "uniqueId": identity, "roomId": room}}}}}
    html = '<script id="__UNIVERSAL_DATA_FOR_REHYDRATION__" type="application/json">' + json.dumps(state) + '</script>'
    client = httpx.AsyncClient(transport=httpx.MockTransport(lambda request: httpx.Response(200, text=html)))
    monkeypatch.setattr(tt, "_profile_http", lambda: client)
    web = SimpleNamespace(fetch_is_live=AsyncMock(return_value=alive))

    async def run():
        try:
            assert await tt._confirmed_profile_live(web, "creator") == expected
        finally:
            await client.aclose()
    asyncio.run(run())


@pytest.mark.parametrize("status,body", [
    (403, "forbidden"),
    (200, "not a profile"),
    (200, '<script id="__UNIVERSAL_DATA_FOR_REHYDRATION__" type="application/json">{invalid}</script>'),
    (200, "x" * (2 * 1024 * 1024 + 1)),
], ids=["forbidden", "missing-script", "invalid-json", "oversized"])
def test_profile_fallback_does_not_confirm_on_bad_response(monkeypatch, status, body):
    client = httpx.AsyncClient(transport=httpx.MockTransport(lambda request: httpx.Response(status, text=body)))
    monkeypatch.setattr(tt, "_profile_http", lambda: client)
    web = SimpleNamespace(fetch_is_live=AsyncMock(return_value=True))

    async def run():
        try:
            assert await tt._confirmed_profile_live(web, "creator") is None
            web.fetch_is_live.assert_not_awaited()
        finally:
            await client.aclose()
    asyncio.run(run())


def test_profile_fallback_preserves_cancellation(monkeypatch):
    state = {"__DEFAULT_SCOPE__": {"webapp.user-detail": {"userInfo": {"user": {
        "uniqueId": "creator", "roomId": "123456789"}}}}}
    html = '<script id="__UNIVERSAL_DATA_FOR_REHYDRATION__" type="application/json">' + json.dumps(state) + '</script>'
    client = httpx.AsyncClient(transport=httpx.MockTransport(lambda request: httpx.Response(200, text=html)))
    monkeypatch.setattr(tt, "_profile_http", lambda: client)
    web = SimpleNamespace(fetch_is_live=AsyncMock(side_effect=asyncio.CancelledError))

    async def run():
        try:
            with pytest.raises(asyncio.CancelledError):
                await tt._confirmed_profile_live(web, "creator")
        finally:
            await client.aclose()
    asyncio.run(run())

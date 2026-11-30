import asyncio
from unittest.mock import AsyncMock

import pytest


@pytest.mark.parametrize("user,expected", [
    ({"uniqueId": "RYU.XYRO", "avatarLarger": "https://cdn.example/a.jpg"}, "https://cdn.example/a.jpg"),
    ({"uniqueId": "ryu.xyro", "avatarLarger": "", "avatarMedium": "https://cdn.example/b.jpg"}, "https://cdn.example/b.jpg"),
    ({"uniqueId": "someoneelse", "avatarLarger": "https://cdn.example/a.jpg"}, None),
    ({"uniqueId": "ryu.xyro", "avatarLarger": "http://cdn.example/a.jpg"}, None),
    ({"uniqueId": "ryu.xyro", "avatarLarger": {"url": "https://cdn.example/a.jpg"}}, None),
])
def test_avatar_fallback_checks_identity_and_closes_client(monkeypatch, user, expected):
    from app.infrastructure.checkers import tiktok

    client = type("Client", (), {})()
    client.close = AsyncMock()
    monkeypatch.setattr(tiktok, "fetch_tiktok_profile", AsyncMock(return_value=None))
    monkeypatch.setattr(tiktok, "TikTokWebClient", lambda **kwargs: client)
    monkeypatch.setattr(tiktok.FetchRoomIdAPIRoute, "fetch_user_room_data", AsyncMock(return_value={"data": {"user": user}}))
    result = asyncio.run(tiktok.TikTokProfilePort().fetch("@ryu.xyro"))
    assert (result or {}).get("avatar_url") == expected
    client.close.assert_awaited_once()


def test_avatar_fallback_closes_client_on_error(monkeypatch):
    from app.infrastructure.checkers import tiktok
    client = type("Client", (), {})()
    client.close = AsyncMock()
    monkeypatch.setattr(tiktok, "fetch_tiktok_profile", AsyncMock(return_value=None))
    monkeypatch.setattr(tiktok, "TikTokWebClient", lambda **kwargs: client)
    monkeypatch.setattr(tiktok.FetchRoomIdAPIRoute, "fetch_user_room_data", AsyncMock(side_effect=ValueError()))
    assert asyncio.run(tiktok.TikTokProfilePort().fetch("ryu.xyro")) is None
    client.close.assert_awaited_once()

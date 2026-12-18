"""TikTok status checks — TikTokLive lib, only what the notifier needs.

We need exactly two facts per creator:
  1. is_live: bool (from the TikTok user-room response)
  2. room_id: stable id of the current live session, when provided, for dedup

Plus, rarely: profile identity (canonical name, numeric id, avatar) for
rename-follow and auto avatars — one shared page fetch, best-effort.
"""
import asyncio
import json
import logging
import re
import time
from dataclasses import dataclass
from typing import Optional

import httpx
from TikTokLive.client.web.web_client import TikTokWebClient
from TikTokLive.client.web.routes.fetch_room_id_api import FetchRoomIdAPIRoute
from TikTokLive.client.errors import AgeRestrictedError, UserNotFoundError  # type: ignore

logger = logging.getLogger(__name__)

from ...config import get_settings as _get_settings
from ...domain.live_title import title_eligibility

try:
    _settings = _get_settings()
except Exception:
    _settings = None

_session_logged = False
PROFILE_FALLBACK_TIMEOUT_SECONDS = 5.0


def _room_text(room):
    """Use only stream metadata, never profile text or chat messages."""
    first = None
    for key in ("title", "description", "desc", "introduction"):
        value = room.get(key)
        if isinstance(value, str) and value.strip():
            if title_eligibility(value) == "match":
                return value.strip()
            first = first or value.strip()
    return first


@dataclass
class LiveInfo:
    is_live: bool
    room_id: Optional[str] = None
    username: str = ""
    error: Optional[str] = None  # "not_found" when the handle looks renamed/deleted
    live_title: Optional[str] = None


_PROFILE_RE = re.compile(
    rb'<script id="__UNIVERSAL_DATA_FOR_REHYDRATION__" type="application/json">(.*?)</script>',
    re.S,
)
_profile_client: httpx.AsyncClient | None = None


def _profile_http() -> httpx.AsyncClient:
    """One shared client for rare profile-page fetches (identity + avatar)."""
    global _profile_client
    if _profile_client is None:
        _profile_client = httpx.AsyncClient(
            headers={
                "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
                "(KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36",
                "Accept-Language": "en-US,en;q=0.9",
            },
            follow_redirects=True,
            timeout=15,
            limits=httpx.Limits(max_connections=2, max_keepalive_connections=2, keepalive_expiry=30),
        )
    return _profile_client


async def _profile_user(clean: str) -> dict:
    async with asyncio.timeout(12):
        async with _profile_http().stream("GET", f"https://www.tiktok.com/@{clean}") as response:
            response.raise_for_status()
            data = bytearray()
            async for chunk in response.aiter_bytes(chunk_size=32768):
                if len(data) + len(chunk) > 2 * 1024 * 1024:
                    return {}
                data.extend(chunk)
    match = _PROFILE_RE.search(data)
    if not match:
        return {}
    state = match.group(1)
    del match, data
    return json.loads(state)["__DEFAULT_SCOPE__"]["webapp.user-detail"]["userInfo"]["user"]


async def fetch_tiktok_profile(handle: str) -> dict | None:
    """Profile page -> {unique_id, user_id, avatar_url}. None on block/fail.

    Never raises. One request serves rename-checks, id anchoring and avatars.
    """
    try:
        user = await _profile_user(handle.strip().lstrip("@").lower())
        uid = str(user.get("uniqueId") or "").strip().lower()
        if not uid:
            return None
        nid = str(user.get("id") or "").strip() or None
        av = str(user.get("avatarLarger") or "").strip() or None
        if av and not av.startswith("http"):
            av = None
        return {"unique_id": uid, "user_id": nid, "avatar_url": av}
    except Exception:
        return None


async def close_profile_client():
    """Release the process-owned profile pool on application shutdown."""
    global _profile_client
    if _profile_client is not None:
        await _profile_client.aclose()
        _profile_client = None


async def _confirmed_profile_live(web, clean: str) -> str | None:
    """Require a matching public profile and an independently alive room.

    A missing room, stale profile, blocked page or failed alive check is
    inconclusive. It never establishes that a creator is offline.
    """
    try:
        user = await _profile_user(clean)
        if not isinstance(user.get("uniqueId"), str) or user["uniqueId"].lower() != clean:
            return None
        room = str(user.get("roomId") or "")
        if not room.isascii() or not room.isdecimal() or len(room) > 20 or int(room) <= 0:
            return None
        alive = await asyncio.wait_for(web.fetch_is_live(room_id=int(room)), timeout=10)
        return room if alive is True else None
    except Exception as exc:
        logger.info("tiktok profile live fallback unavailable user=%s err=%s", clean, type(exc).__name__)
        return None


async def _apply_auth(web):
    """Attach best-available cookies. Returns mode string for logging."""
    global _session_logged
    mode = "anonymous"
    try:
        from .cookies import get_cookies

        auto = await get_cookies()
        for k, v in auto.items():
            try:
                web.cookies.set(k, v, domain=".tiktok.com")
            except Exception:
                pass
        if auto:
            mode = f"auto-cookies ({','.join(sorted(auto.keys()))})"
    except Exception as e:
        logger.debug(f"cookie provider err={type(e).__name__}")
    if mode == "anonymous":
        sid = (getattr(_settings, "TIKTOK_SESSION_ID", "") or "").strip()
        if sid:
            try:
                web.set_session(sid, None)
                mode = "session"
            except Exception as e:
                logger.warning(f"tiktok auth: set_session failed err={type(e).__name__}")
    if not _session_logged:
        logger.info(f"tiktok auth: {mode} mode")
        _session_logged = True
    return mode


class TikTokChecker:
    """Fixed-size pool of HTTP-only clients, independent of creator count.

    A slot is exclusively leased for the whole status/room-id check. The
    account is passed to each route, so no per-account clients, locks, or
    websocket/event machinery need to survive a check. Acquire BEFORE
    allocating: concurrent manual checks cannot inflate the pool.
    """

    def __init__(self, pool_size: int = 2):
        if not 1 <= pool_size <= 4:
            raise ValueError("TikTok pool size must be between 1 and 4")
        self._clients: list[TikTokWebClient | None] = [None] * pool_size
        self._available: asyncio.Queue[int] = asyncio.Queue(maxsize=pool_size)
        for slot in range(pool_size):
            self._available.put_nowait(slot)
        self._close_lock = asyncio.Lock()
        self._closing = False
        self._restricted_titles: dict[str, tuple[str, float]] = {}

    def start(self) -> None:
        """Allow a new lifespan after the previous one was fully closed."""
        if self._closing:
            if any(self._clients) or self._available.qsize() != len(self._clients):
                raise RuntimeError("TikTok checker is still closing")
            self._available = asyncio.Queue(maxsize=len(self._clients))
            for slot in range(len(self._clients)):
                self._available.put_nowait(slot)
            self._close_lock = asyncio.Lock()
            self._closing = False

    def pool_status(self) -> dict:
        return {"capacity": len(self._clients),
                "allocated": sum(c is not None for c in self._clients),
                "in_use": len(self._clients) - self._available.qsize(),
                "closing": self._closing}

    def evict_missing(self, alive: set[str]) -> int:
        missing = self._restricted_titles.keys() - alive
        for handle in missing:
            self.drop(handle)
        return len(missing)

    def drop(self, clean: str) -> None:
        self._restricted_titles.pop(clean, None)

    async def aclose(self) -> None:
        """Drain active leases and close every allocated client, once.

        Waiters recheck _closing after acquiring and return without issuing
        requests. No fire-and-forget close tasks or replacement-client churn.
        """
        async with self._close_lock:
            self._closing = True
            held = []
            try:
                for _ in self._clients:
                    held.append(await self._available.get())
                errors = []
                for slot, client in enumerate(self._clients):
                    if client is not None:
                        try:
                            await client.close()
                            self._clients[slot] = None
                        except Exception as exc:
                            errors.append(exc)
                if errors:
                    raise errors[0]
            finally:
                for slot in held:
                    self._available.put_nowait(slot)
                self._restricted_titles.clear()

    async def is_live(self, username: str) -> LiveInfo:
        clean = username.strip().lstrip("@").lower()
        if self._closing:
            return LiveInfo(is_live=False, username=clean, error="check_failed")
        slot = await self._available.get()
        try:
            if self._closing:
                return LiveInfo(is_live=False, username=clean, error="check_failed")
            client = self._clients[slot]
            if client is None:
                client = TikTokWebClient(httpx_kwargs={
                    "timeout": 12,
                    "limits": httpx.Limits(max_connections=1, max_keepalive_connections=1, keepalive_expiry=30),
                })
                self._clients[slot] = client
            # Refresh auth in the exclusively leased slot. A cancelled first
            # check must not leave a permanently unauthenticated cached client.
            await _apply_auth(client)
            referer = f"https://www.tiktok.com/@{clean}/live"
            client.params.update(referer=referer, root_referer=referer)
            try:
                data = await asyncio.wait_for(
                    FetchRoomIdAPIRoute.fetch_user_room_data(client, clean), timeout=12,
                )
                payload = data["data"]
                status = payload["liveRoom"]["status"]
                user = payload.get("user") or {}
                identity = user.get("uniqueId")
                if identity is not None and (not isinstance(identity, str) or identity.lower() != clean):
                    raise ValueError("creator identity mismatch")
                # The upstream library treats every value except 4 as LIVE.
                # Unknown/malformed statuses must not trigger notifications.
                if type(status) is not int or status not in (2, 4):
                    raise ValueError("unrecognized live status")
                live = status == 2
            except (UserNotFoundError, json.JSONDecodeError) as exc:
                if isinstance(exc, UserNotFoundError):
                    reason = "live_unavailable"
                    logger.info("tiktok live unavailable user=%s reason=user_not_found_ambiguous", clean)
                else:
                    reason = "check_failed"
                    body = exc.doc.lstrip()
                    kind = "empty" if not body else (
                        "html" if body[:32].lower().startswith(("<!doctype", "<html")) else "other"
                    )
                    logger.info("tiktok check failed user=%s err=invalid_json body_kind=%s", clean, kind)
                try:
                    room = await asyncio.wait_for(_confirmed_profile_live(client, clean),
                                                  timeout=PROFILE_FALLBACK_TIMEOUT_SECONDS)
                except TimeoutError:
                    logger.info("tiktok profile live fallback unavailable user=%s err=timeout", clean)
                    room = None
                if room is not None:
                    logger.info("tiktok live recovered user=%s source=profile_alive", clean)
                    user = {"roomId": room}
                    payload = {"liveRoom": {}}
                    identity = clean
                    live = True
                else:
                    return LiveInfo(is_live=False, username=clean, error=reason)
            except Exception as e:
                logger.info(f"tiktok check failed user={clean} err={type(e).__name__}")
                return LiveInfo(is_live=False, username=clean, error="check_failed")
            if not live:
                self.drop(clean)
                return LiveInfo(is_live=False, username=clean)
            # A failed room-id lookup must preserve the confirmed LIVE result.
            room_id = f"live-{clean}"
            rid = str(user.get("roomId") or "")
            if rid.isdecimal() and int(rid) > 0:
                room_id = rid
            result = LiveInfo(is_live=True, room_id=room_id, username=clean)
            mode = getattr(_settings, "TIKTOK_LIVE_TITLE_MODE", "observe")
            if mode == "off":
                return result
            # The status response can already carry a verified title.
            primary_title = _room_text(payload["liveRoom"]) if identity and rid == room_id else None
            if primary_title and (mode == "observe" or title_eligibility(primary_title) == "match"):
                result.live_title = primary_title
                return result
            restriction = self._restricted_titles.get(clean)
            if (mode == "observe" and restriction and restriction[0] == room_id
                    and time.monotonic() < restriction[1]):
                return result
            title = primary_title
            try:
                room = await asyncio.wait_for(client.fetch_room_info(unique_id=clean), timeout=10)
                room_identity = str(room.get("id_str") or room.get("id") or "") if isinstance(room, dict) else ""
                valid_room = (room_identity.isdecimal() and room.get("status") == 2
                              and (room_id == f"live-{clean}" or room_id == room_identity))
                value = _room_text(room) if valid_room else None
                if isinstance(value, str) and value.strip():
                    title = value.strip()
            except Exception as e:
                logger.info("tiktok live title unavailable user=%s err=%s", clean, type(e).__name__)
                if isinstance(e, AgeRestrictedError) and mode == "observe" and room_id == rid:
                    # Short, bounded negative cache for optional metadata only.
                    if clean not in self._restricted_titles and len(self._restricted_titles) >= 64:
                        del self._restricted_titles[next(iter(self._restricted_titles))]
                    self._restricted_titles[clean] = (room_id, time.monotonic() + 600)
            if title is None:
                try:
                    data = await asyncio.wait_for(FetchRoomIdAPIRoute.fetch_user_room_data(client, clean), timeout=10)
                    payload = data.get("data") or {}
                    user, live_room = payload.get("user") or {}, payload.get("liveRoom") or {}
                    identity = str(user.get("uniqueId") or "").lower()
                    room_identity = str(user.get("roomId") or "")
                    if (identity == clean and room_identity.isdecimal() and live_room.get("status") == 2
                            and (room_id == f"live-{clean}" or room_identity == room_id)):
                        value = _room_text(live_room)
                        if isinstance(value, str) and value.strip():
                            title = value.strip()
                except Exception as e:
                    logger.info("tiktok title fallback unavailable user=%s err=%s", clean, type(e).__name__)
            return LiveInfo(is_live=True, room_id=room_id, username=clean, live_title=title)
        except Exception as e:
            logger.warning(f"tiktok error user={clean} err={type(e).__name__}")
            return LiveInfo(is_live=False, username=clean, error="check_failed")
        finally:
            self._available.put_nowait(slot)


checker = TikTokChecker()


class TikTokLivePort:
    """domain LiveChecker over the shared warm-client checker.

    Error mapping is exact-legacy: "not_found" stays distinct, any other
    error string is inconclusive (never flips a card).
    """
    platform = "tiktok"
    fallback_room_prefix = "live-"

    async def check(self, handle: str):
        from ...domain.result import from_legacy
        info = await checker.is_live(handle)
        return from_legacy(info.is_live, getattr(info, "error", None),
                           handle, getattr(info, "room_id", None), getattr(info, "live_title", None))

    def drop(self, handle: str) -> None:
        checker.drop(handle)


class TikTokProfilePort:
    """domain ProfileLookup over the shared profile-page fetch."""
    async def fetch(self, handle: str) -> dict | None:
        profile = await fetch_tiktok_profile(handle)
        clean = handle.strip().lstrip("@").lower()
        if profile and profile.get("unique_id") == clean and profile.get("avatar_url"):
            logger.info("tiktok avatar user=%s source=profile result=available", clean)
            return profile
        reason = ("profile_unavailable" if not profile else
                  "identity_mismatch" if profile.get("unique_id") != clean else "avatar_missing")
        logger.info("tiktok avatar user=%s source=profile result=%s", clean, reason)
        # Only use the user-room response for the avatar, not rename tracking:
        # it must explicitly identify the requested handle.
        client = None
        try:
            client = TikTokWebClient(httpx_kwargs={"timeout": 10})
            data = await asyncio.wait_for(FetchRoomIdAPIRoute.fetch_user_room_data(client, clean), timeout=12)
            user = (data.get("data") or {}).get("user") or {}
            if str(user.get("uniqueId") or "").strip().lower() != clean:
                logger.info("tiktok avatar user=%s source=user_room result=identity_unverified", clean)
                return None
            for key in ("avatarLarger", "avatarMedium", "avatarThumb"):
                avatar = user.get(key)
                if isinstance(avatar, str) and avatar.startswith("https://"):
                    logger.info("tiktok avatar user=%s source=user_room result=available", clean)
                    return {"unique_id": clean, "user_id": None, "avatar_url": avatar}
            logger.info("tiktok avatar user=%s source=user_room result=avatar_missing", clean)
        except Exception as e:
            logger.info("tiktok avatar user=%s source=user_room result=error error_type=%s", clean, type(e).__name__)
        finally:
            if client is not None:
                await client.close()
        return None

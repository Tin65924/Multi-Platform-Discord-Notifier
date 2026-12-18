"""Observe public TikTok embeds; publish only independently dated, claimed videos."""
import asyncio
import json
import logging
import math
import re
import time
from collections import Counter
from email.utils import parsedate_to_datetime

import httpx
from sqlalchemy import or_, select, update
from sqlalchemy.exc import IntegrityError

from .config import get_settings
from .domain.live_title import upload_eligibility
from .infrastructure.persistence.database import async_session
from .infrastructure.persistence.models import GlobalSettings, Subscription, UploadNotice
from .infrastructure.notify.discord import discord_mention
from .schemas import DISCORD_WEBHOOK_RE

log = logging.getLogger(__name__)
settings = get_settings()
ROOT = "https://www.tiktok.com"
PERIOD = 300
MAX_AGE = 900
MAX_BYTES = 2 * 1024 * 1024
HANDLE = re.compile(r"[A-Za-z0-9._]{1,32}")
VIDEO = re.compile(r"[1-9][0-9]{14,19}")


class TikTokPace:
    """Share a cooldown across scheduled feed and video lookups only."""
    def __init__(self):
        self.next_start = 0.0
        self.backoff = 15
        self.limited = 0
        self.bad_requests = {}

    def eligible(self, creator, now):
        # Only repeated HTTP 400s qualify. Allow at most one skipped round,
        # never penalize a replacement account or a pending date/retry.
        sub_id, handle, checkpoint = creator
        key = (sub_id, handle)
        failures, skip_until = self.bad_requests.get(key, (0, 0))
        if failures < 3 or now >= skip_until:
            return True
        prior = json.loads(checkpoint) if checkpoint else {}
        if prior.get("pending"):
            return True
        self.bad_requests[key] = (2, 0)  # one skipped round per failed attempt
        return False

    def feed_result(self, sub_id, handle, reason):
        key = (sub_id, handle)
        if reason == "http_400":
            failures = self.bad_requests.get(key, (0, 0))[0]
            self.bad_requests[key] = (min(3, failures + 1), time.monotonic() + PERIOD * 1.5)
        else:
            self.bad_requests.pop(key, None)

    async def wait(self, interval):
        delay = self.next_start - time.monotonic()
        if delay > 0:
            await asyncio.sleep(delay)
        self.next_start = time.monotonic() + interval

    async def response(self, response):
        if response.request.url.host != "www.tiktok.com":
            return
        if response.status_code != 429:
            if response.is_success:
                self.backoff = 15
            return
        self.limited += 1
        value = response.headers.get("Retry-After", "")
        try:
            seconds = int(value) if value.isdecimal() else parsedate_to_datetime(value).timestamp() - time.time()
            seconds = min(seconds, 86400)
        except (ValueError, TypeError, OverflowError, OSError):
            seconds = 0
        delay = max(self.backoff, seconds)
        self.backoff = min(30, self.backoff * 2)
        self.next_start = time.monotonic() + delay
        log.warning("TikTok upload checks rate limited, waiting %.1fs", delay)


async def page(client, path, script):
    async with asyncio.timeout(12):
        async with client.stream("GET", ROOT + path) as r:
            r.raise_for_status()
            data = bytearray()
            async for chunk in r.aiter_bytes(chunk_size=32768):
                if len(data) + len(chunk) > MAX_BYTES:
                    raise ValueError("page too large")
                data.extend(chunk)
    match = re.search(rb'<script\b[^>]*\bid="' + script + rb'"[^>]*>(.*?)</script>', data, re.S)
    if not match:
        raise ValueError("missing page state")
    raw = match[1]
    del match, data
    return json.loads(raw)


def feed(state, handle):
    row = state["source"]["data"]["/embed/@" + handle]
    user = row["userInfo"]
    owner = str(user["id"])
    if (row["isReady"] is not True or row["isError"] is not False
            or user["privateAccount"] is not False or user["uniqueId"].lower() != handle
            or not owner.isdecimal()):
        raise ValueError("unconfirmed profile")
    videos = row["videoList"]
    if not isinstance(videos, list) or len(videos) > 20:
        raise ValueError("unexpected feed")
    ids = []
    for item in videos:
        vid = item["id"]
        if not VIDEO.fullmatch(vid) or item["authorUniqueId"].lower() != handle:
            raise ValueError("unexpected video")
        if item["privateItem"] is False and vid not in ids:
            ids.append(vid)
    return owner, ids


def verified_item(state, handle, owner, vid):
    detail = state["__DEFAULT_SCOPE__"]["webapp.video-detail"]
    item = detail["itemInfo"]["itemStruct"]
    if (detail.get("statusCode", 0) != 0 or item["id"] != vid
            or item["author"]["uniqueId"].lower() != handle
            or str(item["author"]["id"]) != owner or item.get("privateItem") is True):
        raise ValueError("unconfirmed video")
    return item


class MissingPlaytopia(ValueError):
    """A verified post has no qualifying Playtopia text."""


_UNLOADED = object()


async def advance(sub_id, handle, owner, ids, now, mode, old=_UNLOADED):
    """Commit the snapshot before any external effect. Only the CAS winner proceeds."""
    async with async_session() as db:
        identity = (Subscription.id == sub_id, Subscription.enabled.is_(True), Subscription.track_uploads.is_(True),
                    Subscription.platform == "tiktok", Subscription.tiktok_username == handle,
                    or_(Subscription.tiktok_user_id.is_(None), Subscription.tiktok_user_id == owner))
        # The production sweep reads all checkpoints with the roster. An edit or
        # overlapping sweep can invalidate that snapshot during the HTTP fetch.
        for _ in range(2):
            if old is _UNLOADED:
                row = (await db.execute(select(Subscription.upload_checkpoint).where(*identity))).first()
                if row is None:
                    return None
                old = row[0]
            prior = json.loads(old) if old else {}
            if now <= prior.get("at", 0):
                return None
            continuing = (prior.get("handle") == handle and prior.get("owner") == owner
                          and prior.get("mode") == mode and 0 < now - prior.get("at", 0) <= MAX_AGE)
            # An embed can still show the old feed after a new video is published.
            # Keep the start of continuous coverage across successful polls.
            baseline = prior.get("baseline", prior["at"]) if continuing else now
            if type(baseline) is not int or not 0 < baseline <= now:
                baseline = now
            pending = {}
            recent = []
            if continuing:
                pending = {vid: since for vid, since in prior.get("pending", {}).items()
                           if VIDEO.fullmatch(vid) and type(since) is int and 0 < now - since <= MAX_AGE}
                # Embed results can rotate pinned videos out and back in.
                # Keep only historical IDs, never skip an unresolved candidate.
                known = dict.fromkeys(prior.get("ids", []) + prior.get("recent", []))
                visible = set(ids)
                recent = [vid for vid in known if vid not in visible][:80]
                for vid in ids:
                    if vid not in known:
                        pending.setdefault(vid, prior["at"])
            # A bounded backlog keeps long-running failures from growing without limit.
            pending = dict(sorted(pending.items(), key=lambda item: item[1], reverse=True)[:100])
            checkpoint = dict(handle=handle, owner=owner, ids=ids, at=now, mode=mode, pending=pending,
                              baseline=baseline)
            if recent:
                checkpoint["recent"] = recent
            result = await db.execute(update(Subscription).where(
                *identity, Subscription.upload_checkpoint == old
            ).values(upload_checkpoint=json.dumps(checkpoint)))
            await db.commit()
            if result.rowcount == 1:
                return [(vid, since, min(baseline, since)) for vid, since in pending.items()] if continuing else None
            old = _UNLOADED
        return None


async def discard_pending(sub_id, handle, owner, mode, resolved):
    """Clear matching resolved entries together; keep concurrent changes."""
    async with async_session() as db:
        for _ in range(4):
            old = (await db.execute(select(Subscription.upload_checkpoint).where(
                Subscription.id == sub_id, Subscription.tiktok_username == handle,
                Subscription.enabled.is_(True), Subscription.track_uploads.is_(True)))).scalar_one_or_none()
            if not old:
                return
            checkpoint = json.loads(old)
            if checkpoint.get("owner") != owner or checkpoint.get("mode") != mode:
                return
            pending = checkpoint.get("pending", {})
            matches = [vid for vid, since in resolved if pending.get(vid) == since]
            if not matches:
                return
            for vid in matches:
                del pending[vid]
            result = await db.execute(update(Subscription).where(
                Subscription.id == sub_id, Subscription.upload_checkpoint == old
            ).values(upload_checkpoint=json.dumps(checkpoint)))
            await db.commit()
            if result.rowcount == 1:
                return


def destination(gs):
    if gs and gs.notifications_enabled is False:
        return None
    if settings.RELAY_URL:
        return settings.RELAY_URL if settings.RELAY_URL.startswith("https://") and settings.RELAY_SECRET.strip() else None
    url = settings.TIKTOK_UPLOAD_WEBHOOK_URL
    if not DISCORD_WEBHOOK_RE.fullmatch(url) or not url.startswith("https://discord.com/"):
        return None
    webhook_id = url.split("/")[-2]
    for live in (settings.DASHBOARD_WEBHOOK_URL, gs.webhook_url if gs else None):
        if live and (not DISCORD_WEBHOOK_RE.fullmatch(live) or live.split("/")[-2] == webhook_id):
            return None
    return url


async def post_upload(client, url, payload):
    if settings.RELAY_URL:
        # An older LIVE-only Worker rejects this envelope (no body secret).
        return await client.post(url, params={"wait": "true"},
                                 headers={"Authorization": "Bearer " + settings.RELAY_SECRET.strip()},
                                 json={"kind": "upload", "payload": payload})
    return await client.post(url, params={"wait": "true"}, json=payload)


async def notice(client, sub_id, handle, vid, published, mode):
    async with async_session() as db:
        sub = await db.get(Subscription, sub_id)
        if not sub or not sub.enabled or not sub.track_uploads or sub.platform != "tiktok" or sub.tiktok_username != handle:
            return "removed"
        url = destination(await db.get(GlobalSettings, 1)) if mode == "deliver" else None
        # A paused or unavailable destination is known not to have received a
        # request. Keep the candidate pending for the existing freshness window.
        if mode == "deliver" and not url:
            return "deferred"
        status = "claimed" if url else ("observed" if mode == "observe" else "suppressed")
        row = UploadNotice(video_id=vid, handle=handle, status=status)
        db.add(row)
        try:
            await db.commit()
        except IntegrityError:
            await db.rollback()
            row = await db.get(UploadNotice, vid)
            if row and row.handle == handle and row.status == "claimed":
                return "in_flight"
            if not row or row.handle != handle or not row.status.startswith("retry:") or not url:
                return "duplicate"
            try:
                retry_at = int(row.status[6:])
            except ValueError:
                return "duplicate"
            if time.time() < retry_at:
                return "rate_limited"
            # Rollback expired the subscription. Only reload it for a due retry.
            sub = await db.get(Subscription, sub_id)
            if not sub or not sub.enabled or not sub.track_uploads or sub.platform != "tiktok" or sub.tiktok_username != handle:
                return "removed"
            url = destination(await db.get(GlobalSettings, 1))
            if not url:
                return "deferred"
            old_status = row.status
            claimed = await db.execute(update(UploadNotice).where(
                UploadNotice.video_id == vid, UploadNotice.handle == handle,
                UploadNotice.status == old_status).values(status="claimed"))
            await db.commit()
            if claimed.rowcount != 1:
                return "in_flight"
        if not url:
            return status
        if not 0 <= time.time() - published <= MAX_AGE:
            row.status = "stale"
        else:
            try:
                # Only a numeric Discord user ID can create a real ping. Never
                # parse arbitrary text, roles, or @everyone from profile data.
                user_id = (sub.discord_user_id or "").strip()
                user_id = user_id if re.fullmatch(r"[0-9]{1,32}", user_id) else ""
                creator = discord_mention(user_id, sub.discord_username, f"@{handle}")
                response = await post_upload(client, url, {
                    "content": f"{creator} posted a TikTok: {ROOT}/@{handle}/video/{vid}",
                    "allowed_mentions": {"parse": [], **({"users": [user_id]} if user_id else {})},
                })
                if response.is_success:
                    row.status = "sent"
                elif response.status_code == 429 and (not settings.RELAY_URL or response.headers.get("x-relay-upstream") == "discord"):
                    try:
                        delay = float(response.headers.get("retry-after", PERIOD))
                        if not math.isfinite(delay) or delay < 0:
                            raise ValueError("invalid retry delay")
                    except (TypeError, ValueError, OverflowError):
                        delay = PERIOD
                    row.status = f"retry:{math.ceil(time.time() + max(1, min(delay, MAX_AGE)))}"
                elif response.status_code == 429:
                    row.status = "uncertain"
                elif response.is_client_error:
                    row.status = "rejected"
                else:
                    row.status = "uncertain"
            except httpx.RequestError:
                row.status = "uncertain"
        await db.commit()
        return row.status


PAGE_ERRORS = (httpx.HTTPError, TimeoutError, KeyError, TypeError, ValueError, AttributeError, RecursionError)


async def latest_public_video(client, handle, expected_owner):
    """Pick the newest public video in the embed, regardless of pinned order."""
    if not HANDLE.fullmatch(handle):
        raise ValueError("invalid creator")
    state = await page(client, "/embed/@" + handle, b"__FRONTITY_CONNECT_STATE__")
    owner, ids = feed(state, handle)
    if expected_owner and owner != expected_owner:
        raise ValueError("creator identity changed")
    # TikTok video IDs encode creation time in their high 32 bits. This ranking
    # is for a labeled manual test only. Verify the selected post before sending.
    now = time.time()
    if any(not 0 < (int(vid) >> 32) <= now for vid in ids):
        raise ValueError("unexpected video ID timestamp")
    if not ids:
        return None
    vid = max(ids, key=int)
    detail = await page(client, f"/@{handle}/video/{vid}?lang=en", b"__UNIVERSAL_DATA_FOR_REHYDRATION__")
    if upload_eligibility(verified_item(detail, handle, owner, vid)) != "match":
        raise MissingPlaytopia
    return vid


async def check(client, sub_id, handle, mode, counts, checkpoint=_UNLOADED, pace=None):
    if not HANDLE.fullmatch(handle):
        counts["invalid_handle"] += 1
        return
    now = int(time.time())
    try:
        state = await page(client, "/embed/@" + handle, b"__FRONTITY_CONNECT_STATE__")
        owner, ids = feed(state, handle)
        del state
    except PAGE_ERRORS as exc:
        counts["feed_unverified"] += 1
        # Whitelist reasons: exception strings may contain URLs or response data.
        if isinstance(exc, httpx.HTTPStatusError):
            reason = f"http_{exc.response.status_code}"
        elif isinstance(exc, (httpx.TimeoutException, TimeoutError)):
            reason = "timeout"
        elif isinstance(exc, httpx.HTTPError):
            reason = "transport"
        elif isinstance(exc, json.JSONDecodeError):
            reason = "invalid_json"
        elif isinstance(exc, KeyError):
            reason = "missing_field"
        elif isinstance(exc, ValueError) and str(exc) in {"missing page state", "page too large", "unconfirmed profile", "unexpected feed", "unexpected video"}:
            reason = str(exc).replace(" ", "_")
        else:
            reason = "invalid_feed"
        log.info("upload feed unverified sub=%d handle=%s reason=%s", sub_id, handle, reason)
        if pace is not None:
            pace.feed_result(sub_id, handle, reason)
        return
    if pace is not None:
        pace.feed_result(sub_id, handle, None)
    changes = await advance(sub_id, handle, owner, ids, now, mode, checkpoint)
    if changes is None:
        counts["baseline_or_skipped"] += 1
        return
    candidates = changes
    counts["checked"] += 1
    resolved = []
    for vid, since, baseline in candidates:
        if pace is not None:
            await pace.wait(1)
            if time.time() - since > MAX_AGE:
                counts["expired_during_wait"] += 1
                resolved.append((vid, since))
                continue
        try:
            state = await page(client, f"/@{handle}/video/{vid}?lang=en", b"__UNIVERSAL_DATA_FOR_REHYDRATION__")
            item = verified_item(state, handle, owner, vid)
            published = int(item["createTime"])
            eligibility = upload_eligibility(item)
            del state, item
        except PAGE_ERRORS as exc:
            counts["date_unverified"] += 1
            log.info("upload date unverified sub=%d video=%s error=%s", sub_id, vid, type(exc).__name__)
            # Keep the rest pending rather than burning consecutive cooldowns
            # on one creator before the rest of the roster can be checked.
            if isinstance(exc, httpx.HTTPStatusError) and exc.response.status_code == 429:
                break
            continue
        if baseline < published <= now and 0 <= time.time() - published <= MAX_AGE:
            if eligibility != "match":
                counts[f"playtopia_{eligibility}"] += 1
                log.info("upload Playtopia check sub=%d video=%s result=%s", sub_id, vid, eligibility)
                # Retry missing metadata or caption edits only while still fresh.
                continue
            log.info("upload fresh sub=%d video=%s published=%d previous_check=%d observed=%d baseline=%d",
                     sub_id, vid, published, since, now, baseline)
            outcome = await notice(client, sub_id, handle, vid, published, mode)
            if outcome.startswith("retry:") or outcome in ("rate_limited", "in_flight", "deferred"):
                counts["delivery_deferred" if outcome == "deferred" else "rate_limited"] += 1
                continue
            counts[outcome] += 1
        elif published > now and published <= now + PERIOD:
            counts["date_future"] += 1
            continue
        else:
            counts["outside_window"] += 1
            log.info("upload outside window sub=%d video=%s published=%d previous_check=%d observed=%d",
                     sub_id, vid, published, since, now)
        resolved.append((vid, since))
    if resolved:
        await discard_pending(sub_id, handle, owner, mode, resolved)


async def upload_loop():
    previous_roster = None
    pace = TikTokPace()
    async with httpx.AsyncClient(timeout=10, limits=httpx.Limits(max_connections=2, keepalive_expiry=30),
                                 event_hooks={"response": [pace.response]}, follow_redirects=False) as client:
        while True:
            started = time.monotonic()
            before = pace.limited
            counts = Counter()
            try:
                async with async_session() as db:
                    creators = (await db.execute(select(Subscription.id, Subscription.tiktok_username,
                                                       Subscription.upload_checkpoint)
                                .where(Subscription.platform == "tiktok", Subscription.enabled.is_(True),
                                       Subscription.track_uploads.is_(True))
                                .order_by(Subscription.id))).all()
                roster = tuple((sub_id, handle) for sub_id, handle, _ in creators)
                if roster != previous_roster:
                    for key in pace.bad_requests.keys() - set(roster):
                        pace.bad_requests.pop(key)
                    log.info("TikTok upload roster eligible=%d creators=%s", len(roster),
                             ",".join(f"{sub_id}:@{handle}" for sub_id, handle in roster))
                    previous_roster = roster
                interval = min(10, PERIOD / (len(creators) + 3))
                for sub_id, handle, checkpoint in creators:
                    try:
                        if not pace.eligible((sub_id, handle, checkpoint), time.monotonic()):
                            counts["bad_request_cooldown"] += 1
                            continue
                        await pace.wait(interval)
                        await check(client, sub_id, handle, settings.TIKTOK_UPLOAD_MODE, counts, checkpoint, pace)
                    except Exception as exc:
                        counts["check_exception"] += 1
                        log.warning("upload check failed sub=%d error=%s", sub_id, type(exc).__name__)
                log.info("TikTok uploads mode=%s eligible=%d results=%s sweep_ms=%d tiktok_429=%d",
                         settings.TIKTOK_UPLOAD_MODE, len(creators), dict(counts),
                         round((time.monotonic() - started) * 1000), pace.limited - before)
            except Exception as exc:
                log.warning("upload sweep unavailable: %s", type(exc).__name__)
            await asyncio.sleep(max(1, PERIOD - (time.monotonic() - started)))

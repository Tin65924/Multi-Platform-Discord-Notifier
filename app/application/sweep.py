"""Generic platform sweep — ONE implementation for tiktok/youtube/kick.

Canonical sweep state machine:
  snapshot → sort by last_live_at desc → per creator: stuck-heal, check,
  not_found track / inconclusive keep / live notify pipeline / offline flip,
  per-check sleep → single bulk log flush.

Platform differences are adapter config (cache prefix, fallback room shape),
never branches here. The sweep depends only on domain ports; poller.py (the
temporary composition root) injects SQLAlchemy/webhook adapters until Phase 4
moves them to infrastructure/.
"""
import asyncio
import logging
import time
from dataclasses import dataclass, replace
from datetime import datetime, timezone

from ..domain.entities import Creator, SweepRecord, WebhookTarget
from ..domain.ports import LiveChecker, Notifier, ProfileLookup, SubscriptionRepo, SweepLogSink
from ..domain.result import CheckOutcome
from ..domain.live_title import title_eligibility
from .notify_policy import decide_live

logger = logging.getLogger(__name__)


@dataclass
class SweepConfig:
    platform: str = "tiktok"
    cache_prefix: str = "tt:"          # room-dedup key prefix ("tt:"/"yt:"/"kk:")
    cooldown_seconds: int = 900        # notify-once window per room
    stuck_live_hours: float = 3.0      # stuck-LIVE heal threshold
    per_check_sleep: float = 1.0       # minimum interval between check starts
    title_mode: str = "off"            # off / observe / enforce


class UtcClock:
    def now(self) -> datetime:
        return datetime.now(timezone.utc)


def _sort_live_first(rows: list[Creator]) -> list[str]:
    """Creators who went live most recently check first; never-live last."""
    def _key(u: str, by_live: dict) -> datetime:
        v = by_live.get(u)
        if v is not None and v.tzinfo is None:
            v = v.replace(tzinfo=timezone.utc)
        return v or datetime.min.replace(tzinfo=timezone.utc)

    live_map = {c.handle: c.last_live_at for c in rows}
    return sorted([c.handle for c in rows],
                  key=lambda u: _key(u, live_map), reverse=True)


async def run_platform_sweep(
    *,
    checker: LiveChecker,
    repo: SubscriptionRepo,
    sessions,
    sink: SweepLogSink,
    notifier: Notifier,
    profiles: ProfileLookup | None,
    build_payload,  # (card, target) -> dict; infra embed builder injected by caller
    target: WebhookTarget,
    notify_on: bool,
    room_cache: dict[str, str],
    clock=None,
    config: SweepConfig | None = None,
) -> dict:
    """Run one full platform sweep and report coverage, deliveries and poll order."""
    cfg = config or SweepConfig()
    now_clock = clock or UtcClock()

    creators = await repo.snapshot(cfg.platform)
    if not creators:
        return {"checked": 0, "notified": 0, "order": [], "inconclusive": 0}
    by_handle = {c.handle: c for c in creators}
    usernames = _sort_live_first(creators)
    order = list(usernames)

    checked = 0
    notified = 0
    pending: list[SweepRecord] = []
    fallback_of = lambda u: f"{checker.fallback_room_prefix}{u}"  # noqa: E731

    async def pace(started: float) -> None:
        # Maintain a minimum gap between check starts while overlapping the
        # former idle time with network and database work. No extra requests.
        delay = cfg.per_check_sleep - (time.monotonic() - started)
        if delay > 0:
            await asyncio.sleep(delay)

    for username in usernames:
        checked += 1
        # Stuck-heal: card LIVE for >stuck threshold -> fresh client next check.
        try:
            c0 = by_handle.get(username)
            ll = c0.last_live_at if c0 else None
            if c0 and c0.is_live and ll:
                if ll.tzinfo is None:
                    ll = ll.replace(tzinfo=timezone.utc)
                if (now_clock.now() - ll).total_seconds() > cfg.stuck_live_hours * 3600:
                    checker.drop(username)
        except Exception:
            pass

        t0 = time.monotonic()
        result = await checker.check(username)
        duration_ms = int((time.monotonic() - t0) * 1000)
        now = now_clock.now()

        if result.outcome == CheckOutcome.INCONCLUSIVE:
            sub_id = by_handle[username].id
            pending.append(SweepRecord(cfg.platform, username, sub_id, None,
                                       result.reason or "check_failed", False,
                                       result.room_id, f"inconclusive:{result.reason or 'check_failed'}",
                                       duration_ms, now))
            await pace(t0)
            continue

        if result.outcome == CheckOutcome.OFFLINE:
            sub_id = by_handle[username].id
            if await repo.mark_offline(sub_id, cfg.platform, username, now):
                room_cache.pop(cfg.cache_prefix + username, None)
                detail = "offline" if result.reason is None else f"error:{result.reason}"
                pending.append(SweepRecord(cfg.platform, username, sub_id, False,
                                           result.reason, False, result.room_id,
                                           detail, duration_ms, now))
            await pace(t0)
            continue

        card = await repo.check_in(by_handle[username].id, cfg.platform, username, now)
        if card is None:
            await pace(t0)
            continue  # removed mid-sweep

        if result.outcome == CheckOutcome.NOT_FOUND:
            await repo.mark_not_found(card.id, now)
            room_cache.pop(cfg.cache_prefix + username, None)
            pending.append(SweepRecord(cfg.platform, username, card.id, False,
                                       "not_found", False, result.room_id,
                                       "not_found — tracking rename", duration_ms, now))
            await pace(t0)
            continue

        if card.first_not_found_at is not None and result.outcome == CheckOutcome.LIVE:
            await repo.clear_not_found(card.id)  # clean read clears the streak

        if result.outcome == CheckOutcome.LIVE:
            room_id = result.room_id or fallback_of(username)
            if cfg.platform == "tiktok" and cfg.title_mode != "off":
                title_state = title_eligibility(result.live_title)
                logger.info("tiktok title gate user=%s result=%s mode=%s", username, title_state, cfg.title_mode)
                if cfg.title_mode == "enforce" and title_state != "match":
                    await repo.mark_seen_live(card.id, cfg.platform, username, room_id, now)
                    pending.append(SweepRecord(cfg.platform, username, card.id, True, None,
                                               False, room_id, f"title_{title_state}", duration_ms, now))
                    await pace(t0)
                    continue
            verdict = decide_live(
                room_id=room_id, fallback_room=fallback_of(username),
                cached_room=room_cache.get(cfg.cache_prefix + username),
                last_room_id=card.last_room_id, last_notified_at=card.last_notified_at,
                now=now, cooldown_seconds=cfg.cooldown_seconds)
            if verdict.action in ("dedup", "cooldown"):
                if verdict.cache_room:
                    room_cache[cfg.cache_prefix + username] = room_id
                await repo.mark_seen_live(card.id, cfg.platform, username, room_id, now)
                pending.append(SweepRecord(cfg.platform, username, card.id, True, None,
                                           False, room_id, verdict.detail, duration_ms, now))
                await pace(t0)
                continue

            # Skip optional profile and payload work for a paused or delivered room.
            if not notify_on:
                await repo.record_live(card.id, cfg.platform, username, room_id, now, False)
                pending.append(SweepRecord(cfg.platform, username, card.id, True, None,
                                           False, room_id, "live but notifications paused",
                                           duration_ms, now))
                await pace(t0)
                continue
            sess = await sessions.ensure_open(card.id, cfg.platform, username, room_id, now)
            if sess.notified:
                await repo.mark_seen_live(card.id, cfg.platform, username, room_id, now)
                pending.append(SweepRecord(cfg.platform, username, card.id, True, None,
                                           False, room_id, "already notified this room",
                                           duration_ms, now))
                await pace(t0)
                continue
            if profiles is not None:
                try:
                    prof = await profiles.fetch(username)
                    if prof and prof.get("avatar_url"):
                        await repo.update_avatar(card.id, prof["avatar_url"], now)
                        card = replace(card, avatar_url=prof["avatar_url"])
                except Exception as e:
                    logger.warning("live avatar update user=%s result=error error_type=%s", username, type(e).__name__)
            payload = build_payload(card, target)
            embeds = payload.get("embeds") or []
            image_present = bool(embeds and (embeds[0].get("image") or {}).get("url"))
            logger.info("live notification image user=%s platform=%s image_present=%s", username, cfg.platform, image_present)
            ok = False
            try:
                ok = await notifier.send(payload)
            except Exception as e:
                logger.warning("notify send failed user=%s err=%s", username, type(e).__name__)
            await repo.record_live(card.id, cfg.platform, username, room_id, now, ok)
            if ok:
                notified += 1
                room_cache[cfg.cache_prefix + username] = room_id
                logger.info(f"notified @{username}")
                pending.append(SweepRecord(cfg.platform, username, card.id, True, None,
                                           True, room_id, "notified", duration_ms, now))
            else:
                detail = "live — webhook failed"
                pending.append(SweepRecord(cfg.platform, username, card.id, True, None,
                                           False, room_id, detail, duration_ms, now))
        await pace(t0)

    uncertain = [r for r in pending if r.is_live is None]
    if uncertain:
        stamped = await repo.stamp_inconclusive_batch(uncertain)
        pending = [r for r in pending if r.is_live is not None or r.sub_id in stamped]
    await sink.flush(pending)
    return {"checked": checked, "notified": notified, "order": order, "inconclusive": len(uncertain)}

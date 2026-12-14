"""Temporary read-only TikTok upload watch, with isolated simulated notices."""
import os

# Keep the standalone process isolated before the app settings are imported.
if __name__ == "__main__":
    os.environ["DATABASE_URL"] = "sqlite+aiosqlite:///:memory:"
    for key in ("RELAY_URL", "RELAY_SECRET", "TIKTOK_UPLOAD_WEBHOOK_URL", "DASHBOARD_WEBHOOK_URL"):
        os.environ[key] = ""

import asyncio
import json
import logging
import threading
import time
from collections import Counter
from email.utils import parsedate_to_datetime
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
import ssl
from itertools import count

import httpx
from sqlalchemy import func, or_, select, update, text
from sqlalchemy.engine import URL, make_url
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app import uploads
from app.infrastructure.persistence.database import Base
from app.infrastructure.persistence.models import Subscription, UploadNotice

# Snapshot of upload-enabled production subscriptions, 2026-12-08.
# Keep IDs stable so additions, removals and renames cannot inherit another baseline.
ROSTER = {
    1: "yammnie", 4: "kiru_zx", 5: "kuyamacbeth", 6: "nezuushi", 7: "officialdeltaray",
    9: "czennnnnnn", 10: "yourkrabypatty", 11: "mindanaopt", 13: "acesuplays",
    14: "oreo.pt.78", 15: "turboph101", 16: "rjadetv", 17: "sue_netzz", 19: "acezthe1",
    20: "zuluumwa", 21: "_chan404", 22: "imjayiee", 23: "eysitiktok",
    26: "mamasitaoystersauz", 28: "ukyo.pt", 29: "arjieteves819", 31: "arelleisure",
    32: "saehaki", 43: "supremo0.2", 52: "masterbounty.pt", 53: "jrzhub", 54: "senkupt7",
}
INTERVAL = 300
summary = {"state": "starting"}


class Pace:
    def __init__(self):
        self.next_request = 0.0
        self.backoff = 15
        self.limited = 0

    async def wait(self):
        await asyncio.sleep(max(0, self.next_request - time.monotonic()))
        self.next_request = time.monotonic() + INTERVAL / (len(ROSTER) + 3)

    async def response(self, response):
        if response.status_code != 429:
            if response.is_success:
                self.backoff = 15
            return
        self.limited += 1
        value = response.headers.get("Retry-After", "")
        try:
            delay = int(value) if value.isdecimal() else parsedate_to_datetime(value).timestamp() - time.time()
            delay = min(delay, 86400)
        except (ValueError, TypeError, OverflowError, OSError):
            delay = 0
        delay = max(self.backoff, delay)
        # Without a server deadline, keep 27 attempts within the 900s window.
        self.backoff = min(30, self.backoff * 2)
        self.next_request = time.monotonic() + delay
        logging.warning("TikTok rate limited, pausing watch for %.1fs", delay)


class Health(BaseHTTPRequestHandler):
    def do_GET(self):
        self.send_response(200)
        self.send_header("Cache-Control", "no-store")
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        self.wfile.write(json.dumps(summary).encode())

    def log_message(self, *args):
        pass


async def forbidden_post(*args, **kwargs):
    raise AssertionError("Discord delivery is prohibited during this probe")


def watch_engine():
    # Render's ordinary filesystem disappears during a replacement. Fail closed
    # unless the operator supplies the isolated shadow database.
    url = os.getenv("UPLOAD_WATCH_DATABASE_URL")
    if url:
        target = make_url(url)
        if target.get_backend_name() not in {"postgres", "postgresql"} or target.database != "upload_watch":
            raise ValueError("upload watch requires its own upload_watch database")
        return create_async_engine(target.set(drivername="postgresql+asyncpg", query={}),
                                   connect_args={"ssl": ssl.create_default_context(), "timeout": 15},
                                   pool_size=1, max_overflow=0, pool_pre_ping=True)
    if os.getenv("RENDER"):
        raise ValueError("Set UPLOAD_WATCH_DATABASE_URL on the shadow service")
    return create_async_engine(URL.create("sqlite+aiosqlite", database=str(Path("upload-watch.db").resolve())))


async def prepare(engine, roster):
    async with engine.begin() as conn:
        if engine.dialect.name == "postgresql":
            if await conn.scalar(text("select current_database()")) != "upload_watch":
                raise ValueError("unexpected shadow database")
        await conn.run_sync(Base.metadata.create_all, tables=[Subscription.__table__, UploadNotice.__table__])
    async with uploads.async_session.begin() as db:
        existing = {sub.id: sub for sub in (await db.scalars(select(Subscription))).all()}
        # Remove obsolete shadow subscriptions before assigning renamed handles.
        for sub_id, sub in existing.items():
            if roster.get(sub_id) != sub.tiktok_username:
                await db.delete(sub)
        await db.flush()
        for sub_id, handle in roster.items():
            if sub_id not in existing or existing[sub_id].tiktok_username != handle:
                db.add(Subscription(id=sub_id, platform="tiktok", tiktok_username=handle,
                                    enabled=True, track_uploads=True))


async def pending_rechecks():
    # One small query per round. A stale observation cannot qualify a new soak.
    async with uploads.async_session() as db:
        rows = await db.execute(select(UploadNotice.handle, UploadNotice.video_id,
                                       UploadNotice.status, UploadNotice.created_at).where(
            UploadNotice.created_at >= datetime.now(timezone.utc) - timedelta(seconds=uploads.MAX_AGE),
            or_(UploadNotice.status == "observed", UploadNotice.status.startswith("repeat:"))))
        by_handle = {}
        for handle, video, status, created in rows:
            by_handle.setdefault(handle, []).append((video, status, created))
        return by_handle


async def recheck_notices(sub_id, handle, previous):
    """Only advance evidence for a fresh, successful repeat of this creator's feed."""
    async with uploads.async_session.begin() as db:
        raw = await db.scalar(select(Subscription.upload_checkpoint).where(Subscription.id == sub_id))
        checkpoint = json.loads(raw)
        if checkpoint["handle"] != handle:
            return []
        verified = []
        for video, prior, created in previous:
            created_at = int(created.replace(tzinfo=timezone.utc).timestamp())
            last = created_at if prior == "observed" else int(prior.split(":")[1])
            at = checkpoint["at"]
            if (video not in checkpoint["ids"] or at - last < INTERVAL // 2
                    or not 0 <= at - created_at <= uploads.MAX_AGE):
                continue
            status = f"repeat:{at}" if prior == "observed" else "rechecked_twice"
            changed = await db.execute(update(UploadNotice).where(
                UploadNotice.video_id == video, UploadNotice.handle == handle, UploadNotice.status == prior
            ).values(status=status))
            if changed.rowcount and status == "rechecked_twice":
                verified.append({"handle": handle, "video": video})
        return verified


async def run():
    global summary
    engine = watch_engine()
    uploads.async_session = async_sessionmaker(engine, expire_on_commit=False)
    uploads.post_upload = forbidden_post
    try:
        await prepare(engine, ROSTER)
        print(json.dumps({"probe": "started", "roster": ROSTER}), flush=True)
        async with uploads.async_session() as db:
            last = (await db.execute(select(UploadNotice.handle, UploadNotice.video_id).where(
                UploadNotice.status == "rechecked_twice").order_by(UploadNotice.created_at.desc()).limit(1))).first()
            if last:
                print(json.dumps({"event": "prior_verified_candidate", "handle": last.handle,
                                  "video": last.video_id}), flush=True)
        pace = Pace()
        async with httpx.AsyncClient(timeout=10, event_hooks={"response": [pace.response]},
                                     limits=httpx.Limits(max_connections=2),
                                     follow_redirects=False) as client:
            for number in count(1):
                started = time.monotonic()
                counts = Counter()
                verified = []
                pending = await pending_rechecks()
                for sub_id, handle in ROSTER.items():
                    outcomes = Counter()
                    try:
                        await uploads.check(client, sub_id, handle, "observe", outcomes, pace)
                        if outcomes["observed"]:
                            print(json.dumps({"event": "would_notify", "round": number, "handle": handle,
                                              "count": outcomes["observed"]}), flush=True)
                        elif outcomes == {"checked": 1} and handle in pending:
                            verified.extend(await recheck_notices(sub_id, handle, pending[handle]))
                    except Exception as exc:
                        counts["check_exception"] += 1
                        print(json.dumps({"round": number, "handle": handle, "error": type(exc).__name__}), flush=True)
                    counts.update(outcomes)
                async with uploads.async_session() as db:
                    notice_rows = await db.scalar(select(func.count()).select_from(UploadNotice))
                summary = {"round": number, "eligible": len(ROSTER), "counts": dict(counts),
                           "notice_rows": notice_rows, "verified_count": len(verified),
                           "completed": int(time.time()), "rate_limits": pace.limited,
                           "elapsed_seconds": round(time.monotonic() - started, 1)}
                print(json.dumps(summary), flush=True)
                if verified:
                    print(json.dumps({"probe": "finished", "reason": "new_upload_rechecked",
                                      "videos": verified}), flush=True)
                    break
                await asyncio.sleep(max(1, INTERVAL - (time.monotonic() - started)))
    finally:
        await engine.dispose()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    server = HTTPServer(("0.0.0.0", int(os.environ.get("PORT", "10000"))), Health)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    asyncio.run(run())
    threading.Event().wait()

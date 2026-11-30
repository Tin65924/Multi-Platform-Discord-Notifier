"""Temporary read-only TikTok upload watch, with isolated simulated notices."""
import os

# Refuse every production credential even if the service is misconfigured.
os.environ["DATABASE_URL"] = "sqlite+aiosqlite:///:memory:"
for key in ("RELAY_URL", "RELAY_SECRET", "TIKTOK_UPLOAD_WEBHOOK_URL", "DASHBOARD_WEBHOOK_URL"):
    os.environ[key] = ""

import asyncio
import json
import logging
import threading
import time
from collections import Counter
from http.server import BaseHTTPRequestHandler, HTTPServer

import httpx
from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app import uploads
from app.infrastructure.persistence.database import Base
from app.infrastructure.persistence.models import Subscription, UploadNotice

HANDLES = ("1sinoka", "_chan404", "acesuplays", "acezthe1", "arelleisure", "arjieteves819",
           "bon.officiall", "cypherpickle", "czennnnnnn", "e4zy_bang", "eysitiktok", "floydasher1",
           "imjayiee", "iramnida_", "kapitanchanuu", "keihlord", "kinggofficialtt", "kiru_zx",
           "kuyamacbeth", "lazyhutch", "luzonplaytopia", "mamasitaoystersauz", "mindanaopt",
           "nezuushi", "nkowwwwww", "officialdeltaray", "oreo.pt.78", "rjadetv", "ryu.xyro",
           "saehaki", "sejoplays", "siddx23", "sue_netzz", "supremo0.2", "turboph101", "ukyo.pt",
           "venofficiall", "yammnie", "yourkrabypatty", "zhonglipt", "zuluumwa")
INTERVAL = 300
MAX_ROUNDS = 12


class Health(BaseHTTPRequestHandler):
    def do_GET(self):
        self.send_response(200)
        self.end_headers()
        self.wfile.write(b"isolated read-only upload watch\n")

    def log_message(self, *args):
        pass


async def forbidden_post(*args, **kwargs):
    raise AssertionError("Discord delivery is prohibited during this probe")


async def run():
    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    uploads.async_session = async_sessionmaker(engine, expire_on_commit=False)
    uploads.post_upload = forbidden_post
    try:
        async with engine.begin() as conn:
            await conn.run_sync(Base.metadata.create_all)
        async with uploads.async_session.begin() as db:
            db.add_all([Subscription(id=i, platform="tiktok", tiktok_username=handle,
                                     enabled=True, track_uploads=True)
                        for i, handle in enumerate(HANDLES, 1)])
        first_seen = {}
        after_new = None
        async with httpx.AsyncClient(timeout=10, limits=httpx.Limits(max_connections=2),
                                     follow_redirects=False) as client:
            for number in range(1, MAX_ROUNDS + 1):
                started = time.monotonic()
                counts = Counter()
                for sub_id, handle in enumerate(HANDLES, 1):
                    try:
                        await uploads.check(client, sub_id, handle, "observe", counts)
                    except Exception as exc:
                        counts["check_exception"] += 1
                        print(json.dumps({"round": number, "handle": handle, "error": type(exc).__name__}), flush=True)
                    await asyncio.sleep(1)
                async with uploads.async_session() as db:
                    rows = (await db.scalars(select(UploadNotice))).all()
                    for row in rows:
                        key = (row.handle, row.video_id)
                        if key not in first_seen:
                            first_seen[key] = number
                            print(json.dumps({"event": "would_notify", "round": number,
                                              "handle": row.handle, "video": row.video_id,
                                              "status": row.status}), flush=True)
                if first_seen and after_new is None:
                    after_new = number + 2
                print(json.dumps({"round": number, "counts": dict(counts), "unique_notices": len(first_seen),
                                  "notice_rows": len(rows), "elapsed_seconds": round(time.monotonic() - started, 1)}), flush=True)
                if after_new is not None and number >= after_new:
                    print(json.dumps({"probe": "finished", "reason": "new_upload_rechecked",
                                      "unique_notices": len(first_seen), "notice_rows": len(rows)}), flush=True)
                    break
                if number < MAX_ROUNDS:
                    await asyncio.sleep(max(0, INTERVAL - (time.monotonic() - started)))
            else:
                print(json.dumps({"probe": "finished", "reason": "no_new_upload", "rounds": MAX_ROUNDS}), flush=True)
    finally:
        await engine.dispose()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    server = HTTPServer(("0.0.0.0", int(os.environ.get("PORT", "10000"))), Health)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    asyncio.run(run())
    threading.Event().wait()

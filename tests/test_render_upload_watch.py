import asyncio
import time
from collections import Counter
from datetime import datetime, timezone
from types import SimpleNamespace

import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker

from tools import render_upload_watch as watch


def test_watch_paces_requests_and_honors_retry_after(monkeypatch):
    waits = []
    async def sleep(delay):
        waits.append(delay)

    async def run():
        pace = watch.Pace()
        await pace.wait()
        await pace.wait()
        for header in ("120", "invalid", "0"):
            await pace.response(watch.httpx.Response(429, headers={"Retry-After": header}))
            await pace.wait()
        assert waits == [0, 10, 120, 60, 120]
        assert pace.limited == 3

    monkeypatch.setattr(watch, "time", SimpleNamespace(monotonic=lambda: 100))
    monkeypatch.setattr(watch, "asyncio", SimpleNamespace(sleep=sleep))
    asyncio.run(run())


def test_render_requires_isolated_persistent_storage(monkeypatch):
    monkeypatch.setenv("RENDER", "true")
    monkeypatch.delenv("UPLOAD_WATCH_DATABASE_URL", raising=False)
    with pytest.raises(ValueError, match="UPLOAD_WATCH_DATABASE_URL"):
        watch.watch_engine()
    monkeypatch.setenv("UPLOAD_WATCH_DATABASE_URL", "postgresql://localhost/neondb")
    with pytest.raises(ValueError, match="own upload_watch"):
        watch.watch_engine()


def test_shadow_restart_rechecks_and_roster_changes(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    monkeypatch.delenv("UPLOAD_WATCH_DATABASE_URL", raising=False)
    monkeypatch.delenv("RENDER", raising=False)
    start = int(time.time())
    clock = [start]
    monkeypatch.setattr(watch.uploads, "time", SimpleNamespace(time=lambda: clock[0]))
    old, new, pinned = [str(7000000000000000000 + i) for i in (1, 2, 3)]
    visible = [old]
    broken = [False]

    async def page(client, path, script):
        if path.startswith("/embed/"):
            if broken[0]:
                raise ValueError("missing page state")
            return {"source": {"data": {"/embed/@pilot": {
                "isReady": True, "isError": False,
                "userInfo": {"id": "123", "uniqueId": "pilot", "privateAccount": False},
                "videoList": [{"id": vid, "privateItem": False, "authorUniqueId": "pilot"}
                              for vid in visible]}}}}
        vid = path.split("/")[-1].split("?")[0]
        return {"__DEFAULT_SCOPE__": {"webapp.video-detail": {"itemInfo": {"itemStruct": {
            "author": {"id": "123", "uniqueId": "pilot"}, "id": vid,
            "createTime": start + 1 if vid == new else start - 1000}}}}}

    monkeypatch.setattr(watch.uploads, "page", page)
    monkeypatch.setattr(watch.uploads, "post_upload", watch.forbidden_post)

    async def run():
        # Each sample opens a new engine on the same on-disk database.
        for offset, fail, expected in [
            (0, False, {"baseline_or_skipped": 1}),
            (300, False, {"checked": 1, "observed": 1, "outside_window": 1}),
            (450, True, {"feed_unverified": 1}),
            (600, False, {"checked": 1}),
            (900, False, {"checked": 1}),
        ]:
            engine = watch.watch_engine()
            factory = async_sessionmaker(engine, expire_on_commit=False)
            monkeypatch.setattr(watch.uploads, "async_session", factory)
            try:
                await watch.prepare(engine, {7: "pilot"})
                clock[0] = start + offset
                broken[0] = fail
                if offset:
                    visible[:] = [pinned, new, new, old]
                previous = await watch.pending_rechecks()
                outcomes = Counter()
                await watch.uploads.check(None, 7, "pilot", "observe", outcomes)
                assert outcomes == expected
                if outcomes == {"checked": 1}:
                    confirmed = await watch.recheck_notices(7, "pilot", previous["pilot"])
                    assert confirmed == ([{"handle": "pilot", "video": new}] if offset == 900 else [])
                    assert await watch.recheck_notices(7, "pilot", previous["pilot"]) == []
                if offset == 300:
                    async with factory.begin() as db:
                        # SQLite uses the actual wall clock for server defaults.
                        row = await db.get(watch.UploadNotice, new)
                        row.created_at = datetime.fromtimestamp(clock[0], timezone.utc)
                if offset == 900:
                    async with factory() as db:
                        notices = (await db.scalars(select(watch.UploadNotice))).all()
                        assert [(r.video_id, r.status) for r in notices] == [(new, "rechecked_twice")]
                    await watch.prepare(engine, {7: "renamed", 8: "pilot"})
                    async with factory() as db:
                        entries = (await db.execute(select(watch.Subscription.id,
                            watch.Subscription.tiktok_username, watch.Subscription.upload_checkpoint)
                            .order_by(watch.Subscription.id))).all()
                        assert entries == [(7, "renamed", None), (8, "pilot", None)]
            finally:
                await engine.dispose()
    asyncio.run(run())

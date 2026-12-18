import asyncio
import json
from collections import Counter
from types import SimpleNamespace

import httpx
import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app import uploads as u

HANDLE = "pilot"
OLD = "7000000000000000001"
NEW = "7000000000000000002"
PIN = "7000000000000000003"
HOOK = "https://discord.com/api/webhooks/22/test-token"


def test_prefetched_checkpoint_cost_and_stale_snapshot(pilot):
    from sqlalchemy import event
    statements = []
    engine = pilot.kw["bind"].sync_engine

    def record(conn, cursor, statement, *args):
        statements.append(statement.split()[0].upper())

    async def run():
        event.listen(engine, "before_cursor_execute", record)
        try:
            assert await u.advance(1, HANDLE, "123", [OLD], 1000, "observe", None) is None
            assert statements == ["UPDATE"]
            async with pilot() as db:
                cached = await db.scalar(select(u.Subscription.upload_checkpoint))
            statements.clear()
            assert await u.advance(1, HANDLE, "123", [OLD], 1100, "observe", cached) == []
            assert statements == ["UPDATE"]
            statements.clear()
            assert await u.advance(1, HANDLE, "123", [OLD, NEW], 1200, "observe", cached) == [(NEW, 1100, 1000)]
            assert statements == ["UPDATE", "SELECT", "UPDATE"]
            async with pilot.begin() as db:
                sub = await db.get(u.Subscription, 1)
                sub.track_uploads = False
            assert await u.advance(1, HANDLE, "123", [PIN], 1300, "observe", cached) is None
        finally:
            event.remove(engine, "before_cursor_execute", record)
    asyncio.run(run())


def profile(ids, owner="123"):
    return {"source": {"data": {"/embed/@pilot": {
        "isReady": True, "isError": False,
        "userInfo": {"privateAccount": False, "uniqueId": HANDLE, "id": owner},
        "videoList": [{"id": v, "authorUniqueId": HANDLE, "privateItem": False} for v in ids],
    }}}}


def video(vid, at):
    return {"__DEFAULT_SCOPE__": {"webapp.video-detail": {"itemInfo": {"itemStruct": {
        "id": vid, "author": {"uniqueId": HANDLE, "id": "123"}, "createTime": at, "desc": "#Playtopia",
    }}}}}


def html(script, state):
    return httpx.Response(200, text=f'<script id="{script}" type="application/json">{json.dumps(state)}</script>')


@pytest.fixture
def pilot(tmp_path, monkeypatch):
    from app.infrastructure.persistence.database import Base
    engine = create_async_engine("sqlite+aiosqlite:///" + (tmp_path / "pilot.db").as_posix())
    factory = async_sessionmaker(engine, expire_on_commit=False)
    monkeypatch.setattr(u, "async_session", factory)
    monkeypatch.setattr(u.settings, "TIKTOK_UPLOAD_WEBHOOK_URL", HOOK)
    monkeypatch.setattr(u.settings, "DASHBOARD_WEBHOOK_URL", "https://discord.com/api/webhooks/11/live")
    monkeypatch.setattr(u.settings, "RELAY_URL", "")
    monkeypatch.setattr(u.settings, "RELAY_SECRET", "")
    async def setup():
        async with engine.begin() as conn:
            await conn.run_sync(Base.metadata.create_all)
        async with factory.begin() as db:
            db.add(u.Subscription(id=1, platform="tiktok", tiktok_username=HANDLE))
        await engine.dispose()
    asyncio.run(setup())
    yield factory
    asyncio.run(engine.dispose())


@pytest.fixture(params=["direct", "relay"])
def upload_payload(request, pilot, monkeypatch):
    relay = request.param == "relay"
    url = "https://relay.example.test" if relay else HOOK
    if relay:
        monkeypatch.setattr(u.settings, "RELAY_URL", url)
        monkeypatch.setattr(u.settings, "RELAY_SECRET", "fixture-secret")
        monkeypatch.setattr(u.settings, "TIKTOK_UPLOAD_WEBHOOK_URL", "")
    def unpack(req):
        assert str(req.url).split("?")[0].rstrip("/") == url
        body = json.loads(req.content)
        if relay:
            assert body["kind"] == "upload" and "secret" not in body
            assert req.headers["authorization"] == "Bearer fixture-secret"
            return body["payload"]
        return body
    return unpack


@pytest.mark.parametrize("outcome", ["ok", "timeout", "429"])
def test_full_flow(pilot, monkeypatch, outcome, upload_payload):
    now = [1000]
    monkeypatch.setattr(u, "time", SimpleNamespace(time=lambda: now[0]))
    ids = [OLD]
    sends = []
    dates = {PIN: 100, NEW: 1050}
    def transport(req):
        if req.method == "POST":
            assert upload_payload(req)["allowed_mentions"] == {"parse": []}
            sends.append(req)
            if outcome == "timeout":
                raise httpx.ReadTimeout("lost response")
            return httpx.Response(429 if outcome == "429" else 200, headers={"x-relay-upstream":"discord"} if outcome == "429" else {})
        if "/embed/" in req.url.path:
            return html("__FRONTITY_CONNECT_STATE__", profile(ids))
        vid = req.url.path.split("/")[-1]
        return html("__UNIVERSAL_DATA_FOR_REHYDRATION__", video(vid, dates[vid]))
    async def run():
        counts = Counter()
        # New HTTP clients simulate worker restarts; the database persists.
        for delta, visible in [(0,[OLD]), (100,[PIN,NEW,NEW,OLD]), (200,[OLD]), (300,[NEW,OLD,PIN])]:
            ids[:] = visible
            now[0] = 1000 + delta
            async with httpx.AsyncClient(transport=httpx.MockTransport(transport)) as c:
                await u.check(c, 1, HANDLE, "deliver", counts)
        assert len(sends) == 1
        async with pilot() as db:
            rows = (await db.scalars(select(u.UploadNotice))).all()
            assert len(rows) == 1 and rows[0].video_id == NEW
            assert rows[0].status == {"ok":"sent","429":"retry:1400","timeout":"uncertain"}[outcome]
    asyncio.run(run())


def test_observation_and_parallel_claim(pilot):
    async def run():
        calls = []
        def accept(req):
            calls.append(req)
            return httpx.Response(200)
        async with httpx.AsyncClient(transport=httpx.MockTransport(accept)) as c:
            now = int(u.time.time())
            assert await u.notice(c, 1, HANDLE, OLD, now, "observe") == "observed"
            assert await u.notice(c, 1, HANDLE, OLD, now, "deliver") == "duplicate"
            outcomes = await asyncio.gather(*(u.notice(c, 1, HANDLE, NEW, now, "deliver") for _ in range(25)))
            assert Counter(outcomes)["sent"] == 1
            assert all(x in {"sent", "duplicate", "in_flight"} for x in outcomes)
            assert len(calls) == 1
    asyncio.run(run())


@pytest.mark.parametrize("problem", ["paused", "missing_webhook"])
def test_fresh_upload_waits_for_delivery_configuration(pilot, monkeypatch, problem):
    clock = [1000]
    monkeypatch.setattr(u, "time", SimpleNamespace(time=lambda: clock[0]))
    sends = []
    def serve(req):
        if req.method == "POST":
            sends.append(req)
            return httpx.Response(204)
        if "/embed/" in req.url.path:
            return html("__FRONTITY_CONNECT_STATE__", profile([OLD] if clock[0] == 1000 else [NEW, OLD]))
        return html("__UNIVERSAL_DATA_FOR_REHYDRATION__", video(NEW, 1050))

    async def run():
        async with pilot.begin() as db:
            db.add(u.GlobalSettings(id=1, notifications_enabled=problem != "paused"))
        if problem == "missing_webhook":
            monkeypatch.setattr(u.settings, "TIKTOK_UPLOAD_WEBHOOK_URL", "")
        async with httpx.AsyncClient(transport=httpx.MockTransport(serve)) as c:
            await u.check(c, 1, HANDLE, "deliver", Counter())
            clock[0] = 1100
            counts = Counter()
            await u.check(c, 1, HANDLE, "deliver", counts)
            assert counts["delivery_deferred"] == 1 and not sends
            async with pilot() as db:
                assert await db.get(u.UploadNotice, NEW) is None
            if problem == "paused":
                async with pilot.begin() as db:
                    (await db.get(u.GlobalSettings, 1)).notifications_enabled = True
            else:
                monkeypatch.setattr(u.settings, "TIKTOK_UPLOAD_WEBHOOK_URL", HOOK)
            clock[0] = 1150
            await u.check(c, 1, HANDLE, "deliver", Counter())
            clock[0] = 1200
            await u.check(c, 1, HANDLE, "deliver", Counter())
        assert len(sends) == 1
        async with pilot() as db:
            assert (await db.get(u.UploadNotice, NEW)).status == "sent"
    asyncio.run(run())


def test_deferred_upload_expires_without_sending_old_video(pilot, monkeypatch):
    clock = [1000]
    monkeypatch.setattr(u, "time", SimpleNamespace(time=lambda: clock[0]))
    monkeypatch.setattr(u.settings, "TIKTOK_UPLOAD_WEBHOOK_URL", "")
    sends = []
    def serve(req):
        if req.method == "POST":
            sends.append(req)
            return httpx.Response(204)
        if "/embed/" in req.url.path:
            return html("__FRONTITY_CONNECT_STATE__", profile([OLD] if clock[0] == 1000 else [NEW, OLD]))
        return html("__UNIVERSAL_DATA_FOR_REHYDRATION__", video(NEW, 1050))
    async def run():
        async with httpx.AsyncClient(transport=httpx.MockTransport(serve)) as c:
            for now in (1000, 1100, 1500, 1901):
                clock[0] = now
                await u.check(c, 1, HANDLE, "deliver", Counter())
            monkeypatch.setattr(u.settings, "TIKTOK_UPLOAD_WEBHOOK_URL", HOOK)
            clock[0] = 1950
            await u.check(c, 1, HANDLE, "deliver", Counter())
        assert not sends
        async with pilot() as db:
            assert await db.get(u.UploadNotice, NEW) is None
    asyncio.run(run())


@pytest.mark.parametrize("kind", ["date", "rate", "ambiguous"])
def test_candidate_retries_only_when_safe(pilot, monkeypatch, upload_payload, kind):
    clock = [1000]
    monkeypatch.setattr(u, "time", SimpleNamespace(time=lambda: clock[0]))
    attempts = []
    date_requests = []
    def serve(req):
        if req.method == "POST":
            upload_payload(req)
            attempts.append(clock[0])
            if len(attempts) == 1 and kind == "rate":
                return httpx.Response(429, headers={"retry-after":"120", "x-relay-upstream":"discord"})
            if kind == "ambiguous":
                raise httpx.ReadTimeout("lost response")
            return httpx.Response(204)
        if "/embed/" in req.url.path:
            return html("__FRONTITY_CONNECT_STATE__", profile([OLD] if clock[0] == 1000 else [NEW, OLD]))
        date_requests.append(clock[0])
        if kind == "date" and len(date_requests) == 1:
            return httpx.Response(503)
        return html("__UNIVERSAL_DATA_FOR_REHYDRATION__", video(NEW, 1050))
    async def run():
        counts = Counter()
        for now in [1000,1100,1150,1220,1300]:
            clock[0] = now
            # Reopen clients to exercise durable state across process-like restarts.
            async with httpx.AsyncClient(transport=httpx.MockTransport(serve)) as c:
                await u.check(c, 1, HANDLE, "deliver", counts)
        assert attempts == {"date":[1150], "rate":[1100,1220], "ambiguous":[1100]}[kind]
        async with pilot() as db:
            row = await db.get(u.UploadNotice, NEW)
            assert row.status == ("uncertain" if kind == "ambiguous" else "sent")
    asyncio.run(run())


def test_relay_unmarked_429_is_not_retried(pilot, monkeypatch):
    monkeypatch.setattr(u.settings, "RELAY_URL", "https://relay.example.test")
    monkeypatch.setattr(u.settings, "RELAY_SECRET", "shared")
    async def run():
        calls = []
        def respond(req):
            calls.append(req)
            return httpx.Response(429, headers={"retry-after":"0"})
        async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as c:
            now = int(u.time.time())
            assert await u.notice(c,1,HANDLE,NEW,now,"deliver") == "uncertain"
            assert await u.notice(c,1,HANDLE,NEW,now,"deliver") == "duplicate"
        assert len(calls) == 1
    asyncio.run(run())


def test_batch_cleanup_preserves_changed_and_unresolved_candidates(pilot):
    from sqlalchemy import event
    engine = pilot.kw["bind"].sync_engine
    statements = []

    def record(conn, cursor, statement, *args):
        statements.append(statement.split()[0].upper())

    async def run():
        ids = [str(int(OLD) + i) for i in range(20)]
        await u.advance(1, HANDLE, "123", [], 1000, "observe")
        await u.advance(1, HANDLE, "123", ids, 1100, "observe")
        resolved = [(vid, 1000) for vid in ids[:-2]]
        resolved.append((ids[-2], 999))
        event.listen(engine, "before_cursor_execute", record)
        try:
            await u.discard_pending(1, HANDLE, "123", "observe", resolved)
        finally:
            event.remove(engine, "before_cursor_execute", record)
        assert statements == ["SELECT", "UPDATE"]
        async with pilot() as db:
            raw = await db.scalar(select(u.Subscription.upload_checkpoint))
            assert json.loads(raw)["pending"] == dict.fromkeys(ids[-2:], 1000)
    asyncio.run(run())


def test_retry_returns_database_connection_before_discord_post(pilot):
    engine = pilot.kw["bind"].sync_engine
    async def serve(request):
        assert engine.pool.checkedout() == 0
        return httpx.Response(204)

    async def run():
        async with pilot.begin() as db:
            db.add(u.UploadNotice(video_id=NEW, handle=HANDLE, status="retry:1"))
        async with httpx.AsyncClient(transport=httpx.MockTransport(serve)) as client:
            result = await u.notice(client, 1, HANDLE, NEW, int(u.time.time()), "deliver")
            assert result == "sent"
    asyncio.run(run())


def test_upload_loop_spaces_fast_failed_and_slow_checks(pilot, monkeypatch):
    clock = [0.0]
    starts, sleeps = [], []
    durations = iter([0.25, 11.5, 0.25])

    async def check(*args):
        starts.append(clock[0])
        clock[0] += next(durations)
        if len(starts) == 1:
            raise ValueError("failed feed")

    async def sleep(delay):
        sleeps.append(delay)
        clock[0] += delay
        if len(starts) == 3:
            raise asyncio.CancelledError

    async def run():
        async with pilot.begin() as db:
            db.add_all([u.Subscription(id=i, platform="tiktok", tiktok_username=f"pilot{i}")
                        for i in (2, 3)])
        monkeypatch.setattr(u, "check", check)
        monkeypatch.setattr(u, "time", SimpleNamespace(monotonic=lambda: clock[0]))
        monkeypatch.setattr(u, "asyncio", SimpleNamespace(sleep=sleep))
        with pytest.raises(asyncio.CancelledError):
            await u.upload_loop()
        assert starts == [0.0, 10.0, 21.5]
        assert sleeps == [9.75, u.PERIOD - 21.75]
    asyncio.run(run())


def test_in_flight_candidate_survives_concurrent_sweep_and_429(pilot, monkeypatch):
    clock = [1000]
    monkeypatch.setattr(u, "time", SimpleNamespace(time=lambda: clock[0]))
    entered, release = asyncio.Event(), asyncio.Event()
    sent = []
    async def serve(req):
        if "/embed/" in req.url.path:
            return html("__FRONTITY_CONNECT_STATE__", profile([OLD] if clock[0] == 1000 else [NEW, OLD]))
        if req.method == "GET":
            return html("__UNIVERSAL_DATA_FOR_REHYDRATION__", video(NEW,1050))
        sent.append(clock[0])
        if len(sent) == 1:
            entered.set()
            await release.wait()
            return httpx.Response(429,headers={"retry-after":"10"})
        return httpx.Response(204)
    async def run():
        async with httpx.AsyncClient(transport=httpx.MockTransport(serve)) as client:
            await u.check(client,1,HANDLE,"deliver",Counter())
            clock[0] = 1100
            first = asyncio.create_task(u.check(client,1,HANDLE,"deliver",Counter()))
            await entered.wait()
            clock[0] = 1101
            await u.check(client,1,HANDLE,"deliver",Counter())
            release.set()
            await first
            clock[0] = 1112
            await u.check(client,1,HANDLE,"deliver",Counter())
        assert sent == [1100,1112]
        async with pilot() as db:
            assert (await db.get(u.UploadNotice, NEW)).status == "sent"
    asyncio.run(run())


def test_unverified_old_candidate_expires_without_notification(pilot, monkeypatch):
    clock = [1000]
    monkeypatch.setattr(u, "time", SimpleNamespace(time=lambda:clock[0]))
    posts = []
    def serve(req):
        if req.method == "POST":
            posts.append(req)
            return httpx.Response(204)
        if "/embed/" in req.url.path:
            return html("__FRONTITY_CONNECT_STATE__",profile([OLD] if clock[0] == 1000 else [NEW]))
        return httpx.Response(503)
    async def run():
        async with httpx.AsyncClient(transport=httpx.MockTransport(serve)) as c:
            for now in [1000,1100,1700,2001]:
                clock[0]=now
                await u.check(c,1,HANDLE,"deliver",Counter())
        assert not posts
        async with pilot() as db:
            assert await db.get(u.UploadNotice,NEW) is None
    asyncio.run(run())


def test_many_creators_do_not_repeat_or_announce_baseline(pilot, monkeypatch):
    clock = [1000]
    monkeypatch.setattr(u, "time", SimpleNamespace(time=lambda:clock[0]))
    posts = []
    def serve(req):
        if req.method == "POST":
            posts.append(json.loads(req.content)["content"])
            return httpx.Response(204)
        parts = req.url.path.split("/")
        handle = parts[2][1:] if parts[1] == "embed" else parts[1][1:]
        index = int(handle[1:])
        old = str(7000000000000000000 + index)
        new = str(7100000000000000000 + index)
        if parts[1] == "embed":
            ids = [old] if clock[0] == 1000 else [new, old]
            row = {"isReady":True,"isError":False,"userInfo":{"privateAccount":False,"uniqueId":handle,"id":str(index+100)},
                   "videoList":[{"id":v,"authorUniqueId":handle,"privateItem":False} for v in ids]}
            return html("__FRONTITY_CONNECT_STATE__",{"source":{"data":{"/embed/@"+handle:row}}})
        item = {"id": new, "author": {"uniqueId": handle, "id": str(index+100)}, "createTime": 1050,
                "desc": "#Playtopia" if index < 50 else "Other game"}
        return html("__UNIVERSAL_DATA_FOR_REHYDRATION__",{"__DEFAULT_SCOPE__":{"webapp.video-detail":{"itemInfo":{"itemStruct":item}}}})
    async def run():
        async with pilot.begin() as db:
            db.add_all(u.Subscription(id=i+10,platform="tiktok",tiktok_username=f"c{i}") for i in range(60))
        async with httpx.AsyncClient(transport=httpx.MockTransport(serve)) as c:
            for now in [1000,1100,1200]:
                clock[0]=now
                for i in range(60):
                    await u.check(c,i+10,f"c{i}","deliver",Counter())
        assert len(posts) == len(set(posts)) == 50
        async with pilot() as db:
            assert set(await db.scalars(select(u.UploadNotice.handle))) == {f"c{i}" for i in range(50)}
    asyncio.run(run())


@pytest.mark.parametrize("user_id,username,expected,allowed", [
    ("123456789", "display", "<@123456789>", {"parse": [], "users": ["123456789"]}),
    (None, "@creator", "@creator", {"parse": []}),
    (None, None, "@pilot", {"parse": []}),
    ("123><@&999", "everyone", "@everyone", {"parse": []}),
])
def test_upload_mentions_only_configured_user(pilot, upload_payload, user_id, username, expected, allowed):
    async def run():
        async with pilot.begin() as db:
            sub = await db.get(u.Subscription, 1)
            sub.discord_user_id, sub.discord_username = user_id, username
        sent = []
        def accept(req):
            sent.append(upload_payload(req))
            return httpx.Response(204)
        async with httpx.AsyncClient(transport=httpx.MockTransport(accept)) as client:
            assert await u.notice(client, 1, HANDLE, NEW, int(u.time.time()), "deliver") == "sent"
            assert await u.notice(client, 1, HANDLE, NEW, int(u.time.time()), "deliver") == "duplicate"
        assert len(sent) == 1
        assert sent[0]["content"] == f"{expected} posted a TikTok: {u.ROOT}/@{HANDLE}/video/{NEW}"
        assert sent[0]["allowed_mentions"] == allowed
    asyncio.run(run())


def test_rebaseline_and_monotonic_checkpoint(pilot):
    async def run():
        change = u.advance
        assert await change(1,HANDLE,"a",[OLD],1000,"observe") is None
        assert await change(1,HANDLE,"a",[NEW],900,"observe") is None
        assert await change(1,HANDLE,"a",[NEW],1100,"observe") == [(NEW,1000,1000)]
        assert await change(1,HANDLE,"b",[NEW],1200,"observe") is None
        assert await change(1,HANDLE,"b",[OLD],1300,"deliver") is None
        assert await change(1,HANDLE,"b",[PIN],2400,"deliver") is None
    asyncio.run(run())


def test_destination_isolation(pilot, monkeypatch):
    gs = SimpleNamespace(notifications_enabled=True, webhook_url="https://discordapp.com/api/webhooks/22/other")
    assert u.destination(gs) is None
    gs.webhook_url = ""
    gs.notifications_enabled = False
    assert u.destination(gs) is None
    gs.notifications_enabled = True
    monkeypatch.setattr(u.settings, "RELAY_URL", "https://example.test/live")
    assert u.destination(gs) is None


def test_unusable_pages_preserve_checkpoint(pilot, caplog):
    caplog.set_level("INFO", logger="app.uploads")
    async def run():
        counts = Counter()
        bad = profile([OLD])
        bad["source"]["data"]["/embed/@pilot"]["videoList"][0]["authorUniqueId"] = "other"
        for reply in [httpx.Response(403), httpx.Response(200,text="challenge"),
                      html("__FRONTITY_CONNECT_STATE__",bad), httpx.Response(200,content=b"x"*(u.MAX_BYTES+1))]:
            async with httpx.AsyncClient(transport=httpx.MockTransport(lambda req: reply)) as c:
                await u.check(c, 1, HANDLE, "deliver", counts)
        assert counts == {"feed_unverified":4}
        async with pilot() as db:
            assert await db.scalar(select(u.Subscription.upload_checkpoint)) is None
    asyncio.run(run())
    assert "handle=pilot reason=http_403" in caplog.text
    assert "handle=pilot reason=missing_page_state" in caplog.text
    assert "handle=pilot reason=unexpected_video" in caplog.text
    assert "handle=pilot reason=page_too_large" in caplog.text



def test_accelerated_upload_soak(pilot, monkeypatch):
    """Override UPLOAD_SOAK_CHECKS for a longer offline run using the real checkpoint."""
    import gc
    import os
    from tools.memory_soak import current_rss_mb

    runs = int(os.getenv("UPLOAD_SOAK_CHECKS", "50"))
    assert 1 <= runs <= 100000
    clock = [2000000000]
    monkeypatch.setattr(u, "time", SimpleNamespace(time=lambda: clock[0]))
    current = [OLD]
    posted = {}
    sends = []

    def serve(request):
        if request.method == "POST":
            sends.append(json.loads(request.content)["content"].split("/")[-1])
            return httpx.Response(204)
        if "/embed/" in request.url.path:
            return html("__FRONTITY_CONNECT_STATE__", profile(current))
        vid = request.url.path.split("/")[-1]
        return html("__UNIVERSAL_DATA_FOR_REHYDRATION__", video(vid, posted.get(vid, 100)))

    async def run():
        counts = Counter()
        samples = []
        async with httpx.AsyncClient(transport=httpx.MockTransport(serve)) as client:
            for i in range(runs):
                clock[0] += 300
                if i and i % 10 == 0:
                    vid = str(int(NEW) + i)
                    posted[vid] = clock[0] - 10
                current[:] = [OLD] + list(posted)[-5:]
                if i % 2:
                    current.reverse()
                    current.append(PIN)
                await u.check(client, 1, HANDLE, "deliver", counts)
                if i == 49 or i == runs - 1:
                    gc.collect()
                    samples.append(current_rss_mb())
        assert sends == list(posted)
        async with pilot() as db:
            persisted = (await db.scalars(select(u.UploadNotice.video_id))).all()
            assert set(persisted) == set(sends)
        print("upload soak:", runs, "checks;", len(sends), "distinct posts; RSS MiB:", samples)
    asyncio.run(run())


def test_missing_date_or_changed_author_never_sends(pilot):
    async def run():
        await u.advance(1, HANDLE, "123", [OLD], int(u.time.time()) - 20, "deliver")
        def serve(req):
            assert req.method == "GET"
            if "/embed/" in req.url.path:
                return html("__FRONTITY_CONNECT_STATE__", profile([NEW, PIN]))
            if req.url.path.endswith(NEW):
                return httpx.Response(200, text="no metadata")
            data = video(PIN, int(u.time.time()) - 1)
            data["__DEFAULT_SCOPE__"]["webapp.video-detail"]["itemInfo"]["itemStruct"]["author"]["id"] = "999"
            return html("__UNIVERSAL_DATA_FOR_REHYDRATION__", data)
        counts = Counter()
        async with httpx.AsyncClient(transport=httpx.MockTransport(serve)) as client:
            await u.check(client, 1, HANDLE, "deliver", counts)
        assert counts["date_unverified"] == 2
    asyncio.run(run())

def test_anchored_creator_cannot_be_replaced(pilot):
    async def run():
        async with pilot.begin() as db:
            sub = await db.get(u.Subscription, 1)
            sub.tiktok_user_id = "original"
        await u.advance(1, HANDLE, "someone-else", [NEW], 1100, "deliver")
        async with pilot() as db:
            assert await db.scalar(select(u.Subscription.upload_checkpoint)) is None
    asyncio.run(run())


def test_creator_tracking_preferences(pilot, monkeypatch):
    from datetime import datetime, timezone
    from unittest.mock import AsyncMock
    from app.infrastructure.persistence import repos
    from app.presentation.api import subscriptions as routes
    from app.schemas import SubscriptionStyleIn

    monkeypatch.setattr(repos, "async_session", pilot)
    monkeypatch.setattr(routes, "log_audit", AsyncMock())

    async def run():
        repo = repos.SubscriptionRepo()
        now = datetime.now(timezone.utc)
        actor = {"username": "operator"}
        await u.advance(1, HANDLE, "123", [OLD], 1000, "deliver")
        async with pilot() as db:
            await routes.update_style(1, SubscriptionStyleIn(track_live=False), db, actor)
        assert await repo.snapshot("tiktok") == []
        assert await repo.check_in(1, "tiktok", HANDLE, now) is None
        assert await u.advance(1, HANDLE, "123", [NEW], 1100, "deliver") == [(NEW, 1000, 1000)]
        async with pilot() as db:
            await routes.update_style(1, SubscriptionStyleIn(track_live=True, track_uploads=False), db, actor)
        assert [c.id for c in await repo.snapshot("tiktok")] == [1]
        assert await repo.check_in(1, "tiktok", "previous", now) is None
        assert await repo.check_in(1, "kick", HANDLE, now) is None
        assert await u.advance(1, HANDLE, "123", [PIN], 1200, "deliver") is None
        assert await u.notice(None, 1, HANDLE, PIN, 1200, "deliver") == "removed"
        async with pilot() as db:
            await routes.update_style(1, SubscriptionStyleIn(track_uploads=True), db, actor)
        assert await u.advance(1, HANDLE, "123", [NEW, PIN], 1300, "deliver") is None
    asyncio.run(run())


@pytest.mark.parametrize("case", ["ok", "empty", "blocked", "timeout", "configuration", "upstream", "no_match"])
def test_manual_upload_uses_separate_destination_and_preserves_history(pilot, monkeypatch, case, upload_payload):
    from fastapi import HTTPException
    from unittest.mock import AsyncMock
    from app.presentation.api import subscriptions as routes

    sends = []
    def serve(request):
        if request.method == "GET":
            if case == "blocked":
                return httpx.Response(403)
            if "/video/" in request.url.path:
                assert request.url.path.endswith("/" + NEW)
                detail = video(NEW, 100)
                if case == "no_match":
                    detail["__DEFAULT_SCOPE__"]["webapp.video-detail"]["itemInfo"]["itemStruct"]["desc"] = "other"
                return html("__UNIVERSAL_DATA_FOR_REHYDRATION__", detail)
            # Older pinned video first. Duplicate IDs must not duplicate the send.
            ids = [] if case == "empty" else [OLD, NEW, NEW]
            return html("__FRONTITY_CONNECT_STATE__", profile(ids))
        assert request.url.params["wait"] == "true"
        sends.append(upload_payload(request))
        if case == "configuration":
            return httpx.Response(503, text="Webhook routing not configured")
        if case == "upstream":
            return httpx.Response(502, text="private upstream information")
        if case == "timeout":
            raise httpx.ReadTimeout("lost response")
        return httpx.Response(200)

    client = httpx.AsyncClient(transport=httpx.MockTransport(serve))
    monkeypatch.setattr(routes.httpx, "AsyncClient", lambda **kwargs: client)
    monkeypatch.setattr(routes, "log_audit", AsyncMock())

    async def run():
        async with pilot() as db:
            call = routes.send_test_upload(1, db, {"username": "tester"})
            if case == "ok":
                assert (await call)["video_url"].endswith("/" + NEW)
            else:
                with pytest.raises(HTTPException) as exc:
                    await call
                assert exc.value.status_code == {"empty": 404, "no_match": 409}.get(case, 502)
                if case == "configuration" and u.settings.RELAY_URL:
                    assert "DISCORD_UPLOAD_WEBHOOK_URL" in exc.value.detail
                if case == "upstream":
                    assert "HTTP 502" in exc.value.detail and "private" not in exc.value.detail
                if case == "timeout":
                    assert "ReadTimeout" in exc.value.detail
        assert 1 not in routes._upload_tests_in_progress
        async with pilot() as db:
            assert await db.scalar(select(u.Subscription.upload_checkpoint)) is None
            assert await db.scalar(select(u.UploadNotice.video_id)) is None
    asyncio.run(run())
    expected = {"content": f"Testing upload\n{u.ROOT}/@{HANDLE}/video/{NEW}", "allowed_mentions": {"parse": []}}
    assert sends == ([expected] if case in ("ok", "timeout", "configuration", "upstream") else [])

def test_tiktok_backoff_is_separate_from_discord(monkeypatch):
    monkeypatch.setattr(u, "time", SimpleNamespace(monotonic=lambda: 100))
    pace = u.TikTokPace()

    async def run():
        for host, header, expected in [
            ("discord.com", "120", 0),
            ("www.tiktok.com", "120", 220),
            ("www.tiktok.com", "invalid", 130),
        ]:
            request = httpx.Request("GET", "https://" + host)
            await pace.response(httpx.Response(429, request=request, headers={"Retry-After": header}))
            assert pace.next_start == expected
    asyncio.run(run())


def test_bad_request_backoff_is_scoped_and_never_skips_pending(monkeypatch):
    monkeypatch.setattr(u, "time", SimpleNamespace(monotonic=lambda: 100))
    pace = u.TikTokPace()
    row = (1, HANDLE, None)
    for _ in range(3):
        assert pace.eligible(row, 100)
        pace.feed_result(1, HANDLE, "http_400")
    assert pace.eligible((1, "renamed", None), 400)
    assert pace.eligible((2, HANDLE, None), 400)
    assert pace.eligible((1, HANDLE, json.dumps({"pending": {NEW: 100}})), 400)
    assert not pace.eligible(row, 400)
    assert pace.eligible(row, 401)
    pace.feed_result(1, HANDLE, "http_400")
    assert pace.eligible(row, 700)
    pace.feed_result(1, HANDLE, None)
    assert not pace.bad_requests
    for reason in ("http_400", "http_400", "http_500", "http_400", "http_429"):
        pace.feed_result(1, HANDLE, reason)
        assert pace.eligible(row, 400)


def test_detail_rate_limit_preserves_pending_and_rotating_pins(pilot, monkeypatch):
    clock = [1000]
    monkeypatch.setattr(u, "time", SimpleNamespace(time=lambda: clock[0], monotonic=lambda: clock[0]))
    ids, details, posts = [OLD], [], []
    pace = u.TikTokPace()
    counts = Counter()

    async def sleep(delay):
        clock[0] += delay

    monkeypatch.setattr(u, "asyncio", SimpleNamespace(sleep=sleep, timeout=asyncio.timeout))

    def transport(req):
        if req.method == "POST":
            posts.append(json.loads(req.content))
            return httpx.Response(200)
        if "/embed/" in req.url.path:
            return html("__FRONTITY_CONNECT_STATE__", profile(ids))
        vid = req.url.path.split("/")[-1]
        details.append(vid)
        if len(details) == 1:
            return httpx.Response(429, headers={"Retry-After": "45"})
        return html("__UNIVERSAL_DATA_FOR_REHYDRATION__", video(vid, 1050 if vid == NEW else 900))

    async def run():
        async with httpx.AsyncClient(transport=httpx.MockTransport(transport),
                                     event_hooks={"response": [pace.response]}) as client:
            for ts, visible in [(1000, [OLD]), (1100, [NEW, PIN, OLD]), (1400, [OLD]),
                                (1500, [NEW, PIN, OLD]), (1600, [PIN, NEW])]:
                ids[:] = visible
                clock[0] = ts
                await pace.wait(5)
                await u.check(client, 1, HANDLE, "deliver", counts, pace=pace)
                if ts == 1100:
                    assert details == [NEW] and not posts
                    assert pace.next_start == 1150 and pace.limited == 1
        assert details == [NEW, NEW, PIN]
        assert len(posts) == 1 and NEW in posts[0]["content"]
        assert counts["sent"] == counts["outside_window"] == counts["date_unverified"] == 1
    asyncio.run(run())


def test_candidate_expiring_in_cooldown_skips_detail_and_delivery(pilot, monkeypatch):
    clock = [1000]
    monkeypatch.setattr(u, "time", SimpleNamespace(time=lambda: clock[0], monotonic=lambda: clock[0]))
    counts = Counter()
    pace = u.TikTokPace()

    async def sleep(delay):
        clock[0] += delay

    monkeypatch.setattr(u, "asyncio", SimpleNamespace(sleep=sleep, timeout=asyncio.timeout))

    def transport(req):
        assert "/embed/" in req.url.path and req.method == "GET"
        return html("__FRONTITY_CONNECT_STATE__", profile([NEW, OLD]))

    async def run():
        await u.advance(1, HANDLE, "123", [OLD], 1000, "deliver")
        clock[0] = 1100
        pace.next_start = 1000 + u.MAX_AGE + 1
        async with httpx.AsyncClient(transport=httpx.MockTransport(transport)) as client:
            await u.check(client, 1, HANDLE, "deliver", counts, pace=pace)
        assert counts["expired_during_wait"] == 1
        async with pilot() as db:
            checkpoint = json.loads(await db.scalar(select(u.Subscription.upload_checkpoint)))
            assert checkpoint["pending"] == {}
            assert await db.scalar(select(u.UploadNotice)) is None
    asyncio.run(run())


def test_delayed_embed_after_successful_empty_poll(pilot, monkeypatch):
    # Real gap: published 96s before the previous check, seen 407s after posting.
    clock = [1797261515]
    monkeypatch.setattr(u, "time", SimpleNamespace(time=lambda: clock[0]))
    ids = [OLD]
    dates = {NEW: 1797261719, PIN: clock[0], OLD: 100}

    def serve(req):
        assert req.method == "GET"
        if "/embed/" in req.url.path:
            return html("__FRONTITY_CONNECT_STATE__", profile(ids))
        vid = req.url.path.split("/")[-1]
        return html("__UNIVERSAL_DATA_FOR_REHYDRATION__", video(vid, dates[vid]))

    async def run():
        counts = Counter()
        async with httpx.AsyncClient(transport=httpx.MockTransport(serve)) as client:
            for at, visible in [(1797261515, [OLD]), (1797261815, [OLD]),
                                (1797262126, [NEW, PIN, OLD]), (1797262326, [OLD]),
                                (1797262426, [PIN, NEW, OLD])]:
                clock[0] = at
                ids[:] = visible
                await u.check(client, 1, HANDLE, "observe", counts)
        assert counts["observed"] == 1
        async with pilot() as db:
            assert (await db.scalars(select(u.UploadNotice.video_id))).all() == [NEW]
    asyncio.run(run())


@pytest.mark.parametrize("fields,expected", [
    ({"title": "Playing PLAYTOPIA"}, "match"),
    ({"desc": "#Ｐｌａｙｔｏｐｉａ"}, "match"),
    ({"contents": [{"desc": "Playtopia!"}]}, "match"),
    ({"challenges": [{"title": "Playtopia"}]}, "match"),
    ({"textExtra": [{"hashtagName": "playtopia"}]}, "match"),
    ({"author": {"signature": "playtopia"}, "music": {"title": "playtopia"}}, "unverified"),
    ({"desc": "other", "textExtra": [{"userUniqueId": "playtopia"}]}, "no_match"),
    ({"desc": None, "challenges": [None, 1]}, "unverified"),
])
def test_upload_keyword_fields(fields, expected):
    assert u.upload_eligibility(fields) == expected


def test_upload_caption_edit_must_match_while_fresh(pilot, monkeypatch):
    clock = [1000]
    monkeypatch.setattr(u, "time", SimpleNamespace(time=lambda: clock[0]))
    sends = []

    def serve(request):
        if request.method == "POST":
            sends.append(request)
            return httpx.Response(204)
        if "/embed/" in request.url.path:
            return html("__FRONTITY_CONNECT_STATE__", profile([OLD] if clock[0] == 1000 else [NEW, PIN]))
        vid = request.url.path.split("/")[-1]
        detail = video(vid, 1050)
        item = detail["__DEFAULT_SCOPE__"]["webapp.video-detail"]["itemInfo"]["itemStruct"]
        item["author"]["signature"] = "Playtopia"
        if clock[0] < (1400 if vid == NEW else 2000):
            item["desc"] = None if clock[0] == 1100 else "Other game"
        return html("__UNIVERSAL_DATA_FOR_REHYDRATION__", detail)

    async def run():
        counts = Counter()
        async with httpx.AsyncClient(transport=httpx.MockTransport(serve)) as client:
            for at in (1000, 1100, 1200, 1400, 1700, 2000):
                clock[0] = at
                await u.check(client, 1, HANDLE, "deliver", counts)
                assert len(sends) == int(at >= 1400)
        assert counts["playtopia_unverified"] == 2
        assert counts["playtopia_no_match"] >= 2
        async with pilot() as db:
            assert (await db.scalars(select(u.UploadNotice.video_id))).all() == [NEW]
    asyncio.run(run())

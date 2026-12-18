"""Phase 2 integration: real poll_once (adapters + generic sweep) vs sqlite.

Network is stubbed at the seams (checker.is_live, fetch_tiktok_profile,
send_webhook); everything else — adapters, sweep, sessions, bulk log flush —
runs for real against a throwaway sqlite file.
"""
import asyncio
from datetime import datetime, timedelta, timezone

import pytest

UTC = timezone.utc


@pytest.fixture()
def db(monkeypatch):
    from app.infrastructure.persistence.database import async_session, init_db
    from app.infrastructure.persistence.models import GlobalSettings, Subscription, SweepLog
    from sqlalchemy import delete, select
    import app.poller as poller
    monkeypatch.setattr(poller.settings, "TIKTOK_LIVE_TITLE_MODE", "enforce")

    async def _setup():
        await init_db()
        import app.poller as poller
        poller._last_room_cache.clear()
        async with async_session() as s:
            await s.execute(delete(SweepLog))
            await s.execute(delete(Subscription))
            gs = await s.get(GlobalSettings, 1)
            if gs is None:
                gs = GlobalSettings(id=1, webhook_url="https://discord.com/api/webhooks/1/abc")
                s.add(gs)
            else:
                gs.webhook_url = "https://discord.com/api/webhooks/1/abc"
            await s.commit()
    asyncio.run(_setup())
    yield
    async def _teardown():
        async with async_session() as s:
            await s.execute(delete(SweepLog))
            await s.execute(delete(Subscription))
            await s.commit()
    asyncio.run(_teardown())


def test_batch_stamp_preserves_times_and_ignores_stale_checks(db):
    from sqlalchemy import event, select
    from app.domain.entities import SweepRecord
    from app.infrastructure.persistence.database import async_session, engine
    from app.infrastructure.persistence.models import Subscription
    from app.infrastructure.persistence.repos import SubscriptionRepo

    async def run():
        now = datetime.now(UTC)
        async with async_session.begin() as session:
            subs = [Subscription(platform="tiktok", tiktok_username=f"batch{i}", is_live=True)
                    for i in range(105)]
            session.add_all(subs)
            await session.flush()
            records = [SweepRecord("tiktok", sub.tiktok_username, sub.id, None, "check_failed",
                                   False, None, None, 1, now + timedelta(seconds=i))
                       for i, sub in enumerate(subs)]
            subs[0].enabled = False
            subs[1].tiktok_username = "renamed"
            subs[2].track_live = False
            subs[3].last_checked_at = now + timedelta(days=1)
            subs[4].platform = "kick"
        statements = []
        def record(conn, cursor, statement, *args):
            statements.append(statement.split()[0].upper())
        event.listen(engine.sync_engine, "before_cursor_execute", record)
        try:
            stamped = await SubscriptionRepo().stamp_inconclusive_batch(records)
        finally:
            event.remove(engine.sync_engine, "before_cursor_execute", record)
        assert statements == ["UPDATE", "UPDATE"]
        assert stamped == {r.sub_id for r in records[5:]}
        async with async_session() as session:
            actual = (await session.scalars(select(Subscription).order_by(Subscription.id))).all()
            assert all(s.is_live for s in actual)
            assert all(actual[i].last_checked_at is None for i in (0, 1, 2, 4))
            assert actual[3].last_checked_at.replace(tzinfo=UTC) == now + timedelta(days=1)
            for sub, row in zip(actual[5:], records[5:]):
                assert sub.last_checked_at.replace(tzinfo=UTC) == row.created_at
    asyncio.run(run())


def test_offline_closes_open_session_in_two_writes_and_rejects_stale_checks(db):
    from sqlalchemy import event
    from app.infrastructure.persistence.database import async_session, engine
    from app.infrastructure.persistence.models import LiveSession, Subscription
    from app.infrastructure.persistence.repos import SubscriptionRepo

    async def run():
        now = datetime.now(UTC)
        async with async_session.begin() as session:
            sub = Subscription(tiktok_username="offline", platform="tiktok", is_live=True,
                               last_checked_at=now, first_not_found_at=now)
            session.add(sub)
            await session.flush()
            sid = sub.id
            live = LiveSession(subscription_id=sid, handle="offline", started_at=now)
            session.add(live)
            await session.flush()
            live_id = live.id
        repo = SubscriptionRepo()
        assert not await repo.mark_offline(sid, "tiktok", "old", now)
        assert not await repo.mark_offline(sid, "kick", "offline", now)
        assert not await repo.mark_offline(sid, "tiktok", "offline", now - timedelta(seconds=1))
        statements = []
        def record(conn, cursor, statement, *args):
            statements.append(statement.split()[0].upper())
        event.listen(engine.sync_engine, "before_cursor_execute", record)
        end = now + timedelta(seconds=60)
        try:
            assert await repo.mark_offline(sid, "tiktok", "offline", end)
        finally:
            event.remove(engine.sync_engine, "before_cursor_execute", record)
        assert statements == ["UPDATE", "UPDATE"]
        async with async_session.begin() as session:
            sub = await session.get(Subscription, sid)
            assert not sub.is_live and sub.first_not_found_at is None
            assert sub.last_checked_at.replace(tzinfo=UTC) == end
            live = await session.get(LiveSession, live_id)
            assert live.ended_at.replace(tzinfo=UTC) == end
            await session.delete(live)
    asyncio.run(run())


def _add_sub(handle):
    from app.infrastructure.persistence.database import async_session
    from app.infrastructure.persistence.models import Subscription

    async def _go():
        async with async_session() as s:
            s.add(Subscription(platform="tiktok", tiktok_username=handle))
            await s.commit()
    asyncio.run(_go())


def _run_poll(monkeypatch, is_live, notified_ok=True):
    import app.poller as poller
    import app.infrastructure.checkers.tiktok as tt
    import app.infrastructure.persistence.repos as repos
    from app.infrastructure.checkers.tiktok import LiveInfo

    async def fake_is_live(username):
        clean = username.strip().lstrip("@").lower()
        return is_live.get(clean, LiveInfo(is_live=False, username=clean))

    async def fake_profile(username):
        return None

    sent = []

    async def fake_send(url, payload, timeout=10):
        sent.append(payload)
        return notified_ok

    monkeypatch.setattr(tt.checker, "is_live", fake_is_live)
    monkeypatch.setattr(tt, "fetch_tiktok_profile", fake_profile)
    monkeypatch.setattr(repos, "send_webhook", fake_send)
    out = asyncio.run(poller.poll_once())
    return out, sent


def _sub(handle):
    from app.infrastructure.persistence.database import async_session
    from app.infrastructure.persistence.models import Subscription
    from sqlalchemy import select

    async def _go():
        async with async_session() as s:
            r = await s.execute(select(Subscription).where(Subscription.tiktok_username == handle))
            sub = r.scalar_one()
            return dict(is_live=sub.is_live, room=sub.last_room_id,
                        notified_at=sub.last_notified_at,
                        first_nf=sub.first_not_found_at, checked=sub.last_checked_at)
    return asyncio.run(_go())


def _logs(handle):
    from app.infrastructure.persistence.database import async_session
    from app.infrastructure.persistence.models import SweepLog
    from sqlalchemy import select

    async def _go():
        async with async_session() as s:
            r = await s.execute(select(SweepLog).where(SweepLog.handle == handle)
                                .order_by(SweepLog.id))
            return [(x.is_live, x.error, x.notified, x.detail) for x in r.scalars().all()]
    return asyncio.run(_go())


def test_cycle_reads_global_settings_once(db):
    from sqlalchemy import event
    from app import poller
    from app.infrastructure.persistence.database import engine

    reads = []

    def capture(conn, cursor, sql, *args):
        if "FROM global_settings" in sql:
            reads.append(sql)

    event.listen(engine.sync_engine, "before_cursor_execute", capture)
    try:
        result = asyncio.run(poller.poll_cycle())
    finally:
        event.remove(engine.sync_engine, "before_cursor_execute", capture)
    assert [platform["checked"] for platform in result] == [0, 0, 0]
    assert len(reads) == 1


def test_inconclusive_stamp_uses_one_write_and_rejects_stale_handles(db):
    from sqlalchemy import event, select
    from app.infrastructure.persistence.database import async_session, engine
    from app.infrastructure.persistence.models import Subscription
    from app.infrastructure.persistence.repos import SubscriptionRepo

    _add_sub("creator")
    writes = []

    def capture(conn, cursor, sql, *args):
        writes.append(sql.upper())

    async def run():
        async with async_session() as session:
            sub_id = await session.scalar(select(Subscription.id))
        repo = SubscriptionRepo()
        now = datetime.now(UTC)
        event.listen(engine.sync_engine, "before_cursor_execute", capture)
        try:
            assert not await repo.stamp_inconclusive(sub_id, "previous_handle", now)
            assert await repo.stamp_inconclusive(sub_id, "creator", now)
        finally:
            event.remove(engine.sync_engine, "before_cursor_execute", capture)
        assert len(writes) == 2
        assert all(sql.startswith("UPDATE") and "RETURNING" not in sql for sql in writes)
    asyncio.run(run())
    assert _sub("creator")["checked"] is not None


def test_offline_sweep_end_to_end(db, monkeypatch):
    _add_sub("offline_anna")
    out, sent = _run_poll(monkeypatch, {})
    assert (out["checked"], out["notified"]) == (1, 0)
    assert sent == []
    assert _sub("offline_anna")["checked"] is not None
    assert _logs("offline_anna") == [(False, None, False, "offline")]


def test_live_notify_then_dedup(db, monkeypatch):
    from app.infrastructure.checkers.tiktok import LiveInfo
    _add_sub("live_bob")
    out, sent = _run_poll(monkeypatch, {"live_bob": LiveInfo(True, "room7", "live_bob", live_title="Playtopia")})
    assert (out["checked"], out["notified"]) == (1, 1)
    assert len(sent) == 1
    assert _sub("live_bob")["room"] == "room7"
    # second sweep, same room -> dedup, no second send
    out, sent = _run_poll(monkeypatch, {"live_bob": LiveInfo(True, "room7", "live_bob", live_title="Playtopia")})
    assert (out["checked"], out["notified"]) == (1, 0)
    assert sent == []
    rows = _logs("live_bob")
    assert rows[0][2] is True and rows[1][3] == "dedup skip — same room"


def test_title_change_releases_one_notification_in_same_room(db, monkeypatch):
    from app.infrastructure.checkers.tiktok import LiveInfo
    handle = "title_change"
    _add_sub(handle)
    for title in ("other", None):
        out, sent = _run_poll(monkeypatch, {handle: LiveInfo(True, "room88", handle, live_title=title)})
        assert out["notified"] == 0 and sent == []
    out, sent = _run_poll(monkeypatch, {handle: LiveInfo(True, "room88", handle, live_title="PLAYTOPIA now")})
    assert out["notified"] == 1 and len(sent) == 1
    out, sent = _run_poll(monkeypatch, {handle: LiveInfo(True, "room88", handle, live_title="PLAYTOPIA now")})
    assert out["notified"] == 0 and sent == []


def test_title_gate_recovery_survives_restart_and_room_change(db, monkeypatch):
    import app.poller as poller
    from app.infrastructure.checkers.tiktok import LiveInfo

    handle = "title_restart"
    _add_sub(handle)
    def poll(room, title):
        return _run_poll(monkeypatch, {handle: LiveInfo(True, room, handle, live_title=title)})

    for title in (None, "  ", "another game"):
        assert poll("room1", title)[1] == []
    poller._last_room_cache.clear()  # Simulate a process restart.
    assert len(poll("room1", "Playing pLaYtOpIa today")[1]) == 1
    poller._last_room_cache.clear()
    assert poll("room1", "PLAYTOPIA")[1] == []
    assert poll("room1", "another game")[1] == []
    assert poll("room1", "playtopia again")[1] == []
    assert poll("room2", None)[1] == []
    assert len(poll("room2", "playtopia")[1]) == 1


def test_title_gate_retries_failed_webhook_in_same_room(db, monkeypatch):
    from app.infrastructure.checkers.tiktok import LiveInfo

    handle = "title_send_retry"
    _add_sub(handle)
    live = {handle: LiveInfo(True, "room1", handle, live_title="playtopia")}
    out, attempts = _run_poll(monkeypatch, live, notified_ok=False)
    assert out["notified"] == 0 and len(attempts) == 1
    out, attempts = _run_poll(monkeypatch, live)
    assert out["notified"] == 1 and len(attempts) == 1
    assert _run_poll(monkeypatch, live)[1] == []


def test_not_found_tracked_end_to_end(db, monkeypatch):
    from app.infrastructure.checkers.tiktok import LiveInfo
    _add_sub("ghost_renamed")
    out, sent = _run_poll(
        monkeypatch, {"ghost_renamed": LiveInfo(False, None, "ghost_renamed", "not_found")})
    assert (out["checked"], out["notified"]) == (1, 0)
    assert _sub("ghost_renamed")["first_nf"] is not None
    assert _logs("ghost_renamed")[0][1] == "not_found"


def test_maintenance_preserves_long_running_stream(db, monkeypatch):
    from datetime import timedelta
    from sqlalchemy import select
    from app.infrastructure.persistence.database import async_session
    from app.infrastructure.persistence.models import Subscription
    from app.infrastructure.checkers.tiktok import LiveInfo
    from app.poller import maintenance

    handle = "marathon"
    _add_sub(handle)
    status = {handle: LiveInfo(True, "marathon-room", handle, live_title="Playtopia")}
    _, sent = _run_poll(monkeypatch, status)
    assert len(sent) == 1

    async def age_and_maintain():
        async with async_session() as session:
            sub = (await session.scalars(select(Subscription).where(
                Subscription.tiktok_username == handle))).one()
            sub.last_live_at = datetime.now(UTC) - timedelta(hours=8)
            await session.commit()
        await maintenance()

    asyncio.run(age_and_maintain())
    assert _sub(handle)["is_live"]
    _, sent = _run_poll(monkeypatch, status)
    assert sent == []


def test_manual_offline_closes_session_and_forgets_only_its_platform(db, monkeypatch):
    from sqlalchemy import select
    import app.poller as poller
    from app.infrastructure.checkers.tiktok import LiveInfo
    from app.infrastructure.persistence.database import async_session
    from app.infrastructure.persistence.models import LiveSession, Subscription
    from app.presentation.api.subscriptions import mark_offline

    handle = "manual_reset"
    _add_sub(handle)
    _run_poll(monkeypatch, {handle: LiveInfo(True, "room8", handle, live_title="Playtopia")})
    poller._last_room_cache["yt:" + handle] = "different-room"

    async def reset():
        async with async_session() as session:
            sub = (await session.scalars(select(Subscription).where(
                Subscription.tiktok_username == handle))).one()
            for _ in range(2):
                await mark_offline(sub.id, session, {"username": "operator"})
            rows = (await session.scalars(select(LiveSession).where(
                LiveSession.handle == handle))).all()
            assert rows and all(row.ended_at is not None for row in rows)
    asyncio.run(reset())
    assert not _sub(handle)["is_live"]
    assert "tt:" + handle not in poller._last_room_cache
    assert poller._last_room_cache["yt:" + handle] == "different-room"


def test_missing_room_id_does_not_repeat_notification(db, monkeypatch):
    from app.infrastructure.checkers.tiktok import LiveInfo
    handle = "room_recovery"
    _add_sub(handle)
    counts = []
    for room in ("live-" + handle, "real-1", "live-" + handle, "real-1", "real-2"):
        _, sent = _run_poll(monkeypatch, {handle: LiveInfo(True, room, handle, live_title="Playtopia")})
        counts.append(len(sent))
    assert counts == [1, 0, 0, 0, 1]


def test_offline_sweep_closes_previous_live_session(db, monkeypatch):
    from sqlalchemy import select
    from app.infrastructure.checkers.tiktok import LiveInfo
    from app.infrastructure.persistence.database import async_session
    from app.infrastructure.persistence.models import LiveSession

    handle = "stream_ended"
    _add_sub(handle)
    _run_poll(monkeypatch, {handle: LiveInfo(True, "room-to-close", handle, live_title="Playtopia")})
    _run_poll(monkeypatch, {})

    async def check_history():
        async with async_session() as session:
            rows = (await session.scalars(select(LiveSession).where(
                LiveSession.handle == handle))).all()
            assert rows and all(row.ended_at is not None for row in rows)
    asyncio.run(check_history())
    assert not _sub(handle)["is_live"]

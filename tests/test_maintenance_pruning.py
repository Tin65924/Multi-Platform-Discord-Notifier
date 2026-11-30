import asyncio


def test_prune_is_throttled_and_retries_failure(monkeypatch):
    from app import poller

    class Session:
        attempts = 0
        commits = 0
        rollbacks = 0
        fail = False

        async def __aenter__(self):
            return self

        async def __aexit__(self, *args):
            pass

        async def execute(self, query, params):
            assert "DELETE FROM sweep_logs" in str(query)
            assert "cut" in params
            self.attempts += 1
            if self.fail:
                raise RuntimeError("database unavailable")

        async def commit(self):
            self.commits += 1

        async def rollback(self):
            self.rollbacks += 1

    session = Session()
    tick = [1000.0]

    async def no_renames(session, now):
        pass

    monkeypatch.setattr(poller, "async_session", lambda: session)
    monkeypatch.setattr(poller, "_maintenance_renames", no_renames)
    monkeypatch.setattr(poller, "_last_log_prune", None)
    monkeypatch.setattr(poller.time, "monotonic", lambda: tick[0])

    async def run():
        await poller.maintenance()
        await poller.maintenance()
        assert (session.attempts, session.commits) == (1, 1)
        tick[0] += poller._LOG_PRUNE_INTERVAL
        session.fail = True
        await poller.maintenance()
        assert (session.attempts, session.rollbacks) == (2, 1)
        session.fail = False
        await poller.maintenance()
        assert (session.attempts, session.commits) == (3, 2)

    asyncio.run(run())

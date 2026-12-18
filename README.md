# Playtopia Stream

Multi-platform LIVE → Discord notifier (TikTok, YouTube, Kick; Twitch stored, poller pending). Optimized for ~60 creators on Render Free + Neon.

## Deploy (GitHub -> Render, no Docker)

1. Push repo to GitHub.
2. Render -> New Web Service -> Connect repo -> Runtime Python (or apply `render.yaml`)
   - Build: `pip install -r requirements.txt`
   - Start: `uvicorn app.main:app --host 0.0.0.0 --port $PORT`
   - Health: `/health`
3. Env vars in Render (see `render.yaml` for the full list):
   - `DATABASE_URL` = Neon `postgresql://...?ssl=require`
   - `APP_SECRET_KEY` = Generate
   - `SUPERADMIN_USER=superadmin`, `SUPERADMIN_PASS` = Generate (copy it — first login)
   - Platform keys as needed: `KICK_CLIENT_ID/SECRET`, `TWITCH_CLIENT_ID/SECRET`, `YOUTUBE_API_KEY`, `TIKTOK_SESSION_ID`
   - Leave `TT_COOKIE_PROVIDER=off` on Render (no browsers installed)
4. Deploy -> open `https://your-app.onrender.com/` -> log in as superadmin -> Defaults tab -> save webhook.
5. Schedule one unauthenticated `GET https://your-app.onrender.com/health` every 5 minutes. At this cadence a single job runs 288 times a day. It checks the running tasks without querying the database or initiating a sweep. Inspect the JSON `status` as well as the HTTP response. A stopped LIVE task or a stopped, enabled upload task returns `degraded` with HTTP 200. A running task alone cannot prove that TikTok is responding.
   - The internal polling loop runs independently. An external `/api/cron/poll` is optional, requires `CRON_SECRET`, and can add extra platform traffic. Avoid scheduling both for keep-alive.

First deploy runs DB migrations automatically (`init_db`): creates tables, backfills the `platform` column, and swaps the handle-unique index for the composite `(platform, handle)` one. Safe to redeploy — all steps are idempotent.

## Local dev

```powershell
python -m venv venv
.\venv\Scripts\activate
pip install -r requirements.txt
pip install -r requirements-test.txt  # pytest, local/CI only (never on Render)
copy .env.example .env  # sqlite default; fill platform keys as needed
.\venv\Scripts\python -m pytest tests -q
uvicorn app.main:app --reload
```

## Security

- No secrets in repo, only `.env.example` (`.env` is gitignored)
- Session login (admin/superadmin roles, pbkdf2 hashes, 10-attempts/5-min per-IP rate limit); `/api/cron/poll` requires a configured `CRON_SECRET`
- Webhook URL validated by regex; creator handles normalized per platform; SQL via ORM
- Logs redacted (webhook URLs, DB URL) — see `app/logging_config.py`
- Platform secrets are server-side only, never sent to the frontend

## Architecture (pragmatic Clean Architecture)

Dependency direction only: `presentation → application → domain ← infrastructure`.

- `app/domain/` — pure entities, `CheckOutcome` taxonomy, ports (Protocols). No third-party imports (enforced by test).
- `app/application/` — one generic sweep (`sweep.py`) + pure notify policy. All branching lives here; fully unit-tested.
- `app/infrastructure/` — side effects: `checkers/` (one folder per platform + port), `persistence/` (models, engine, repo implementations), `notify/` (Discord embeds/sender), `media/` (photo uploads), `scheduler/` (poll loop, memory guard, schedule state).
- `app/presentation/api/` — one router per resource; thin (parse → service → shape).
- `app/poller.py` — sweep wrappers + maintenance only. `app/core` stays at top level (`config.py`, `security.py`, `logging_config.py`).
- `tests/` — 50+ tests: pure characterization, sweep fakes, sqlite end-to-end, route inventory.

## How it works

- One row per platform account (`platform` + handle, composite unique). Same name can live on TikTok *and* Kick; never twice on one platform.
- One generic sweep (`application/sweep.py`) drives all platforms; adapters live in `infrastructure/checkers/` (TikTok via TikTokLive lib, YouTube keyless page parse + optional API confirm, Kick official API).
- Deduplication by session id (`room_id`/`videoId`/`start_time`) + 15 min cooldown. Inconclusive checks preserve card state instead of flipping offline.
- Dashboard: platform filter card, creator cards grid, EDIT/PREVIEW/REMOVE/TEST/FORCE per card, global defaults, admins + audit (superadmin).

## TikTok upload pilot

Livestream and Uploads can be selected independently when adding or editing a TikTok creator. Both default to on. Resuming uploads silently baselines the currently visible posts. The upload worker checks opted-in handles through public creator embeds and logs counts under `TikTok uploads`. It runs alongside the web process, at most one request at a time, targeting five-minute sweeps while the process is awake. An external LIVE cron call does not start an upload sweep.

- `TIKTOK_UPLOAD_MODE=observe` discovers posts without sending. Set `off` to stop upload checks.
- For direct delivery, configure a separate Discord webhook in Render as `TIKTOK_UPLOAD_WEBHOOK_URL`, and restart. Delivery is the default when the mode is unset. An explicit `observe` or `off` setting must be changed to `deliver` to send alerts. Keep the livestream webhook in Dashboard Defaults or `DASHBOARD_WEBHOOK_URL`. Different tokens for the same webhook ID are still the same destination. With a [Cloudflare relay](worker/README.md), configure both Discord webhook URLs on the Worker. Both automatic and test uploads select its upload destination. The global notification pause applies to uploads as well.
- Compare observed uploads with real creator posts from the deployment before switching to delivery. Review `feed_unverified`, `date_unverified`, `observed`, and `outside_window` in sweep logs. Mode changes, creator changes, initial discovery and gaps over 15 minutes establish silent baselines.
- A newly visible video must belong to the same numeric creator ID, have a verified publication time after the start of continuous coverage, be no more than 15 minutes old and satisfy the Playtopia text check. This allows late appearances in public embeds. Only the current selection and up to 80 recent IDs are retained for recognizing rotating pins. Pending date checks expire separately, measured from the preceding successful feed check. Embeds can omit posts and are sometimes blocked.
- The `upload_notices` table records verified candidates by unique video ID. A delivery claim commits before the HTTP POST. Only a confirmed Discord rate limit permits another attempt after a POST, subject to the original expiry. A crash, timeout, rejection or ambiguous response never triggers an automatic resend. Enablement never replays observation history.
- Check `tiktok_429` per upload sweep for TikTok throttling, including video details. After three consecutive HTTP 400 feed responses, only that creator may skip one scheduled check. Pending candidates bypass the skip. LIVE logs show `inconclusive` in the same TikTok, YouTube and Kick order as `checked`. An inconclusive result preserves the previous LIVE state.

To run the accelerated offline soak in PowerShell:

```powershell
$env:UPLOAD_SOAK_CHECKS = "3000"
python -m pytest -q -s tests/test_upload_pilot.py
```

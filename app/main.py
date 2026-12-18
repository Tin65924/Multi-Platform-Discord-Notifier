import asyncio
import logging
from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI, Request
from fastapi.responses import HTMLResponse, JSONResponse, RedirectResponse
from fastapi.staticfiles import StaticFiles
from fastapi.templating import Jinja2Templates
from starlette.middleware.sessions import SessionMiddleware

from .logging_config import setup_logging
from .config import get_settings
from .uploads import upload_loop
from .infrastructure.persistence.database import init_db, engine
from .infrastructure.checkers.tiktok import checker as tiktok_checker, close_profile_client
from .infrastructure.checkers.youtube import checker as youtube_checker
from .security import get_current_user
from .presentation.api.auth import router as auth_router
from .presentation.api.admins import router as admins_router
from .presentation.api.subscriptions import router as subscriptions_router
from .presentation.api.logs import router as logs_router
from .presentation.api.schedule import router as schedule_router
from .presentation.api.settings import router as settings_router
from .presentation.api.media import router as media_router
from .presentation.api.analytics import router as analytics_router
from .presentation.api.misc import router as misc_router
from .infrastructure.scheduler.loop import poll_loop

settings = get_settings()
setup_logging(settings.LOG_LEVEL)
logger = logging.getLogger(__name__)

poll_task: asyncio.Task | None = None
upload_task: asyncio.Task | None = None


async def _warm_cookies():
    try:
        from .infrastructure.checkers.cookies import get_cookies

        cookies = await get_cookies()
        logger.info(f"cookie pre-warm: {sorted(cookies.keys()) or 'none (fallback modes active)'}")
    except Exception as e:
        logger.debug(f"cookie pre-warm failed err={type(e).__name__}")


@asynccontextmanager
async def lifespan(app: FastAPI):
    global poll_task, upload_task
    warm_task = None
    upload_task = None
    try:
        await init_db()
        tiktok_checker.start()
        if (getattr(settings, "TT_COOKIE_PROVIDER", "off") or "off").lower() != "off":
            warm_task = asyncio.create_task(_warm_cookies())
        poll_task = asyncio.create_task(poll_loop())
        if settings.TIKTOK_UPLOAD_MODE != "off":
            upload_task = asyncio.create_task(upload_loop())
        logger.info("app started, poller running")
        yield
    finally:
        tasks = [task for task in (poll_task, warm_task, upload_task) if task is not None]
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        poll_task = None
        upload_task = None
        results = await asyncio.gather(
            tiktok_checker.aclose(), close_profile_client(),
            youtube_checker.aclose(), engine.dispose(), return_exceptions=True,
        )
        for result in results:
            if isinstance(result, BaseException):
                logger.error("shutdown cleanup failed err=%s", type(result).__name__)
        logger.info("app shutdown")


app = FastAPI(title="Playtopia Stream", lifespan=lifespan)
app.add_middleware(SessionMiddleware, secret_key=settings.APP_SECRET_KEY, max_age=86400 * 7)

BASE_DIR = Path(__file__).resolve().parent
templates = Jinja2Templates(directory=str(BASE_DIR / "templates"))

for _r in (auth_router, admins_router, subscriptions_router, logs_router,
           schedule_router, settings_router, media_router, analytics_router,
           misc_router):
    app.include_router(_r, prefix="/api")


@app.get("/health")
async def health():
    ready = poll_task is not None and not poll_task.done()
    uploads_running = upload_task is not None and not upload_task.done()
    healthy = ready and (settings.TIKTOK_UPLOAD_MODE == "off" or uploads_running)
    return {"status": "ok" if healthy else "degraded", "poller_running": ready,
            "uploads_running": uploads_running}


@app.get("/login", response_class=HTMLResponse)
async def login_page(request: Request):
    if await get_current_user(request):
        return RedirectResponse(url="/", status_code=302)
    return templates.TemplateResponse("login.html", {"request": request})


async def _require_page_auth(request: Request):
    if not await get_current_user(request):
        return RedirectResponse(url="/login", status_code=302)
    return None


@app.get("/", response_class=HTMLResponse)
async def dashboard(request: Request):
    if not await get_current_user(request):
        return RedirectResponse(url="/login", status_code=302)
    return templates.TemplateResponse("dashboard.html", {"request": request})


@app.get("/dashboard")
async def dashboard2():
    return RedirectResponse(url="/", status_code=302)


if (BASE_DIR / "static").exists():
    app.mount("/static", StaticFiles(directory=str(BASE_DIR / "static")), name="static")


@app.exception_handler(Exception)
async def generic_handler(request: Request, exc: Exception):
    logger.exception(f"unhandled {type(exc).__name__}")
    return JSONResponse(status_code=500, content={"detail": "Internal error"})

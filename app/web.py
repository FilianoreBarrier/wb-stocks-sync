import asyncio
import logging
from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI, Request
from fastapi.responses import HTMLResponse, JSONResponse, RedirectResponse
from fastapi.templating import Jinja2Templates

from app.config import Settings
from app.storage import SyncStorage
from app.sync_service import SyncService

logger = logging.getLogger("web")


async def _scheduler_loop(sync_service: SyncService, interval_seconds: int) -> None:
    while True:
        try:
            await sync_service.run_once(mode="scheduled")
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("Необработанная ошибка в фоновом цикле синхронизации")
        await asyncio.sleep(interval_seconds)


def create_app(
    settings: Settings,
    storage: SyncStorage,
    sync_service: SyncService,
    enable_scheduler: bool = True,
) -> FastAPI:
    templates_dir = Path(__file__).resolve().parent.parent / "templates"
    templates = Jinja2Templates(directory=str(templates_dir))

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        task = None
        if enable_scheduler:
            task = asyncio.create_task(
                _scheduler_loop(sync_service, settings.sync_interval_seconds)
            )
        try:
            yield
        finally:
            if task:
                task.cancel()
                try:
                    await task
                except asyncio.CancelledError:
                    pass

    app = FastAPI(title="WB FBS Stocks Sync", lifespan=lifespan)

    @app.get("/", response_class=HTMLResponse)
    async def dashboard(request: Request):
        latest_run = storage.get_latest_run()
        recent_runs = storage.get_recent_runs(limit=10)
        return templates.TemplateResponse(
            request=request,
            name="index.html",
            context={
                "latest_run": latest_run,
                "recent_runs": recent_runs,
                "settings": settings,
            },
        )

    @app.get("/api/status", response_class=JSONResponse)
    async def api_status():
        return {
            "latest_run": storage.get_latest_run(),
            "recent_runs": storage.get_recent_runs(limit=10),
        }

    @app.post("/run-now")
    async def run_now():
        await sync_service.run_once(mode="manual")
        return RedirectResponse(url="/", status_code=303)

    @app.post("/confirm-zero")
    async def confirm_zero():
        storage.set_zero_confirmed(True)
        await sync_service.run_once(mode="manual_zero_confirmed", force_zero=True)
        return RedirectResponse(url="/", status_code=303)

    return app

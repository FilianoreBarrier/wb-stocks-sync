from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from sqlalchemy import Integer, JSON, String, Text, create_engine, select
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column, sessionmaker


class Base(DeclarativeBase):
    pass


class SyncRun(Base):
    __tablename__ = "sync_runs"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    started_at: Mapped[str] = mapped_column(String(64), nullable=False)
    finished_at: Mapped[str | None] = mapped_column(String(64), nullable=True)
    status: Mapped[str] = mapped_column(String(32), nullable=False)
    mode: Mapped[str] = mapped_column(String(32), nullable=False)
    warehouse_id: Mapped[int | None] = mapped_column(Integer, nullable=True)
    warehouse_name: Mapped[str | None] = mapped_column(String(128), nullable=True)
    total_rows: Mapped[int] = mapped_column(Integer, default=0)
    updated_count: Mapped[int] = mapped_column(Integer, default=0)
    failed_count: Mapped[int] = mapped_column(Integer, default=0)
    message: Mapped[str] = mapped_column(Text, default="")
    errors: Mapped[list[dict[str, Any]]] = mapped_column(JSON, default=list)

    def to_dict(self) -> dict[str, Any]:
        return {
            "id": self.id,
            "started_at": self.started_at,
            "finished_at": self.finished_at,
            "status": self.status,
            "mode": self.mode,
            "warehouse_id": self.warehouse_id,
            "warehouse_name": self.warehouse_name,
            "total_rows": self.total_rows,
            "updated_count": self.updated_count,
            "failed_count": self.failed_count,
            "message": self.message,
            "errors": self.errors or [],
        }


class AppState(Base):
    __tablename__ = "app_state"

    key: Mapped[str] = mapped_column(String(64), primary_key=True)
    value: Mapped[str] = mapped_column(String(255), nullable=False)


class SyncStorage:
    def __init__(self, db_path: str) -> None:
        path = Path(db_path)
        path.parent.mkdir(parents=True, exist_ok=True)
        self.engine = create_engine(
            f"sqlite:///{path.as_posix()}",
            connect_args={"check_same_thread": False},
        )
        self.SessionLocal = sessionmaker(bind=self.engine, expire_on_commit=False)
        Base.metadata.create_all(self.engine)

    def create_run(self, mode: str) -> int:
        now = datetime.now(timezone.utc).isoformat()
        with self.SessionLocal() as session:
            run = SyncRun(started_at=now, status="RUNNING", mode=mode)
            session.add(run)
            session.commit()
            return run.id

    def finish_run(
        self,
        run_id: int,
        status: str,
        warehouse_id: int | None = None,
        warehouse_name: str | None = None,
        total_rows: int = 0,
        updated_count: int = 0,
        errors: list[dict[str, Any]] | None = None,
        message: str = "",
    ) -> None:
        now = datetime.now(timezone.utc).isoformat()
        errors_list = errors or []
        with self.SessionLocal() as session:
            run = session.get(SyncRun, run_id)
            if not run:
                return
            run.finished_at = now
            run.status = status
            run.warehouse_id = warehouse_id
            run.warehouse_name = warehouse_name
            run.total_rows = total_rows
            run.updated_count = updated_count
            run.failed_count = len(errors_list)
            run.message = message
            run.errors = errors_list
            session.commit()

    def get_latest_run(self) -> dict[str, Any] | None:
        with self.SessionLocal() as session:
            stmt = select(SyncRun).order_by(SyncRun.id.desc()).limit(1)
            run = session.scalar(stmt)
            return run.to_dict() if run else None

    def get_recent_runs(self, limit: int = 10) -> list[dict[str, Any]]:
        with self.SessionLocal() as session:
            stmt = select(SyncRun).order_by(SyncRun.id.desc()).limit(limit)
            runs = session.scalars(stmt).all()
            return [r.to_dict() for r in runs]

    def set_zero_confirmed(self, confirmed: bool) -> None:
        val = "1" if confirmed else "0"
        with self.SessionLocal() as session:
            state = session.get(AppState, "zero_confirmed")
            if state:
                state.value = val
            else:
                session.add(AppState(key="zero_confirmed", value=val))
            session.commit()

    def is_zero_confirmed(self) -> bool:
        with self.SessionLocal() as session:
            state = session.get(AppState, "zero_confirmed")
            return bool(state and state.value == "1")

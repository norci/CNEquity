"""Commodity futures continuous bars (L1-adjacent)."""

from __future__ import annotations

import logging
import uuid
from datetime import date, timedelta

import polars as pl

from cnequity.config import Config
from cnequity.datasets.commodity_bars.source import (
    DEFAULT_BACKFILL_START,
    RECHECK_DAYS,
    fetch_commodity_bars,
    fetch_commodity_bars_range,
    fetch_offshore_commodity_bars_range,
)
from cnequity.datasets.futures_basis.source import fetch_futures_basis
from cnequity.datasets.futures_cftc.source import fetch_futures_cftc
from cnequity.datasets.futures_inventory.source import fetch_futures_inventory
from cnequity.orchestrator.outcomes import SourceUnavailableError
from cnequity.orchestrator.registry import register_step
from cnequity.run_scope import backfill_of
from cnequity.sources import pp100ppi
from cnequity.steps.common import incremental_window, list_trading_dates
from cnequity.steps.http_common import run_incremental_fetched, write_fetched

logger = logging.getLogger(__name__)


def _backfill_range(config: Config, trade_date: date, run_id: str) -> dict:
    """Write a whole backfill window from one range fetch.

    Sina answers a contract with its entire history in one request, so the
    source returns every session of the window at once. The generic
    backfill path accepts only rows dated the run day and rejected all of
    them, which is why no domestic history before the daily run ever landed.
    Rows are held to the requested window instead.
    """
    start = backfill_of(config).start or DEFAULT_BACKFILL_START
    end = min(backfill_of(config).end or trade_date, trade_date)
    if start > end:
        return {"rows_read": 0, "rows_written": 0}
    df = fetch_commodity_bars_range(start, end, config=config, strict=True)
    if df.is_empty():
        raise SourceUnavailableError(
            f"commodity_bars: no rows returned for {start.isoformat()}..{end.isoformat()}"
        )
    dates = df.get_column("trade_date").cast(pl.Date, strict=False)
    outside = int((dates.is_null() | (dates < start) | (dates > end)).sum())
    if outside:
        raise RuntimeError(
            f"commodity_bars: backfill {start.isoformat()}..{end.isoformat()} returned "
            f"{outside} row(s) with a trade_date outside the window"
        )
    return write_fetched(config, run_id, "commodity_bars", df, source="sina")


@register_step("commodity_bars", group="macro_risk")
def step_commodity_bars(config: Config, trade_date: date, run_id: str, context: dict) -> dict:
    if not bool(config.sources.get("sina", True)):
        raise SourceUnavailableError("commodity_bars: the sina source is disabled")
    if backfill_of(config).active:
        return _backfill_range(config, trade_date, run_id)
    result = run_incremental_fetched(
        config,
        trade_date,
        run_id,
        "commodity_bars",
        lambda d: fetch_commodity_bars(d, config=config, strict=True),
        # Rows carry their own ``source``; this is only the fallback stamp.
        source="sina",
        allow_empty=False,
    )
    _recheck_offshore(config, trade_date, run_id, result)
    return result


def _recheck_offshore(config: Config, trade_date: date, run_id: str, result: dict) -> None:
    """Rewrite recent offshore sessions with their final values.

    A COMEX session closes after the daily run, so the run-day row is either
    skipped or (historically) an intraday capture.  Re-reading the trailing
    window lets freshest-fetch dedupe replace it; the last session before a
    weekend or holiday is otherwise never rewritten.  Best-effort: the
    run-day result already stands on its own.
    """
    start = trade_date - timedelta(days=RECHECK_DAYS)
    end = trade_date - timedelta(days=1)
    try:
        df = fetch_offshore_commodity_bars_range(start, end, config=config)
        if df.is_empty():
            return
        recheck = write_fetched(
            config,
            run_id,
            "commodity_bars",
            df,
            source="sina",
            batch_id=f"offshore-recheck-{uuid.uuid4().hex}",
        )
    except Exception as exc:
        logger.warning(
            "commodity_bars: offshore recheck %s..%s failed: %s: %s",
            start,
            end,
            type(exc).__name__,
            exc,
        )
        return
    for key in ("rows_read", "rows_written"):
        if isinstance(recheck.get(key), int):
            result[key] = int(result.get(key) or 0) + recheck[key]


#: Earliest publication each source carries.
BASIS_BACKFILL_START = date(2015, 1, 1)
INVENTORY_BACKFILL_START = date(2005, 1, 1)
CFTC_BACKFILL_START = date(1986, 1, 15)


def _step_days_present(config: Config, dataset: str, column: str) -> set[date]:
    from cnequity.steps import jin10_snapshot as shared

    stored = shared.scan_stored(config, dataset)
    if stored is None:
        return set()
    return set(stored.select(column).unique().collect()[column].to_list())


def _backfill_futures_basis(config: Config, trade_date: date, run_id: str) -> dict:
    """Walk [start, end] session by session, one page per missing session.

    Each month is staged as its own part, so a killed walk resumes after the
    last compacted month. A session already present in the lake is skipped.
    """
    from cnequity.domain.schemas import data_version_for, with_provenance
    from cnequity.storage import StagingWriter

    start = backfill_of(config).start or BASIS_BACKFILL_START
    end = min(backfill_of(config).end or trade_date, trade_date)
    if start > end:
        return {"rows_read": 0, "rows_written": 0}
    present = _step_days_present(config, "futures_basis", "trade_date")
    sessions = list_trading_dates(config, start, end)
    writer = StagingWriter(config.staging_root)
    rows = months = skipped = 0
    month_start = start.replace(day=1)
    while month_start <= end:
        next_month = (month_start + timedelta(days=32)).replace(day=1)
        last = min(next_month - timedelta(days=1), end)
        missing = [
            day for day in sessions if max(month_start, start) <= day <= last and day not in present
        ]
        if not missing:
            skipped += 1
        else:
            frames = []
            for day in missing:
                frame = fetch_futures_basis(day, config=config)
                if not frame.is_empty():
                    frames.append(frame)
            if frames:
                part = with_provenance(
                    pl.concat(frames),
                    source=pp100ppi.SOURCE,
                    data_version=data_version_for("futures_basis"),
                )
                writer.write_batch("futures_basis", run_id, f"bf-{month_start:%Y%m}", part)
                rows += part.height
            months += 1
        month_start = next_month
    return {
        "rows_read": rows,
        "rows_written": rows,
        "months_fetched": months,
        "months_skipped": skipped,
    }


@register_step("futures_basis", group="macro_risk")
def step_futures_basis(config: Config, trade_date: date, run_id: str, context: dict) -> dict:
    if not bool(config.sources.get("pp100ppi", True)):
        raise SourceUnavailableError("futures_basis: the pp100ppi source is disabled")
    if backfill_of(config).active:
        return _backfill_futures_basis(config, trade_date, run_id)
    return run_incremental_fetched(
        config,
        trade_date,
        run_id,
        "futures_basis",
        lambda d: fetch_futures_basis(d, config=config),
        source="pp100ppi",
        allow_empty=False,
        date_col="trade_date",
    )


def _whole_history_bounds(
    config: Config, dataset: str, trade_date: date, default_start: date
) -> tuple[date, date]:
    """[start, end] a whole-history source is filtered to for this run.

    Both sources answer a product's whole series in one request, so the step
    fetches once and keeps the rows a daily run owes (the incremental
    reconciliation window) or the whole backfill scope, like commodity_bars.
    """
    backfill = backfill_of(config)
    if backfill.active:
        start = backfill.start or default_start
        end = min(backfill.end or trade_date, trade_date)
        return start, end
    return incremental_window(config, dataset, trade_date), trade_date


@register_step("futures_inventory", group="macro_risk")
def step_futures_inventory(config: Config, trade_date: date, run_id: str, context: dict) -> dict:
    if not bool(config.sources.get("qh99", True)):
        raise SourceUnavailableError("futures_inventory: the qh99 source is disabled")
    start, end = _whole_history_bounds(
        config, "futures_inventory", trade_date, INVENTORY_BACKFILL_START
    )
    if start > end:
        return {"rows_read": 0, "rows_written": 0}
    df = fetch_futures_inventory(start, end, config=config)
    if df.is_empty():
        return {"rows_read": 0, "rows_written": 0}
    return write_fetched(config, run_id, "futures_inventory", df, source="qh99")


@register_step("futures_cftc", group="macro_risk")
def step_futures_cftc(config: Config, trade_date: date, run_id: str, context: dict) -> dict:
    if not bool(config.sources.get("jin10", True)):
        raise SourceUnavailableError("futures_cftc: the jin10 source is disabled")
    start, end = _whole_history_bounds(config, "futures_cftc", trade_date, CFTC_BACKFILL_START)
    if start > end:
        return {"rows_read": 0, "rows_written": 0}
    df = fetch_futures_cftc(start, end, config=config)
    if df.is_empty():
        return {"rows_read": 0, "rows_written": 0}
    return write_fetched(config, run_id, "futures_cftc", df, source="jin10")

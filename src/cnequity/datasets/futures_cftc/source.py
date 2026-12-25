"""CFTC 商品类持仓报告 (金十数据整理, 周度), on the core source protocol.

Two vendor files hold the same shape: commodity non-commercial
(``cftc_2.json``) and commercial (``cftc_1.json``). Each carries the whole
history from 1986 as ``{report_date: {product: [long, short, net]}}`` plus the
product list and the three column names.

A report is dated on a Tuesday (``report_date``) and released the following
Friday: it may only be used by a trading day after that release (the
futures-signals rule is ``report_date + 4 day < trading_date``). ``report_date``
is kept as the vendor's key; ``product`` is the lake product code where one
maps (纽约天然气 has no lake product) and ``name`` keeps the vendor's Chinese
name in every row.
"""

from __future__ import annotations

import json
import logging
import math
from datetime import date

import httpx
import polars as pl

from cnequity.domain.futures_products import PRODUCTS
from cnequity.sources import jin10
from equitylake_core.source import Fetcher, FetchError

logger = logging.getLogger(__name__)

DATASET = "futures_cftc"

#: The two commodity reports: (kind, file name).
REPORTS: tuple[tuple[str, str], ...] = (
    ("noncomm", "cftc_2.json"),
    ("comm", "cftc_1.json"),
)

#: 金十's Chinese product names -> lake product codes (where one exists).
_PRODUCTS: dict[str, str] = {
    "黄金": "AU",
    "白银": "AG",
    "铂金": "PT",
    "钯金": "PD",
    "纽约原油": "SC",
    "大豆": "A",
    "豆油": "Y",
    "豆粕": "M",
    "原糖": "SR",
    "棉花": "CF",
    "玉米": "C",
}

_SIDES: tuple[str, ...] = ("long", "short", "net")

_ROW_SCHEMA = {
    "report_date": pl.Date,
    "product": pl.Utf8,
    "name": pl.Utf8,
    "exchange": pl.Utf8,
    "kind": pl.Utf8,
    "side": pl.Utf8,
    "contracts": pl.Float64,
    "source": pl.Utf8,
}


def _exchange_of() -> dict[str, str]:
    return {spec.product: spec.exchange for spec in PRODUCTS if spec.kind == "future"}


def _sides(keys: object) -> list[str]:
    """The vendor's column order mapped onto long / short / net by its label."""
    if not isinstance(keys, list) or len(keys) != 3:
        raise ValueError("CFTC report does not declare three position columns")
    sides: list[str] = []
    for key in keys:
        label = str((key or {}).get("name") if isinstance(key, dict) else key)
        if "净" in label:
            sides.append("net")
        elif "空" in label:
            sides.append("short")
        elif "多" in label:
            sides.append("long")
        else:
            raise ValueError(f"unrecognised CFTC column label: {label!r}")
    if sorted(sides) != sorted(_SIDES):
        raise ValueError(f"CFTC columns are not long/short/net: {sides!r}")
    return sides


def _finite(value: object) -> float | None:
    if value is None or value == "":
        return None
    try:
        parsed = float(value)
    except (TypeError, ValueError):
        return None
    return parsed if math.isfinite(parsed) else None


def parse_report(
    body: bytes,
    kind: str,
    start: date,
    end: date,
) -> list[dict]:
    """Rows of one CFTC report whose report_date falls in [start, end]."""
    try:
        payload = json.loads(body)
    except ValueError as exc:
        raise ValueError(f"CFTC report is not JSON: {exc}") from exc
    if not isinstance(payload, dict):
        raise ValueError("CFTC report is not an object")
    products = payload.get("products")
    values = payload.get("values")
    if not isinstance(products, list) or not isinstance(values, dict):
        raise ValueError("CFTC report has no products/values block")
    sides = _sides(payload.get("keys"))
    exchanges = _exchange_of()
    rows: list[dict] = []
    for raw_date in sorted(values):
        try:
            report_date = date.fromisoformat(str(raw_date)[:10])
        except ValueError:
            continue
        if report_date < start or report_date > end:
            continue
        per_product = values[raw_date]
        if not isinstance(per_product, dict):
            continue
        for name in products:
            series = per_product.get(name)
            if not isinstance(series, (list, tuple)) or len(series) != 3:
                continue
            product = _PRODUCTS.get(str(name))
            for side, raw_value in zip(sides, series, strict=True):
                value = _finite(raw_value)
                if value is None:
                    continue
                rows.append(
                    {
                        "report_date": report_date,
                        "product": product,
                        "name": str(name),
                        "exchange": exchanges.get(product) if product else None,
                        "kind": kind,
                        "side": side,
                        "contracts": value,
                        "source": jin10.SOURCE,
                    }
                )
    return rows


def fetch_futures_cftc(
    start: date,
    end: date,
    *,
    config=None,
    client: httpx.Client | None = None,
) -> pl.DataFrame:
    """Both commodity reports' rows in [start, end] through the core fetcher."""
    if start > end:
        return pl.DataFrame(schema=_ROW_SCHEMA)
    fetcher = Fetcher({jin10.SOURCE: jin10.policy(config, client)})
    rows: list[dict] = []
    for kind, filename in REPORTS:
        request = jin10.report_request(filename, key=f"jin10:cftc:{kind}")
        body = fetcher.fetch(request)
        try:
            rows.extend(parse_report(body, kind, start, end))
        except ValueError as exc:
            raise FetchError(request, str(exc)) from exc
    if not rows:
        return pl.DataFrame(schema=_ROW_SCHEMA)
    return pl.DataFrame(rows, schema=_ROW_SCHEMA).sort(["report_date", "kind", "name", "side"])

"""99期货 (99qh) 大宗商品库存, on the core source protocol.

The catalogue page (``www.99qh.com/data/stockIn``) embeds each product with its
numeric ``productId`` in a ``__NEXT_DATA__`` JSON block. One
``stock/trend`` request per product answers its whole history as rows of
``[date, close, stock]`` (about 1,200 rows for copper back to 2005). Products
publish weekly (most often on Friday), so this is a sparse series: a session
with no publication carries no row for any product.

``product`` is the lake's uppercase product code (the vendor prints it in
lowercase, e.g. ``cu`` -> ``CU``); the vendor's own name stays in ``name``.
Units follow the vendor per product (元/吨, 手, 吨 …) and are not normalised
here.
"""

from __future__ import annotations

import json
import logging
import math
import re
from collections.abc import Iterable
from datetime import date

import httpx
import polars as pl

from cnequity.domain.derivatives import EXCHANGE_NAMES
from cnequity.sources import qh99
from equitylake_core.source import Fetcher, FetchError

logger = logging.getLogger(__name__)

DATASET = "futures_inventory"

#: 99qh's exchange heading -> lake exchange code.
_EXCHANGES: dict[str, str] = {name: code for code, name in EXCHANGE_NAMES.items()}

_NEXT_DATA = re.compile(r'id="__NEXT_DATA__"[^>]*>(.*?)</script>', re.S)

_ROW_SCHEMA = {
    "product": pl.Utf8,
    "name": pl.Utf8,
    "exchange": pl.Utf8,
    "trade_date": pl.Date,
    "close_price": pl.Float64,
    "stock": pl.Float64,
    "source": pl.Utf8,
}


def _finite(value: object) -> float | None:
    if value is None or value == "":
        return None
    try:
        parsed = float(value)
    except (TypeError, ValueError):
        return None
    return parsed if math.isfinite(parsed) else None


def parse_catalog(body: bytes) -> list[dict]:
    """The product catalogue: product_id, code, name, exchange, units."""
    text = (body or b"").decode("utf-8", "replace")
    match = _NEXT_DATA.search(text)
    if match is None:
        raise ValueError("the catalogue page has no __NEXT_DATA__ block")
    try:
        data = json.loads(match.group(1))
        varieties = data["props"]["pageProps"]["data"]["varietyListData"]
    except (ValueError, KeyError, TypeError) as exc:
        raise ValueError(f"unrecognised catalogue payload: {exc}") from exc
    products: list[dict] = []
    for variety in varieties:
        for item in variety.get("productList") or []:
            try:
                product_id = int(item["productId"])
                code = str(item["code"]).strip().upper()
            except (KeyError, TypeError, ValueError):
                continue
            products.append(
                {
                    "product_id": product_id,
                    "code": code,
                    "name": str(item.get("name") or code),
                    "exchange": _EXCHANGES.get(str(item.get("qhExchangeName") or "")),
                    "price_unit": item.get("priceUnit"),
                    "stock_unit": item.get("stockUnit"),
                }
            )
    if not products:
        raise ValueError("the catalogue lists no products")
    return sorted(products, key=lambda item: item["product_id"])


def parse_series(
    body: bytes,
    product: str,
    name: str,
    exchange: str | None,
    start: date,
    end: date,
) -> list[dict]:
    """Rows of one product's inventory series within [start, end]."""
    try:
        decoded = json.loads(body)
    except ValueError as exc:
        raise ValueError(f"series is not JSON: {exc}") from exc
    if not isinstance(decoded, dict) or decoded.get("code") != 0:
        status = decoded.get("code") if isinstance(decoded, dict) else None
        raise ValueError(f"series refused: code {status!r}")
    records = (decoded.get("data") or {}).get("list")
    if records is None:
        records = []
    if not isinstance(records, list):
        raise ValueError("series data.list is not a list")
    rows: list[dict] = []
    for item in records:
        if not isinstance(item, (list, tuple)) or len(item) < 3:
            logger.warning("futures_inventory: malformed row for %s: %r", product, item)
            continue
        try:
            trade_date = date.fromisoformat(str(item[0])[:10])
        except ValueError:
            continue
        if trade_date < start or trade_date > end:
            continue
        # Some publication dates carry only the stock (no close price).
        close = _finite(item[1])
        stock = _finite(item[2])
        if stock is None:
            logger.warning("futures_inventory: unparsed values for %s: %r", product, item)
            continue
        rows.append(
            {
                "product": product,
                "name": name,
                "exchange": exchange,
                "trade_date": trade_date,
                "close_price": close,
                "stock": stock,
                "source": qh99.SOURCE,
            }
        )
    return rows


def _rows_frame(rows: Iterable[dict]) -> pl.DataFrame:
    records = list(rows)
    if not records:
        return pl.DataFrame(schema=_ROW_SCHEMA)
    return (
        pl.DataFrame(records, schema=_ROW_SCHEMA)
        .unique(subset=["trade_date", "product"], keep="last")
        .sort(["trade_date", "product"])
    )


def fetch_futures_inventory(
    start: date,
    end: date,
    *,
    config=None,
    client: httpx.Client | None = None,
    strict: bool = False,
) -> pl.DataFrame:
    """Inventory rows in [start, end] of every catalogued product."""
    if start > end:
        return pl.DataFrame(schema=_ROW_SCHEMA)
    fetcher = Fetcher({qh99.SOURCE: qh99.policy(config, client)})
    catalog_request = qh99.catalog_request()
    try:
        catalog = parse_catalog(fetcher.fetch(catalog_request))
    except (ValueError, FetchError) as exc:
        raise FetchError(catalog_request, str(exc)) from exc
    rows: list[dict] = []
    failures: list[str] = []
    for item in catalog:
        request = qh99.series_request(item["product_id"])
        try:
            body = fetcher.fetch(request)
            rows.extend(
                parse_series(body, item["code"], item["name"], item["exchange"], start, end)
            )
        except Exception as exc:  # noqa: BLE001 — one product must not sink the rest
            failures.append(f"{item['code']}: {type(exc).__name__}: {exc}")
            logger.warning("futures_inventory: %s failed: %s", item["code"], exc)
    if failures and strict:
        raise RuntimeError(
            f"futures_inventory failed for {len(failures)} product(s): " + "; ".join(failures[:8])
        )
    return _rows_frame(rows)

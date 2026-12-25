"""期货现货基差 (生意社 100ppi 每日现期表), on the core source protocol.

One request per trading day (`sources.pp100ppi.day_request`) answers the whole
现货-期货对比表 of the four commodity exchanges: per product its spot price
and the nearest / dominant futures contract (month code and price).

Contract months arrive as 4 digits (2701); the lake futures symbol is built
with domain.derivatives.FutureContract (CU2701.SHF). A CZCE-style three-digit
year would resolve against trade_date.

Three products quote the spot in a different unit than the futures contract
(鸡蛋 元/公斤 vs 元/500kg, 玻璃 元/平方米 vs 元/吨, 生猪 元/公斤 vs 元/吨);
their spot price is scaled (x500 / x80 / x1000) so spot_price and the contract
prices share one unit, as akshare.futures_spot_price returns it.

A page the site did not publish (暂无数据) yields no rows. A page dated another
day is refused: PIT integrity depends on the row's trade_date being the day the
vendor stamped it.
"""

from __future__ import annotations

import html.parser
import logging
import math
import re
from datetime import date

import httpx
import polars as pl

from cnequity.domain.derivatives import EXCHANGE_NAMES, FutureContract
from cnequity.domain.futures_products import PRODUCTS
from cnequity.sources import pp100ppi
from equitylake_core.source import Fetcher, FetchError

logger = logging.getLogger(__name__)

DATASET = "futures_basis"

#: 100ppi's exchange heading -> lake exchange code.
_PAGE_EXCHANGES: dict[str, str] = {name: code for code, name in EXCHANGE_NAMES.items()}

#: Page names that differ from the product's registered Chinese name.
_PAGE_ALIASES: dict[str, str] = {
    "豆一": "A",
    "涤纶短纤": "PF",
    "PX": "PX",
}

#: Spot unit -> contract unit per product (see the module docstring).
_SPOT_SCALE: dict[str, float] = {"JD": 500.0, "FG": 80.0, "LH": 1000.0}

_ROW_SCHEMA = {
    "trade_date": pl.Date,
    "product": pl.Utf8,
    "name": pl.Utf8,
    "exchange": pl.Utf8,
    "spot_price": pl.Float64,
    "near_symbol": pl.Utf8,
    "near_price": pl.Float64,
    "dominant_symbol": pl.Utf8,
    "dominant_price": pl.Float64,
    "near_basis": pl.Float64,
    "dom_basis": pl.Float64,
    "near_basis_rate": pl.Float64,
    "dom_basis_rate": pl.Float64,
    "source": pl.Utf8,
}

_PAGE_DATE = re.compile(r"(\d{4})年(\d{1,2})月(\d{1,2})日")


def _products() -> tuple[dict[tuple[str, str], str], dict[tuple[str, str], str]]:
    """(exchange, name) -> product and (exchange, product) -> registered name."""
    by_name: dict[tuple[str, str], str] = {}
    name_of: dict[tuple[str, str], str] = {}
    for spec in PRODUCTS:
        if spec.kind != "future":
            continue
        by_name[(spec.exchange, spec.name)] = spec.product
        name_of[(spec.exchange, spec.product)] = spec.name
    return by_name, name_of


def _as_float(text: str) -> float | None:
    cleaned = text.replace(",", "").strip()
    if not cleaned:
        return None
    try:
        value = float(cleaned)
    except ValueError:
        return None
    return value if math.isfinite(value) else None


class _FdataTable(html.parser.HTMLParser):
    """Rows of the page's <table id="fdata">; every cell is whitespace-folded."""

    def __init__(self) -> None:
        super().__init__()
        self.rows: list[list[str]] = []
        self._depth = 0
        self._inside = False
        self._row: list[str] | None = None
        self._cell: list[str] | None = None

    def handle_starttag(self, tag, attrs):
        if tag == "table":
            self._depth += 1
            if dict(attrs).get("id") == "fdata":
                self._inside = True
                self._depth = 1
            return
        if not self._inside or self._depth != 1:
            return
        if tag == "tr":
            self._row = []
        elif tag in ("td", "th") and self._row is not None:
            self._cell = []

    def handle_endtag(self, tag):
        if tag == "table":
            if self._inside and self._depth == 1:
                self._inside = False
            self._depth -= 1
            return
        if not self._inside or self._depth != 1:
            return
        if tag in ("td", "th") and self._cell is not None and self._row is not None:
            self._row.append(" ".join("".join(self._cell).split()))
            self._cell = None
        elif tag == "tr" and self._row is not None:
            self.rows.append(self._row)
            self._row = None

    def handle_data(self, data):
        if self._cell is not None:
            self._cell.append(data)


def _contract_symbol(exchange: str, product: str, digits: str, trade_date: date) -> str | None:
    # Early CZCE pages print the month with the product prefix (SF504), later
    # pages print digits only (2701).
    text = re.sub(r"\D", "", digits)
    if not text.isdigit():
        return None
    if len(text) == 4:
        year, month = 2000 + int(text[:2]), int(text[2:])
    elif len(text) == 3:
        month, last = int(text[1:]), int(text[0])
        year = next(
            (year for year in range(trade_date.year, trade_date.year + 10) if year % 10 == last),
            None,
        )
        if year is None:
            return None
    else:
        return None
    try:
        return FutureContract(exchange, product, year, month).symbol
    except ValueError:
        return None


def parse_page(body: bytes, trade_date: date) -> pl.DataFrame:
    """Rows of the 现期表 page dated trade_date; empty when unpublished."""
    text = (body or b"").decode("utf-8", "replace")
    stamped = _PAGE_DATE.search(text)
    if stamped is None and "暂无数据" not in text:
        raise ValueError("the page carries neither a date nor 暂无数据")
    if stamped is not None:
        page_day = date(int(stamped.group(1)), int(stamped.group(2)), int(stamped.group(3)))
        if page_day != trade_date:
            raise ValueError(f"page is dated {page_day.isoformat()}, not {trade_date.isoformat()}")

    parser = _FdataTable()
    parser.feed(text)
    by_name, name_of = _products()
    rows: list[dict] = []
    exchange: str | None = None
    for cells in parser.rows:
        if len(cells) == 1:
            exchange = _PAGE_EXCHANGES.get(cells[0])
            continue
        if len(cells) != 8 or exchange is None:
            continue
        printed = cells[0]
        product = (
            _PAGE_ALIASES.get(printed)
            or by_name.get((exchange, printed))
            or by_name.get((exchange, re.sub(r"[A-Za-z]+$", "", printed).strip()))
        )
        if product is None or (exchange, product) not in name_of:
            logger.warning(
                "futures_basis: unknown product %r on exchange %s; skipped", printed, exchange
            )
            continue
        spot = _as_float(cells[1])
        near_price = _as_float(cells[3])
        dominant_price = _as_float(cells[6])
        if spot is None or near_price is None or dominant_price is None:
            logger.warning("futures_basis: unparsed prices for %s: %r", printed, cells)
            continue
        spot *= _SPOT_SCALE.get(product, 1.0)
        if spot <= 0 or near_price <= 0 or dominant_price <= 0:
            logger.warning("futures_basis: non-positive price for %s: %r", printed, cells)
            continue
        near_symbol = _contract_symbol(exchange, product, cells[2], trade_date)
        dominant_symbol = _contract_symbol(exchange, product, cells[5], trade_date)
        if near_symbol is None or dominant_symbol is None:
            logger.warning("futures_basis: unparsed contract month for %s: %r", printed, cells)
            continue
        rows.append(
            {
                "trade_date": trade_date,
                "product": product,
                "name": name_of[(exchange, product)],
                "exchange": exchange,
                "spot_price": spot,
                "near_symbol": near_symbol,
                "near_price": near_price,
                "dominant_symbol": dominant_symbol,
                "dominant_price": dominant_price,
                "near_basis": near_price - spot,
                "dom_basis": dominant_price - spot,
                "near_basis_rate": near_price / spot - 1,
                "dom_basis_rate": dominant_price / spot - 1,
                "source": pp100ppi.SOURCE,
            }
        )
    if not rows:
        return pl.DataFrame(schema=_ROW_SCHEMA)
    return pl.DataFrame(rows, schema=_ROW_SCHEMA).sort("product")


def fetch_futures_basis(
    trade_date: date,
    *,
    config=None,
    client: httpx.Client | None = None,
) -> pl.DataFrame:
    """The 现期表 of trade_date through the core fetcher."""
    request = pp100ppi.day_request(trade_date)
    fetcher = Fetcher({pp100ppi.SOURCE: pp100ppi.policy(config, client)})
    body = fetcher.fetch(request)
    try:
        return parse_page(body, trade_date)
    except ValueError as exc:
        raise FetchError(request, str(exc)) from exc

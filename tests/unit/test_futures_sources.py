"""The three commodity-market sources: pure parsing and registry wiring."""

from __future__ import annotations

import json
from datetime import date

import polars as pl
import pytest

import cnequity.steps  # noqa: F401 — register the built-in steps
from cnequity.datasets.futures_basis.source import parse_page
from cnequity.datasets.futures_cftc.source import parse_report
from cnequity.datasets.futures_inventory.source import parse_catalog, parse_series
from cnequity.domain.datasets import DATASETS
from cnequity.orchestrator.registry import STEP_REGISTRY

_BASIS_PAGE = """<html><head><title>2026年12月24日商品现货与期货价格对比表</title></head>
<body><table id="fdata">
<tr><td>商品</td><td>现货</td><td colspan="2">最近合约</td><td colspan="2">主力合约</td></tr>
<tr><td colspan="8">上海期货交易所</td></tr>
<tr><td>铜</td><td>98141.67</td><td>2701</td><td>94700</td><td>x</td><td>2702</td><td>91870</td><td>y</td></tr>
<tr><td colspan="8">大连商品交易所</td></tr>
<tr><td>鸡蛋</td><td>8.25</td><td>2612</td><td>3598</td><td>x</td><td>2702</td><td>2871</td><td>y</td></tr>
<tr><td>豆一</td><td>5085.00</td><td>2701</td><td>5033</td><td>x</td><td>2703</td><td>4989</td><td>y</td></tr>
</table></body></html>"""


def test_basis_page_parses_products_units_and_symbols():
    frame = parse_page(_BASIS_PAGE.encode("utf-8"), date(2026, 12, 24))
    rows = {row["product"]: row for row in frame.iter_rows(named=True)}
    assert set(rows) == {"CU", "JD", "A"}

    copper = rows["CU"]
    assert copper["exchange"] == "SHF"
    assert copper["near_symbol"] == "CU2701.SHF"
    assert copper["dominant_symbol"] == "CU2702.SHF"
    assert copper["spot_price"] == pytest.approx(98141.67)
    assert copper["near_basis"] == pytest.approx(94700 - 98141.67)
    assert copper["near_basis_rate"] == pytest.approx(94700 / 98141.67 - 1)

    # 鸡蛋 spot arrives in 元/公斤 and is scaled x500 to the contract unit.
    egg = rows["JD"]
    assert egg["spot_price"] == pytest.approx(8.25 * 500)
    assert egg["near_symbol"] == "JD2612.DCE"

    # 豆一 is printed differently from its registered name 黄大豆1号.
    bean = rows["A"]
    assert bean["product"] == "A"
    assert bean["name"] == "黄大豆1号"
    assert bean["near_symbol"] == "A2701.DCE"


def test_basis_page_reads_czce_three_digit_month_with_prefix():
    page = """<html><title>2015年6月2日商品现货与期货价格对比表</title><table id="fdata">
<tr><td colspan="8">郑州商品交易所</td></tr>
<tr><td>甲醇MA</td><td>2380.00</td><td>MA506</td><td>2418</td><td>x</td><td>MA509</td><td>2418</td><td>y</td></tr>
</table></html>"""
    frame = parse_page(page.encode(), date(2015, 6, 2))
    row = frame.row(0, named=True)
    assert row["product"] == "MA"
    assert row["near_symbol"] == "MA1506.CZC"
    assert row["dominant_symbol"] == "MA1509.CZC"


def test_basis_page_refuses_another_day_and_reads_unpublished_as_empty():
    with pytest.raises(ValueError, match="2026-12-24"):
        parse_page(_BASIS_PAGE.encode("utf-8"), date(2026, 12, 25))
    empty = parse_page("2026年12月19日 暂无数据".encode(), date(2026, 12, 19))
    assert empty.is_empty()
    assert empty.schema["trade_date"] == pl.Date
    assert empty.schema["product"] == pl.Utf8
    assert empty.schema["spot_price"] == pl.Float64


def _catalog_html() -> bytes:
    payload = {
        "props": {
            "pageProps": {
                "data": {
                    "varietyListData": [
                        {
                            "productList": [
                                {
                                    "productId": 1,
                                    "code": "cu",
                                    "name": "铜",
                                    "qhExchangeName": "上海期货交易所",
                                    "priceUnit": "元/吨",
                                    "stockUnit": "吨",
                                }
                            ]
                        }
                    ]
                }
            }
        }
    }
    return f'<script id="__NEXT_DATA__" type="application/json">{json.dumps(payload)}</script>'.encode()


def test_inventory_catalog_and_series_parse():
    catalog = parse_catalog(_catalog_html())
    assert catalog == [
        {
            "product_id": 1,
            "code": "CU",
            "name": "铜",
            "exchange": "SHF",
            "price_unit": "元/吨",
            "stock_unit": "吨",
        }
    ]
    series = {
        "code": 0,
        "data": {
            "list": [
                ["2026-12-25", "92830", 8519],
                ["2026-12-18", "90880", 13406],
                ["2026-12-11", None, 9000],
                ["2026-11-01", "90000", 12000],
            ]
        },
    }
    rows = parse_series(
        json.dumps(series).encode(), "CU", "铜", "SHF", date(2026, 12, 1), date(2026, 12, 31)
    )
    assert [row["trade_date"] for row in rows] == [
        date(2026, 12, 25),
        date(2026, 12, 18),
        date(2026, 12, 11),
    ]
    assert rows[2]["close_price"] is None
    assert rows[2]["stock"] == 9000
    assert rows[0]["stock"] == 8519
    assert rows[0]["close_price"] == 92830
    assert rows[0]["source"] == "qh99"
    with pytest.raises(ValueError, match="code"):
        parse_series(b'{"code": 412}', "CU", "铜", "SHF", date(2026, 12, 1), date(2026, 12, 31))


def _cftc_payload() -> bytes:
    report = {
        "products": ["黄金", "纽约天然气"],
        "keys": [{"name": "多头仓位"}, {"name": "空头仓位"}, {"name": "净仓位"}],
        "values": {
            "2026-11-03": {"黄金": [100, 40, 60], "纽约天然气": [5, 2, 3]},
            "2026-10-27": {"黄金": [90, 50, 40], "纽约天然气": [4, 1, 3]},
        },
    }
    return json.dumps(report).encode()


def test_cftc_report_maps_products_kinds_sides_and_window():
    rows = parse_report(_cftc_payload(), "noncomm", date(2026, 11, 1), date(2026, 11, 30))
    assert len(rows) == 6
    keys = {(row["name"], row["side"]) for row in rows}
    assert keys == {
        ("黄金", "long"),
        ("黄金", "short"),
        ("黄金", "net"),
        ("纽约天然气", "long"),
        ("纽约天然气", "short"),
        ("纽约天然气", "net"),
    }
    gold = next(row for row in rows if row["name"] == "黄金" and row["side"] == "net")
    assert gold["product"] == "AU"
    assert gold["exchange"] == "SHF"
    assert gold["contracts"] == 60
    assert gold["kind"] == "noncomm"
    assert gold["report_date"] == date(2026, 11, 3)
    gas = next(row for row in rows if row["name"] == "纽约天然气" and row["side"] == "long")
    assert gas["product"] is None
    assert gas["exchange"] is None


def test_new_datasets_are_registered_with_a_producing_step():
    for name, source in (
        ("futures_basis", "pp100ppi"),
        ("futures_inventory", "qh99"),
        ("futures_cftc", "jin10"),
    ):
        spec = DATASETS[name]
        assert spec.sources.primary_source == source
        assert spec.tier == "L6"
        assert spec.required is False
        assert name in STEP_REGISTRY
        assert STEP_REGISTRY[name].outputs == (name,)

# futures_cftc: CFTC 商品类持仓报告 (new dataset)

## Change

New curated dataset `futures_cftc` (tier L6, optional, weekly). One row per
report date × product × holder kind (noncomm/comm) × side (long/short/net).
Source: `jin10` (cdn.jin10.com reports cftc_1.json / cftc_2.json). `report_date`
is the Tuesday the report is dated; the report is released the following
Friday, so a trading day may use it only after `report_date + 4 days`.

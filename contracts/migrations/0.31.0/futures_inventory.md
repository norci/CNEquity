# futures_inventory: 99期货 大宗商品库存 (new dataset)

## Change

New curated dataset `futures_inventory` (tier L6, optional, by_date, sparse
weekly). One row per product per publication date: close price and stock.
Source: `qh99` (catalogue at https://www.99qh.com/data/stockIn plus the fx168
series API, which requires the page's `_pcc` token header).

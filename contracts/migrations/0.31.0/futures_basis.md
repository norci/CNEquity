# futures_basis: 生意社 100ppi 每日现货-期货对比表 (new dataset)

## Change

New curated dataset `futures_basis` (tier L6, optional, by_date). One row per
product per trading session: spot price, nearest and dominant futures contract
symbol/price and both basis rates. Source: `pp100ppi`
(https://www.100ppi.com/sf/day-YYYY-MM-DD.html). Spot prices of 鸡蛋/玻璃/生猪 are
scaled to the contract unit (×500 / ×80 / ×1000).

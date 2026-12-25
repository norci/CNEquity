"""生意社 (100ppi.com) 现期表 on the core protocol: the transport.

One HTML page per trading day (``/sf/day-YYYY-MM-DD.html``) carries the
commodity spot-vs-futures table of the four commodity exchanges. A day the
site published nothing answers with a page whose table holds ``暂无数据``; the
parser returns no rows for it rather than an error.

Requests go under the shared ``pp100ppi`` pacing lease and each answer is
recorded in the source health ledger; a request is sent once.
"""

from __future__ import annotations

from collections.abc import Mapping
from datetime import date

import httpx

from equitylake_core.source import Policy, Request, Response

#: The core policy name and pacing lane of 100ppi requests.
SOURCE = "pp100ppi"
BASE = "https://www.100ppi.com"
HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
        "(KHTML, like Gecko) Chrome/142.0.0.0 Safari/537.36"
    ),
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
}
TIMEOUT_SECONDS = 25.0


def policy(config, client: httpx.Client | None = None) -> Policy:
    """100ppi requests under *config*'s ``pp100ppi`` lease; *client* for tests."""
    from equitylake_core.http_policy import record_http_response
    from equitylake_core.rate_limit import source_request

    def transport(url: str, headers: Mapping[str, str], timeout: float) -> Response:
        own = client is None
        http = client or httpx.Client(
            headers=HEADERS, timeout=TIMEOUT_SECONDS, follow_redirects=True
        )
        try:
            with source_request(config, SOURCE):
                try:
                    reply = http.get(url)
                except httpx.HTTPError as exc:
                    raise OSError(f"{type(exc).__name__}: {exc}") from exc
                record_http_response(config, SOURCE, reply)
            return Response(reply.status_code, bytes(reply.content))
        finally:
            if own:
                http.close()

    return Policy(SOURCE, attempts=1, transport=transport)


def day_request(trade_date: date) -> Request:
    """The 现期表 page of *trade_date* (the page is the whole day's table)."""
    return Request(
        SOURCE,
        f"pp100ppi:basis:{trade_date.isoformat()}",
        f"{BASE}/sf/day-{trade_date.isoformat()}.html",
    )

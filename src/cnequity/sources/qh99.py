"""99期货 (99qh.com) 库存 on the core protocol: the transport.

Two hosts. The catalogue page (``www.99qh.com/data/stockIn``) embeds every
product with its numeric ``productId`` in the page's ``__NEXT_DATA__`` JSON;
the series API (``centerapi.fx168api.com/app/qh/api``) answers one product's
whole history per request.

The series API refuses every call without the ``_pcc`` token the
``/app/common/v.js`` handshake returns in a response header (about a month of
life) plus the site's channel and referer headers. A token that has expired
answers HTTP 412: the transport refreshes it once and asks again.

Requests go under the shared ``qh99`` pacing lease and each answer is recorded
in the source health ledger.
"""

from __future__ import annotations

from collections.abc import Mapping

import httpx

from equitylake_core.source import Policy, Request, Response

#: The core policy name and pacing lane of 99qh requests.
SOURCE = "qh99"
BASE = "https://www.99qh.com"
API = "https://centerapi.fx168api.com/app/qh/api"
TOKEN_URL = "https://centerapi.fx168api.com/app/common/v.js"
HEADERS = {
    "User-Agent": "Mozilla/5.0",
    "Referer": "https://www.99qh.com/",
    "Origin": "https://www.99qh.com",
}
TIMEOUT_SECONDS = 30.0


def _token(http: httpx.Client) -> str:
    reply = http.get(TOKEN_URL, headers=dict(HEADERS))
    value = reply.headers.get("_pcc")
    if not value:
        raise OSError(f"99qh token handshake returned no _pcc header (HTTP {reply.status_code})")
    return value


def policy(config, client: httpx.Client | None = None) -> Policy:
    """99qh requests under *config*'s ``qh99`` lease; *client* for tests."""
    from equitylake_core.http_policy import record_http_response
    from equitylake_core.rate_limit import source_request

    token: dict[str, str | None] = {"value": None}

    def transport(url: str, headers: Mapping[str, str], timeout: float) -> Response:
        own = client is None
        http = client or httpx.Client(headers=HEADERS, timeout=TIMEOUT_SECONDS)
        try:
            reply = None
            for attempt in (1, 2):
                with source_request(config, SOURCE):
                    sent = dict(headers)
                    if url.startswith(API):
                        if token["value"] is None:
                            token["value"] = _token(http)
                        sent.update({"_pcc": token["value"], "site-channel": "003"})
                        sent.setdefault("Referer", HEADERS["Referer"])
                        sent.setdefault("Origin", HEADERS["Origin"])
                    try:
                        reply = http.get(url, headers=sent)
                    except httpx.HTTPError as exc:
                        raise OSError(f"{type(exc).__name__}: {exc}") from exc
                    record_http_response(config, SOURCE, reply)
                if reply.status_code == 412 and url.startswith(API) and attempt == 1:
                    token["value"] = None
                    continue
                break
            assert reply is not None
            return Response(reply.status_code, bytes(reply.content))
        finally:
            if own:
                http.close()

    return Policy(SOURCE, attempts=1, transport=transport)


def catalog_request() -> Request:
    """The product catalogue (code, name, productId, exchange, units)."""
    return Request(SOURCE, "qh99:catalog", f"{BASE}/data/stockIn")


def series_request(product_id: int) -> Request:
    """One product's whole inventory series; the key names no window."""
    return Request(
        SOURCE,
        f"qh99:series:{product_id}",
        f"{API}/stock/trend?productId={product_id}&type=1&pageNo=1&pageSize=5000&appCategory=web",
    )

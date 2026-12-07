"""Copied from metatraderapi-python/tests/mock_server.py (the official SDK test mock); unused pricing route removed."""

"""Local mock of the MetaTrader API: HTTP (stdlib) and WebSocket (websockets).

Responses, headers and close codes reproduce https://www.metatraderapi.net/docs/ (errors.md, limits.md,
authentication.md, streaming.md, provisioning.md).
"""

import asyncio
import json
import threading
from collections import defaultdict, deque
from dataclasses import dataclass, field
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, Awaitable, Callable, Deque, Dict, List, Optional, Tuple
from urllib.parse import parse_qs, urlsplit

from websockets.asyncio.server import ServerConnection, serve

API_KEY = "mt5api_testkey_0123456789abcdef"
MGMT_KEY = "mt5mgmt_testkey_0123456789abcdef"
ACCOUNT = "7f123497-63b2-496d-864d-cf3657f73b1f"
OTHER_ACCOUNT = "3f0c1d2e-0000-4000-8000-000000000002"
SEAT = "7f123497-63b2-496d-864d-cf3657f73b1f"

ACCOUNT_SUMMARY = {
    "balance": 10000.0,
    "credit": 0.0,
    "profit": 0.0,
    "equity": 10000.0,
    "margin": 0.0,
    "freeMargin": 10000.0,
    "marginLevel": 0.0,
    "leverage": 100,
    "currency": "USD",
    "method": 0,
    "type": "demo",
    "isInvestor": False,
    "synced": True,
    "currencyDigits": 2,
}

ORDER_FILLED = {
    "ticket": 123456789,
    "symbol": "EURUSD",
    "orderType": 0,
    "lots": 0.1,
    "volume": 1000,
    "openPrice": 1.08734,
    "stopLoss": 1.08,
    "takeProfit": 1.095,
    "expertId": 42,
    "comment": "bot-1",
    "state": 10009,
    "openTime": "2026-10-12T09:15:02Z",
    "openTimestampUTC": 1791796502,
    "digits": 5,
    "contractSize": 100000.0,
    "requestId": 1,
}

CLOSED_ORDER = dict(
    ORDER_FILLED,
    closePrice=1.0881,
    closeTime="2026-10-12T10:00:00Z",
    closeTimestampUTC=1791799200,
    profit=7.6,
)

BALANCE_ENTRY = {
    "ticket": 5,
    "orderTicket": 0,
    "type": 2,
    "typeName": "BALANCE",
    "kind": "deposit",
    "amount": 10000.0,
    "time": "2026-10-01T00:00:00Z",
    "timestampUTC": 1790812800,
    "comment": "",
}

NEWS_EVENT = {
    "title": "Non-Farm Employment Change",
    "country": "USD",
    "impact": "High",
    "time": "2026-10-16T12:30:00.000Z",
    "forecast": "150K",
    "previous": "142K",
}

SEAT_VIEW = {
    "id": SEAT,
    "label": "user-4711",
    "platform": "MT5",
    "status": "PENDING",
    "brokerLogin": "12345678",
    "brokerServer": "ICMarketsSC-Demo",
    "privateHosting": False,
    "serverBuilding": False,
}

FASTIFY_404 = {"message": "Route GET:/nope not found", "error": "Not Found", "statusCode": 404}


@dataclass
class Reply:
    status: int = 200
    body: Any = None
    headers: Dict[str, str] = field(default_factory=dict)
    text: Optional[str] = None  # raw body (non-JSON)
    content_type: str = "application/json; charset=utf-8"
    drop: bool = False  # read the request, then close the socket without answering


@dataclass
class Request:
    method: str
    path: str
    query: Dict[str, List[str]]
    headers: Dict[str, str]
    body: Any

    def q(self, name: str) -> Optional[str]:
        values = self.query.get(name)
        return values[0] if values else None


NO_ID = {
    "/news", "/ConnectState", "/ConnectionStatus", "/ConnectEx", "/Connect", "/ConnectProxy",
    "/GetBrokerServersByBrokerName", "/NewEndpoint", "/EaUpload",
}  # fmt: skip


def _classic_auth(req: Request) -> Optional[Reply]:
    key = req.headers.get("x-api-key")
    if key is None:
        return Reply(401, {"error": "missing x-api-key header"})
    if key != API_KEY:
        return Reply(401, {"error": "invalid api key"})
    if req.path in NO_ID and req.q("id") is None:
        return None
    account = req.q("id") or req.q("accountId")
    if not account:
        return Reply(400, {"error": "missing account id -- pass ?id=<accountUUID>"})
    if account not in (ACCOUNT, OTHER_ACCOUNT):
        return Reply(404, {"error": "account not found"})
    return None


def _mgmt_auth(req: Request) -> Optional[Reply]:
    auth = req.headers.get("authorization", "")
    if not auth and "x-management-key" not in req.headers:
        return Reply(401, {"error": "missing management key -- send `Authorization: Bearer <mt5mgmt_...>`"})
    token = auth[len("Bearer ") :] if auth.startswith("Bearer ") else req.headers.get("x-management-key")
    if token != MGMT_KEY:
        return Reply(401, {"error": "invalid or revoked management key"})
    return None


def _default(req: Request) -> Reply:
    p = req.path
    if p == "/Ping":
        return Reply(200, "pong")
    if p == "/AccountSummary":
        return Reply(200, ACCOUNT_SUMMARY)
    if p == "/SymbolList":
        return Reply(200, ["EURUSD.m", "GBPUSD.m", "XAUUSD.m"])
    if p == "/GetQuote":
        return Reply(
            200,
            {
                "symbol": req.q("symbol"),
                "bid": 1.1,
                "ask": 1.1002,
                "time": "2026-10-12T09:15:02Z",
                "last": 0.0,
                "volume": 0,
            },
        )
    if p == "/GetQuoteMany":
        return Reply(
            200, [{"symbol": s, "bid": 1.1, "ask": 1.1002} for s in (req.q("symbols") or "").split(",")]
        )
    if p in ("/OpenedOrders", "/HistoryPositions", "/HistoryDealsByPositionId"):
        return Reply(200, [])
    if p in ("/OrderHistory", "/OrderHistoryPagination"):
        # the real agent answer (a2t.py order_history / order_history_pagination)
        return Reply(
            200,
            {
                "orders": [CLOSED_ORDER],
                "internalDeals": [],
                "internalOrders": [],
                "action": 0,
                "partialResponse": p == "/OrderHistoryPagination",
            },
        )
    if p == "/BalanceHistory":
        return Reply(
            200,
            {
                "entries": [BALANCE_ENTRY],
                "count": 1,
                "totals": {"deposits": 10000.0, "withdrawals": 0.0, "net": 10000.0},
            },
        )
    if p == "/news":
        return Reply(
            200, {"count": 1, "stale": False, "updatedAt": "2026-10-12T08:00:00.000Z", "events": [NEWS_EVENT]}
        )
    if p == "/AccountDetails":
        return Reply(
            200,
            {
                "login": 12345678,
                "type": "demo",
                "userName": "Demo User",
                "leverage": 100,
                "balance": 10000.0,
                "credit": 0.0,
                "server": "ICMarketsSC-Demo",
                "company": "Raw Trading Ltd",
                "currency": "USD",
                "marginMode": 2,
                "limitOrders": 0,
            },
        )
    if p == "/SymbolParams":
        return Reply(
            200,
            {
                "symbol": req.q("symbol"),
                "symbolInfo": {"digits": 5, "stopsLevel": 0},
                "symbolGroup": {"minVolume": 100, "maxVolume": 1000000, "volumeStep": 100},
            },
        )
    if p in ("/PriceHistory", "/PriceHistoryEx"):
        return Reply(
            200,
            [
                {
                    "time": "2026-10-01T00:00:00Z",
                    "openPrice": 1.1,
                    "highPrice": 1.2,
                    "lowPrice": 1.0,
                    "closePrice": 1.15,
                    "tickVolume": 10,
                    "spread": 2,
                    "volume": 0,
                }
            ],
        )
    if p == "/OpenedOrder":
        return Reply(200, dict(ORDER_FILLED, ticket=int(req.q("ticket") or 0)))
    if p == "/ServerTimezone":
        return Reply(200, 180)
    if p in ("/IsTradeSession", "/IsInvestor", "/CheckConnect"):
        return Reply(200, p != "/IsInvestor")
    if p == "/RequiredMargin":
        return Reply(200, 108.73)
    if p == "/OrderSend":
        order = dict(ORDER_FILLED, symbol=req.q("symbol"))
        return Reply(200, order)
    if p in ("/OrderModify", "/OrderClose", "/OrderDelete", "/OrderCloseBy"):
        return Reply(200, dict(ORDER_FILLED, ticket=int(req.q("ticket") or 0)))
    if p == "/ConnectState":
        if req.q("id") is None:
            return Reply(200, {"connections": []})
        return Reply(200, {"id": req.q("id"), "status": "ACTIVE", "connected": True, "statusReason": None})
    if p == "/v1/seats" and req.method == "POST":
        return Reply(201, {"seat": SEAT_VIEW, "apiKey": "mt5api_new", "apiKeyId": "fd41e389", "note": "..."})
    if p == "/v1/seats" and req.method == "GET":
        return Reply(200, {"seats": [SEAT_VIEW]})
    if p.startswith("/v1/seats/") and p.endswith("/keys") and req.method == "POST":
        body = req.body or {}
        return Reply(
            201,
            {
                "id": "k1",
                "apiKey": "mt5api_scoped",
                "readOnly": bool(body.get("readOnly")),
                "accountScoped": bool(body.get("accountScoped")),
                "createdAt": "2026-10-12T09:00:00Z",
            },
        )
    if p.startswith("/v1/seats/") and req.method == "GET":
        return Reply(200, {"seat": dict(SEAT_VIEW, status="ACTIVE")})
    if p.startswith("/v1/seats/") and req.method == "DELETE":
        return Reply(200, {"ok": True, "status": "DELETED", "refundedSeatDays": 0})
    if p == "/v1/balance":
        return Reply(200, {"billingMode": "subscription", "activeSeats": 1})
    if p == "/v1/seat-capacity":
        return Reply(
            200,
            {
                "paid": {"shared": 2, "priv": 0},
                "used": {"shared": 1, "priv": 0},
                "available": {"shared": 1, "priv": 0},
                "privateHostingAvailable": True,
            },
        )
    if p in ("/v1/seat-capacity/buy", "/v1/seat-capacity/release"):
        return Reply(200, {"ok": True})
    return Reply(404, dict(FASTIFY_404, message=f"Route {req.method}:{p} not found"))


class MockAPI:
    """Threaded HTTP server. Queue replies with :meth:`add`; everything is recorded in :attr:`requests`."""

    def __init__(self) -> None:
        self.requests: List[Request] = []
        self._queue: Dict[Tuple[str, str], Deque[Reply]] = defaultdict(deque)
        self._lock = threading.Lock()
        mock = self

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, *args: Any) -> None:
                pass

            def _handle(self) -> None:
                parts = urlsplit(self.path)
                length = int(self.headers.get("content-length") or 0)
                raw = self.rfile.read(length) if length else b""
                body: Any = None
                if raw:
                    try:
                        body = json.loads(raw)
                    except ValueError:
                        body = raw.decode()
                req = Request(
                    self.command,
                    parts.path,
                    parse_qs(parts.query, keep_blank_values=True),
                    {k.lower(): v for k, v in self.headers.items()},
                    body,
                )
                reply = mock._reply(req)
                if reply.drop:
                    import socket as _socket

                    self.close_connection = True
                    try:
                        self.connection.shutdown(_socket.SHUT_RDWR)
                    except OSError:
                        pass
                    return
                if reply.text is not None:
                    payload = reply.text.encode()
                elif reply.body is None and reply.status == 204:
                    payload = b""
                else:
                    payload = json.dumps(reply.body).encode()
                self.send_response(reply.status)
                self.send_header("content-type", reply.content_type)
                self.send_header("content-length", str(len(payload)))
                for k, v in reply.headers.items():
                    self.send_header(k, v)
                self.end_headers()
                self.wfile.write(payload)

            do_GET = do_POST = do_DELETE = _handle

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.server.daemon_threads = True
        self.thread = threading.Thread(
            target=self.server.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True
        )
        self.thread.start()

    @property
    def url(self) -> str:
        host, port = self.server.server_address[:2]
        return f"http://{host}:{port}"

    def add(
        self,
        method: str,
        path: str,
        status: int = 200,
        body: Any = None,
        headers: Optional[Dict[str, str]] = None,
        text: Optional[str] = None,
        content_type: str = "application/json; charset=utf-8",
        times: int = 1,
        drop: bool = False,
    ) -> None:
        """Queue ``times`` replies for ``method path`` (served after authentication passes)."""
        with self._lock:
            for _ in range(times):
                self._queue[(method, path)].append(
                    Reply(status, body, dict(headers or {}), text, content_type, drop)
                )

    def calls(self, path: str) -> List[Request]:
        return [r for r in self.requests if r.path == path]

    def _reply(self, req: Request) -> Reply:
        with self._lock:
            self.requests.append(req)
        if req.path.startswith("/v1/"):
            denied = _mgmt_auth(req)
        else:
            denied = _classic_auth(req)
        if denied is not None:
            return denied
        with self._lock:
            queue = self._queue.get((req.method, req.path))
            if queue:
                reply = queue.popleft()
            else:
                reply = None
        if reply is None:
            reply = _default(req)
        if 200 <= reply.status < 300 or reply.status in (429, 503, 409, 422, 400):
            reply.headers.setdefault("x-ratelimit-limit", "40")
            reply.headers.setdefault("x-ratelimit-remaining", "39")
        return reply

    def close(self) -> None:
        self.server.shutdown()
        self.server.server_close()


# -- WebSocket ------------------------------------------------------------------------


@dataclass
class WsConnection:
    path: str
    headers: Dict[str, str]
    received: List[Any] = field(default_factory=list)
    ws: Optional[ServerConnection] = None
    closed: asyncio.Event = field(default_factory=asyncio.Event)

    @property
    def query(self) -> Dict[str, List[str]]:
        return parse_qs(urlsplit(self.path).query)


Script = Callable[["MockStream", WsConnection], Awaitable[None]]


def frame(type_: str, data: Any, **extra: Any) -> str:
    return json.dumps({"type": type_, "data": data, **extra})


class MockStream:
    """``/v1/stream`` mock. Must be started inside the running event loop of the test."""

    def __init__(self, script: Optional[Script] = None) -> None:
        self.connections: List[WsConnection] = []
        self.script = script or default_script
        self._server: Any = None
        self.new_connection = asyncio.Event()

    async def start(self) -> "MockStream":
        self._server = await serve(self._handler, "127.0.0.1", 0)
        return self

    @property
    def port(self) -> int:
        return self._server.sockets[0].getsockname()[1]

    @property
    def base_url(self) -> str:
        return f"http://127.0.0.1:{self.port}"

    async def stop(self) -> None:
        self._server.close()
        await self._server.wait_closed()

    async def wait_connections(self, n: int, timeout: float = 5.0) -> WsConnection:
        async def _wait() -> None:
            while len(self.connections) < n:
                self.new_connection.clear()
                await self.new_connection.wait()

        await asyncio.wait_for(_wait(), timeout)
        return self.connections[n - 1]

    async def wait_received(self, conn: WsConnection, n: int, timeout: float = 5.0) -> List[Any]:
        async def _wait() -> None:
            while len(conn.received) < n:
                await asyncio.sleep(0.005)

        await asyncio.wait_for(_wait(), timeout)
        return conn.received

    async def _handler(self, ws: ServerConnection) -> None:
        conn = WsConnection(ws.request.path, {k.lower(): v for k, v in ws.request.headers.raw_items()}, ws=ws)
        self.connections.append(conn)
        self.new_connection.set()
        try:
            await self.script(self, conn)
        finally:
            conn.closed.set()


async def authenticate(conn: WsConnection) -> bool:
    """Like the real server: the upgrade succeeds, a bad key is then closed with 1008 and the reason."""
    assert conn.ws is not None
    key = conn.headers.get("x-api-key") or (conn.query.get("apiKey") or [None])[0]
    if key is None:
        await conn.ws.close(1008, "API key required")
        return False
    if key != API_KEY:
        await conn.ws.close(1008, "invalid api key")
        return False
    account = (conn.query.get("id") or [None])[0]
    if account is not None and account not in (ACCOUNT, OTHER_ACCOUNT):
        await conn.ws.close(1008, "account not found")
        return False
    return True


async def send_snapshots(conn: WsConnection) -> None:
    assert conn.ws is not None
    await conn.ws.send(frame("POSITIONS", [], snapshot=True))
    await conn.ws.send(frame("ORDERS", [], snapshot=True))


async def serve_messages(conn: WsConnection) -> None:
    """Record client messages; answer ``subscribe`` with one QUOTE frame."""
    assert conn.ws is not None
    async for raw in conn.ws:
        try:
            msg = json.loads(raw)
        except ValueError:
            msg = raw
        conn.received.append(msg)
        if isinstance(msg, dict) and msg.get("action") in ("subscribe", "subscribe_candles"):
            await conn.ws.send(
                frame(
                    "QUOTE",
                    {
                        "symbol": msg["symbol"],
                        "bid": 1.1,
                        "ask": 1.1002,
                        "last": 0.0,
                        "volume": 0,
                        "volumeReal": 0.0,
                        "flags": 6,
                        "flagNames": ["BID", "ASK"],
                        "time": 1791796502,
                        "timeMsc": 1791796502000,
                        "timeUtc": 1791796502,
                        "timeMscUtc": 1791796502000,
                    },
                )
            )


async def default_script(mock: MockStream, conn: WsConnection) -> None:
    if not await authenticate(conn):
        return
    await send_snapshots(conn)
    await serve_messages(conn)

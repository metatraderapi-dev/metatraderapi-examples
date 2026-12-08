"""Offline tests. The SDK client is an autospec mock of ``MetaTraderAPI`` (so a wrong method name or argument
fails the test) backed by a tiny in-memory account."""

import http.client
import json
import logging
import socket
import threading
from datetime import datetime, timezone
from typing import Any, Dict, Iterator, List
from unittest.mock import create_autospec

import pytest
from bridge import Bridge, Config, make_server, parse_symbol_map, parse_time, round_down
from metatraderapi import BadRequest, MetaTraderAPI, Operation, ServerError, Timeout

SECRET = "s3cret-for-tests-0123456789"
NOW = 1_800_000_000.0
NOW_ISO = datetime.fromtimestamp(NOW, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


class Clock:
    def __init__(self) -> None:
        self.now = NOW

    def __call__(self) -> float:
        return self.now


class FakeAccount:
    """Open positions of one account; ``api`` is the mocked SDK client working on them."""

    def __init__(self) -> None:
        self.symbols = ["EURUSD.pro", "GBPUSD.pro", "GOLD"]
        self.positions: List[Dict[str, Any]] = []
        self.refuse = None  # a retcode to answer instead of a fill
        self._ticket = 100
        self.api = create_autospec(MetaTraderAPI, instance=True)
        self.api.symbol_list.side_effect = lambda **kw: list(self.symbols)
        self.api.symbol_params.side_effect = lambda symbol, **kw: {
            "symbolGroup": {"volumeStep": 100, "minVolume": 100, "maxVolume": 500000}  # 0.01 / 0.01 / 50 lots
        }
        self.api.opened_orders.side_effect = lambda **kw: [dict(p) for p in self.positions]
        self.api.order_send.side_effect = self._send
        self.api.order_close.side_effect = self._close

    def add(self, symbol: str, order_type: int, lots: float = 0.1, expert_id: int = 7702) -> int:
        self._ticket += 1
        self.positions.append({"ticket": self._ticket, "symbol": symbol, "orderType": order_type, "lots": lots,
                               "expertId": expert_id})  # fmt: skip
        return self._ticket

    def _send(self, symbol, operation, volume, **kw):
        if self.refuse:
            return {"ticket": 0, "state": self.refuse}
        ticket = self.add(symbol, 0 if operation == Operation.BUY else 1, volume, kw.get("expert_id") or 0)
        return {"ticket": ticket, "state": 10009}

    def _close(self, ticket, **kw):
        before = len(self.positions)
        self.positions = [p for p in self.positions if p["ticket"] != ticket]
        return {"ticket": ticket, "state": 10009 if len(self.positions) < before else 10013}


@pytest.fixture
def account() -> FakeAccount:
    return FakeAccount()


@pytest.fixture
def clock() -> Clock:
    return Clock()


def make_bridge(account: FakeAccount, clock: Clock, **overrides: Any) -> Bridge:
    settings: Dict[str, Any] = dict(secret=SECRET, dry_run=False, symbol_suffix=".pro", max_volume=1.0)
    settings.update(overrides)
    return Bridge(account.api, Config(**settings), clock=clock)


@pytest.fixture
def bridge(account: FakeAccount, clock: Clock) -> Bridge:
    return make_bridge(account, clock)


def alert(**fields: Any) -> bytes:
    data: Dict[str, Any] = {"secret": SECRET, "time": NOW_ISO, "symbol": "EURUSD", "action": "buy", "volume": 0.1}
    data.update(fields)
    return json.dumps({k: v for k, v in data.items() if v is not None}).encode()


def no_trades(account: FakeAccount) -> bool:
    return not account.api.order_send.called and not account.api.order_close.called


# -- helpers ------------------------------------------------------------------------------------


def test_helpers():
    assert parse_symbol_map("XAUUSD=GOLD, US30=DJ30,bad,=x") == {"XAUUSD": "GOLD", "US30": "DJ30"}
    assert round_down(0.129, 0.01) == 0.12
    assert round_down(0.3, 0.1) == 0.3  # no float drift down to 0.2
    assert parse_time("2027-01-15T08:00:00Z") == 1800000000.0
    assert parse_time(1800000000) == parse_time("1800000000") == parse_time(1800000000000) == 1800000000.0


@pytest.mark.parametrize(
    "settings",
    [{"secret": "short"}, {"max_volume": 0}, {"max_volume": float("nan")}, {"default_volume": 5},
     {"dedupe_seconds": 10, "max_alert_age": 300}, {"max_alert_age": float("nan")},
     {"dedupe_seconds": float("nan")}, {"max_alert_age": -1, "dedupe_seconds": 600}],
)  # fmt: skip
def test_config_refuses_unsafe_settings(settings):
    with pytest.raises(ValueError):
        Config(**{"secret": SECRET, **settings})


def test_config_from_env_defaults_to_dry_run():
    cfg = Config.from_env({"WEBHOOK_SECRET": SECRET, "SYMBOL_MAP": "XAUUSD=GOLD", "ALLOWED_SYMBOLS": "EURUSD, XAUUSD"})
    assert cfg.dry_run and cfg.symbol_map == {"XAUUSD": "GOLD"} and cfg.allowed_symbols == ["EURUSD", "XAUUSD"]


# -- trading ------------------------------------------------------------------------------------


def test_buy_is_sent_and_checked(bridge, account):
    status, answer = bridge.handle(alert(sl=1.05, tp=1.2))
    assert status == 200 and answer["status"] == "filled" and answer["symbol"] == "EURUSD.pro"
    args, kw = account.api.order_send.call_args
    assert args == ("EURUSD.pro", Operation.BUY, 0.1)
    assert kw["stoploss"] == 1.05 and kw["takeprofit"] == 1.2 and kw["expert_id"] == 7702
    assert kw["client_order_id"].startswith("tv-")


def test_sell_with_symbol_map_and_exchange_prefix(account, clock):
    b = make_bridge(account, clock, symbol_map={"XAUUSD": "GOLD"})
    status, _ = b.handle(alert(symbol="OANDA:XAUUSD", action="SELL", volume="0.25", sl=0))
    assert status == 200
    args, kw = account.api.order_send.call_args
    assert args == ("GOLD", Operation.SELL, 0.25) and kw["stoploss"] is None


def test_unknown_symbol_is_refused_before_trading(bridge, account, clock):
    status, answer = bridge.handle(alert(symbol="USDJPY"))
    assert status == 422 and "USDJPY.pro" in answer["error"] and no_trades(account)
    assert bridge.handle(alert(symbol="USDJPY", id="2"))[0] == 422
    assert account.api.symbol_list.call_count == 1  # cached
    account.symbols.append("USDJPY.pro")  # the broker adds it; a miss re-reads at most once a minute
    clock.now += 61
    assert bridge.handle(alert(symbol="USDJPY", time=clock.now))[0] == 200
    assert account.api.symbol_list.call_count == 2


def test_volume_is_rounded_down_to_the_step(bridge, account):
    bridge.handle(alert(volume=0.129))
    assert account.api.order_send.call_args[0][2] == 0.12


def test_volume_below_symbol_minimum(bridge, account):
    status, answer = bridge.handle(alert(volume=0.004))
    assert status == 422 and "minimum" in answer["error"] and no_trades(account)


def test_close_only_touches_the_bridges_positions(bridge, account):
    mine = account.add("EURUSD.pro", 0)
    manual = account.add("EURUSD.pro", 1, expert_id=0)
    other = account.add("GBPUSD.pro", 0)
    pending = account.add("EURUSD.pro", 2)  # a buy limit: not a position
    status, answer = bridge.handle(alert(action="close", volume=None))
    assert status == 200 and answer == {"status": "closed", "closed": [mine]}
    assert [p["ticket"] for p in account.positions] == [manual, other, pending]


def test_close_all_positions_option(account, clock):
    account.add("EURUSD.pro", 0, expert_id=0)
    account.add("EURUSD.pro", 1, expert_id=1234)
    status, answer = make_bridge(account, clock, close_all=True).handle(alert(action="close"))
    assert status == 200 and len(answer["closed"]) == 2 and account.positions == []


def test_close_with_no_position(bridge, account):
    status, answer = bridge.handle(alert(action="close"))
    assert (status, answer) == (200, {"status": "nothing_to_close"})
    assert not account.api.order_close.called


def test_market_position_flat_means_close(bridge, account):
    account.add("EURUSD.pro", 0)
    status, answer = bridge.handle(alert(action="sell", market_position="flat"))
    assert answer["status"] == "closed" and not account.api.order_send.called


def test_close_opposite_reverses(account, clock):
    long_ticket = account.add("EURUSD.pro", 0)
    status, answer = make_bridge(account, clock, close_opposite=True).handle(alert(action="sell"))
    assert status == 200 and answer["status"] == "filled"
    account.api.order_close.assert_called_once_with(long_ticket)
    assert [p["orderType"] for p in account.positions] == [1]


def test_close_opposite_does_not_open_when_the_close_fails(account, clock):
    account.add("EURUSD.pro", 0)
    account.api.order_close.side_effect = Timeout(503, "TIMEOUT")
    status, answer = make_bridge(account, clock, close_opposite=True).handle(alert(action="sell"))
    assert status == 502 and answer["failed"][0]["error"] == "uncertain"
    assert not account.api.order_send.called


def test_broker_refusal_is_reported(bridge, account):
    account.refuse = 10019  # no money
    status, answer = bridge.handle(alert())
    assert status == 422 and answer["status"] == "rejected" and answer["retcode"] == 10019


def test_timeout_is_never_retried(bridge, account):
    account.api.order_send.side_effect = Timeout(503, "TIMEOUT")
    status, answer = bridge.handle(alert())
    assert status == 502 and answer["status"] == "uncertain"
    assert account.api.order_send.call_count == 1


def test_error_that_was_not_sent(bridge, account):
    account.api.order_send.side_effect = BadRequest(400, "TRADE_REQUEST_ERROR")
    assert bridge.handle(alert()) == (502, {"status": "error", "error": "order not sent"})


def test_failed_read_trades_nothing_and_the_alert_can_be_resent(bridge, account):
    account.api.symbol_list.side_effect = ServerError(500, "INTERNAL")
    status, _ = bridge.handle(alert())
    assert status == 502 and no_trades(account)
    account.api.symbol_list.side_effect = lambda **kw: list(account.symbols)
    assert bridge.handle(alert())[1]["status"] == "filled"


def test_dry_run_sends_nothing(account, clock):
    account.add("EURUSD.pro", 0)
    b = make_bridge(account, clock, dry_run=True)
    assert b.handle(alert()) == (200, {"status": "dry_run", "would": "Buy EURUSD.pro 0.1"})
    assert b.handle(alert(action="close", id="2")) == (200, {"status": "dry_run", "closed": [101]})
    assert no_trades(account) and len(account.positions) == 1


def test_dry_run_without_an_api_key(clock):
    b = Bridge(None, Config(secret=SECRET, dry_run=True), clock=clock)
    assert b.handle(alert(symbol="anything"))[1]["status"] == "dry_run"
    with pytest.raises(ValueError):
        Bridge(None, Config(secret=SECRET, dry_run=False))


# -- red team: authentication ---------------------------------------------------------------------


@pytest.mark.parametrize(
    "secret",
    [None, "", "wrong", SECRET + "x", SECRET[:-1], SECRET.upper(), 12345, ["s"], {"a": 1}, True,
     "sécret-ünïcode-0123456789", "\ud800" + SECRET],
)  # fmt: skip
def test_wrong_secret_is_401_and_touches_nothing(bridge, account, secret):
    body = json.loads(alert())
    body["secret"] = secret
    status, answer = bridge.handle(json.dumps(body).encode())
    assert (status, answer) == (401, {"status": "unauthorized"})
    assert not account.api.method_calls


def test_wrong_secret_does_not_burn_the_alert_id(bridge, account):
    bridge.handle(alert(secret="wrong", id="a1"))
    assert bridge.handle(alert(id="a1"))[1]["status"] == "filled"


def test_secret_is_compared_in_constant_time(bridge, monkeypatch):
    import bridge as module

    calls = []
    monkeypatch.setattr(module.hmac, "compare_digest", lambda a, b: calls.append((a, b)) or a == b)
    bridge.handle(alert(secret="guess"))
    assert calls == [(b"guess", SECRET.encode())]


# -- red team: replay and duplicates ----------------------------------------------------------------


def test_same_alert_twice_trades_once(bridge, account):
    assert bridge.handle(alert(id="42"))[1]["status"] == "filled"
    assert bridge.handle(alert(id="42")) == (200, {"status": "duplicate"})
    assert account.api.order_send.call_count == 1


def test_without_id_identical_bodies_are_duplicates(bridge, account):
    bridge.handle(alert())
    assert bridge.handle(alert())[1]["status"] == "duplicate"
    assert bridge.handle(alert(time=NOW - 1))[1]["status"] == "filled"  # a different alert
    assert account.api.order_send.call_count == 2


def test_client_order_id_is_derived_from_the_alert(account, clock):
    make_bridge(account, clock).handle(alert(id="42"))
    make_bridge(account, clock).handle(alert(id="42"))  # e.g. after a restart: the API de-duplicates
    first, second = (c.kwargs["client_order_id"] for c in account.api.order_send.call_args_list)
    assert first == second


def test_replay_after_the_dedupe_window_is_stale(bridge, account, clock):
    bridge.handle(alert(id="42"))
    clock.now += 601  # dedupe entry expired, but the alert time is now 601 s old
    status, answer = bridge.handle(alert(id="42"))
    assert status == 400 and "older" in answer["error"]
    assert account.api.order_send.call_count == 1


@pytest.mark.parametrize("when", [NOW - 301, NOW + 61, None, "yesterday", "", True, [1], 1e300])
def test_stale_future_or_missing_time(bridge, account, when):
    body = json.loads(alert())
    body["time"] = when
    if when is None:
        del body["time"]
    status, _ = bridge.handle(json.dumps(body).encode())
    assert status == 400 and no_trades(account)


def test_time_can_be_optional(account, clock):
    body = json.loads(alert())
    del body["time"]
    assert make_bridge(account, clock, require_time=False).handle(json.dumps(body).encode())[0] == 200


def test_concurrent_duplicates_trade_once(bridge, account):
    results = []
    threads = [threading.Thread(target=lambda: results.append(bridge.handle(alert(id="x")))) for _ in range(20)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert account.api.order_send.call_count == 1
    assert sorted(r[1]["status"] for r in results).count("duplicate") == 19


def test_dedupe_table_is_bounded(bridge, monkeypatch):
    import bridge as module

    monkeypatch.setattr(module, "MAX_DEDUPE_ENTRIES", 2)
    assert bridge.handle(alert(id="1"))[0] == 200
    assert bridge.handle(alert(id="2"))[0] == 200
    assert bridge.handle(alert(id="3"))[0] == 429


# -- red team: volume, symbol and JSON --------------------------------------------------------------


@pytest.mark.parametrize(
    "volume", [1.01, 1000, "5", 1e300, -0.1, 0, "0", "abc", "nan", "inf", "1_0", "\u0661", "1e-1", True, [0.1], {}]
)
def test_bad_or_oversized_volume(bridge, account, volume):
    status, _ = bridge.handle(alert(volume=volume))
    assert status == 400 and no_trades(account)


def test_missing_volume_uses_default_volume(account, clock):
    body = json.loads(alert())
    del body["volume"]
    assert make_bridge(account, clock).handle(json.dumps(body).encode())[0] == 400
    assert make_bridge(account, clock, default_volume=0.05).handle(json.dumps(body).encode())[1]["volume"] == 0.05


@pytest.mark.parametrize("sl", [-1, "x", float("inf"), [1]])
def test_bad_stop_loss(bridge, account, sl):
    assert bridge.handle(alert(sl=sl))[0] == 400 and no_trades(account)


@pytest.mark.parametrize("action", ["", "BUYY", "close_all", "delete", None, 1, ["buy"]])
def test_bad_action(bridge, account, action):
    body = json.loads(alert())
    body["action"] = action
    assert bridge.handle(json.dumps(body).encode())[0] == 400 and no_trades(account)


@pytest.mark.parametrize("symbol", ["", "EURUSD\nINFO fake log", "../etc", "A" * 33, "EUR USD", None, 5, ["EURUSD"]])
def test_bad_symbol(bridge, account, symbol):
    assert bridge.handle(alert(symbol=symbol))[0] == 400 and no_trades(account)


def test_allowed_symbols(account, clock):
    b = make_bridge(account, clock, allowed_symbols=["EURUSD"])
    assert b.handle(alert(symbol="GBPUSD"))[0] == 400
    assert b.handle(alert(symbol="EURUSD"))[0] == 200


@pytest.mark.parametrize(
    "body",
    [b"", b"not json", b"[1,2]", b'"buy"', b"null", b"\xff\xfe", b"[" * 3000 + b"]" * 3000,
     b'{"secret": NaN}', b'{"volume": Infinity, "secret": "x"}', b'{"secret": "' + SECRET.encode() + b'"'],
)  # fmt: skip
def test_malformed_json(bridge, account, body):
    status, answer = bridge.handle(body)
    assert status == 400 and answer["status"] == "error" and not account.api.method_calls


def test_bad_id(bridge, account):
    assert bridge.handle(alert(id="x" * 129))[0] == 400
    assert bridge.handle(alert(id={"a": 1}))[0] == 400
    assert no_trades(account)


def test_secret_is_never_logged(bridge, account, caplog):
    caplog.set_level(logging.DEBUG)
    for body in (alert(), alert(), alert(volume=99), alert(secret=SECRET + "x"), alert(symbol="NOPE")):
        bridge.handle(body)
    assert caplog.records and SECRET not in caplog.text


# -- HTTP server ----------------------------------------------------------------------------------


@pytest.fixture
def server(bridge) -> Iterator[Any]:
    srv = make_server(bridge, "127.0.0.1", 0)
    thread = threading.Thread(target=srv.serve_forever, daemon=True)
    thread.start()
    yield srv
    srv.shutdown()
    srv.server_close()


def request(server, method: str, path: str, body: bytes = b"", headers: Dict[str, str] = None):
    conn = http.client.HTTPConnection("127.0.0.1", server.server_address[1], timeout=5)
    conn.request(method, path, body=body, headers=headers or {})
    resp = conn.getresponse()
    data = resp.read()
    conn.close()
    is_json = resp.getheader("Content-Type") == "application/json"
    return resp.status, json.loads(data) if is_json else None


def raw(server, data: bytes) -> bytes:
    with socket.create_connection(("127.0.0.1", server.server_address[1]), timeout=5) as s:
        s.sendall(data)
        return s.recv(4096)


def test_http_webhook(server, account):
    status, answer = request(server, "POST", "/webhook", alert(), {"Content-Type": "text/plain"})
    assert status == 200 and answer["status"] == "filled"
    assert request(server, "POST", "/webhook", alert(secret="nope"))[0] == 401


def test_http_routes(server):
    assert request(server, "GET", "/health") == (200, {"ok": True})
    assert request(server, "GET", "/webhook")[0] == 404
    assert request(server, "POST", "/other", alert())[0] == 404
    assert request(server, "PUT", "/webhook", alert())[0] == 501


def test_http_body_limits(server, account):
    assert request(server, "POST", "/webhook", b"x" * 5000)[0] == 413
    assert raw(server, b"POST /webhook HTTP/1.1\r\nHost: x\r\n\r\n").startswith(b"HTTP/1.0 411")
    assert raw(server, b"POST /webhook HTTP/1.1\r\nHost: x\r\nContent-Length: -5\r\n\r\n").startswith(b"HTTP/1.0 400")
    assert raw(server, b"POST /webhook HTTP/1.1\r\nHost: x\r\nContent-Length: abc\r\n\r\n").startswith(b"HTTP/1.0 400")
    assert not account.api.method_calls


def test_http_internal_error_leaks_nothing(server, bridge, monkeypatch):
    def boom(*a, **kw):
        raise RuntimeError("secret detail")

    monkeypatch.setattr(bridge, "execute", boom)
    assert request(server, "POST", "/webhook", alert()) == (500, {"status": "error", "error": "internal error"})


def test_http_connection_cap(bridge):
    srv = make_server(bridge, "127.0.0.1", 0, max_connections=2)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    try:
        port = srv.server_address[1]
        stalled = [socket.create_connection(("127.0.0.1", port)) for _ in range(2)]  # never send a request
        for s in stalled:
            s.sendall(b"POST /webhook HTTP/1.1\r\n")
        with socket.create_connection(("127.0.0.1", port), timeout=5) as extra:
            try:
                extra.sendall(b"GET /health HTTP/1.1\r\n\r\n")
                answer = extra.recv(100)
            except ConnectionError:
                answer = b""
            assert answer == b""  # dropped: the stalled clients hold both slots
        for s in stalled:
            s.close()
        for _ in range(50):  # the slots are released once the stalled handlers notice the close
            try:
                assert request(srv, "GET", "/health") == (200, {"ok": True})
                break
            except (AssertionError, ConnectionError, http.client.HTTPException):
                threading.Event().wait(0.05)
        else:
            raise AssertionError("slots were not released")
    finally:
        srv.shutdown()
        srv.server_close()


def test_same_strategy_id_on_two_charts_is_not_a_duplicate(bridge, account):
    assert bridge.handle(alert(id="Long-" + NOW_ISO, symbol="EURUSD"))[1]["status"] == "filled"
    assert bridge.handle(alert(id="Long-" + NOW_ISO, symbol="GBPUSD"))[1]["status"] == "filled"
    keys = {c.kwargs["client_order_id"] for c in account.api.order_send.call_args_list}
    assert len(keys) == 2


@pytest.mark.parametrize("action,position", [("sell", "long"), ("buy", "short")])
def test_partial_strategy_exit_is_refused(account, clock, action, position):
    account.add("EURUSD.pro", 0)
    b = make_bridge(account, clock, close_opposite=True)
    status, answer = b.handle(alert(action=action, market_position=position))
    assert status == 422 and "partial exit" in answer["error"] and no_trades(account)


def test_alert_that_expires_while_waiting_is_not_sent(bridge, account, clock):
    def slow_symbol_list(**kw):
        clock.now += 400  # e.g. slow reads with retries
        return list(account.symbols)

    account.api.symbol_list.side_effect = slow_symbol_list
    status, answer = bridge.handle(alert())
    assert status == 409 and not account.api.order_send.called


def test_odd_ticket_from_the_api_does_not_crash_a_close(bridge, account):
    account.add("EURUSD.pro", 0)
    account.api.order_close.side_effect = ValueError("ticket must be an int")
    status, answer = bridge.handle(alert(action="close"))
    assert status == 502 and answer["status"] == "error"


def test_http_stalled_client_is_cut_after_the_deadline(bridge, monkeypatch):
    import bridge as module

    monkeypatch.setattr(module.Handler, "deadline", 0.5)
    monkeypatch.setattr(module.Handler, "timeout", 5)
    srv = make_server(bridge, "127.0.0.1", 0, max_connections=1)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    try:
        with socket.create_connection(("127.0.0.1", srv.server_address[1]), timeout=5) as s:
            s.sendall(b"POST /webhook HTTP/1.1\r\n")  # and then nothing, trickling would do the same
            try:
                assert s.recv(100) == b""  # cut after 0.5 s, long before the 5 s read timeout
            except ConnectionError:
                pass
        for _ in range(50):
            try:
                assert request(srv, "GET", "/health") == (200, {"ok": True})
                break
            except (AssertionError, ConnectionError, http.client.HTTPException):
                threading.Event().wait(0.05)
        else:
            raise AssertionError("slot was not released")
    finally:
        srv.shutdown()
        srv.server_close()

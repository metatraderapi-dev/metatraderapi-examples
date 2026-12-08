"""TradingView alerts -> MT5/MT4 orders, through metatraderapi.net.

A TradingView alert POSTs a small JSON message to this server; the server checks it and places or
closes market orders on one account through the ``metatraderapi`` SDK. Standard library + the SDK, nothing
else.

    {"secret": "...", "time": "{{timenow}}", "symbol": "{{ticker}}", "action": "buy", "volume": 0.1}

Every alert goes through the same steps, and the first one that fails answers the request:

1. Parse: a JSON object of at most 4 KB (400 / 413 / 411).
2. Authenticate: ``secret`` must equal ``WEBHOOK_SECRET`` (constant-time compare, 401). Nothing else is
   looked at, logged or remembered before this step.
3. Validate: action, symbol, volume (> 0 and <= ``MAX_VOLUME``), sl/tp, and the alert ``time``, which must
   be at most ``MAX_ALERT_AGE`` seconds old (400). A captured alert therefore cannot be replayed later.
4. De-duplicate: the same alert (its ``id``, else the whole message) within ``DEDUPE_SECONDS`` is answered
   ``duplicate`` and not traded again. The ``clientOrderId`` is derived from the same key, so the API
   de-duplicates a resend too.
5. Trade (one alert at a time): map the symbol, check it exists on the account, round the volume down to
   the symbol's volume step, then ``order_send`` / ``order_close``. HTTP 200 is not a fill: the bridge
   checks ``is_filled()`` and never retries a trade that may have executed.

``DRY_RUN=true`` (the default) runs steps 1-5 but sends no trade. Run ``python bridge.py`` with the
variables from ``.env.example`` set.
"""

from __future__ import annotations

import hashlib
import hmac
import json
import logging
import math
import os
import re
import socket
import threading
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, Callable, Dict, List, Optional, Tuple

from metatraderapi import MetaTraderAPI, MetaTraderAPIError, Operation, describe_retcode, is_filled

log = logging.getLogger("bridge")

# Open positions (OpenedOrders) use the standard codes: 0 = buy, 1 = sell; 2-7 are pending orders.
BUY, SELL = 0, 1
ACTIONS = ("buy", "sell", "close")
SYMBOL_RE = re.compile(r"[A-Za-z0-9._#+-]{1,32}")
MAX_DEDUPE_ENTRIES = 10_000

Reply = Tuple[int, Dict[str, Any]]


# -- configuration ------------------------------------------------------------------------


def _bool(value: str) -> bool:
    return value.strip().lower() in ("1", "true", "yes", "on")


def parse_symbol_map(text: str) -> Dict[str, str]:
    """``"XAUUSD=GOLD,US30=DJ30"`` -> ``{"XAUUSD": "GOLD", "US30": "DJ30"}``."""
    result: Dict[str, str] = {}
    for pair in text.split(","):
        if "=" in pair:
            src, dst = (s.strip() for s in pair.split("=", 1))
            if src and dst:
                result[src] = dst
    return result


@dataclass
class Config:
    secret: str
    dry_run: bool = True
    symbol_suffix: str = ""
    symbol_map: Dict[str, str] = field(default_factory=dict)
    allowed_symbols: List[str] = field(default_factory=list)  # TradingView names; empty = any
    default_volume: Optional[float] = None
    max_volume: float = 1.0
    expert_id: int = 7702
    comment: str = "tradingview"
    close_opposite: bool = False
    close_all: bool = False  # close also positions the bridge did not open
    require_time: bool = True
    max_alert_age: float = 300.0
    dedupe_seconds: float = 600.0
    max_body_bytes: int = 4096
    path: str = "/webhook"

    def __post_init__(self) -> None:
        if len(self.secret) < 16:
            raise ValueError("WEBHOOK_SECRET must be at least 16 characters (e.g. python -c 'import secrets; "
                             "print(secrets.token_urlsafe(32))')")  # fmt: skip
        if not (self.max_volume > 0 and math.isfinite(self.max_volume)):
            raise ValueError("MAX_VOLUME must be a positive number")
        if self.default_volume is not None and not 0 < self.default_volume <= self.max_volume:
            raise ValueError("DEFAULT_VOLUME must be > 0 and <= MAX_VOLUME")
        for name in ("max_alert_age", "dedupe_seconds"):
            value = getattr(self, name)
            if not (math.isfinite(value) and value > 0):  # NaN would switch the check off silently
                raise ValueError(f"{name.upper()} must be a positive number")
        if self.dedupe_seconds < self.max_alert_age:
            raise ValueError("DEDUPE_SECONDS must be >= MAX_ALERT_AGE, or an old alert could be replayed")

    @classmethod
    def from_env(cls, env: Optional[Dict[str, str]] = None) -> "Config":
        env = dict(os.environ if env is None else env)
        default_volume = env.get("DEFAULT_VOLUME", "").strip()
        return cls(
            secret=env.get("WEBHOOK_SECRET", ""),
            dry_run=_bool(env.get("DRY_RUN", "true")),
            symbol_suffix=env.get("SYMBOL_SUFFIX", "").strip(),
            symbol_map=parse_symbol_map(env.get("SYMBOL_MAP", "")),
            allowed_symbols=[s.strip() for s in env.get("ALLOWED_SYMBOLS", "").split(",") if s.strip()],
            default_volume=float(default_volume) if default_volume else None,
            max_volume=float(env.get("MAX_VOLUME", "1.0")),
            expert_id=int(env.get("EXPERT_ID", "7702")),
            comment=env.get("ORDER_COMMENT", "tradingview"),
            close_opposite=_bool(env.get("CLOSE_OPPOSITE", "false")),
            close_all=_bool(env.get("CLOSE_ALL_POSITIONS", "false")),
            require_time=_bool(env.get("REQUIRE_TIME", "true")),
            max_alert_age=float(env.get("MAX_ALERT_AGE", "300")),
            dedupe_seconds=float(env.get("DEDUPE_SECONDS", "600")),
            path=env.get("WEBHOOK_PATH", "/webhook"),
        )


# -- parsing and validation ----------------------------------------------------------------


class BadAlert(Exception):
    def __init__(self, status: int, message: str) -> None:
        super().__init__(message)
        self.status = status


def _reject_constant(name: str) -> None:
    raise ValueError(f"{name} is not allowed")


def parse_json(body: bytes) -> Dict[str, Any]:
    try:
        data = json.loads(body.decode("utf-8"), parse_constant=_reject_constant)  # no NaN / Infinity
    except (ValueError, RecursionError):
        raise BadAlert(400, "body is not valid JSON") from None
    if not isinstance(data, dict):
        raise BadAlert(400, "body must be a JSON object")
    return data


def check_secret(data: Dict[str, Any], secret: str) -> bool:
    given = data.get("secret")
    if not isinstance(given, str):
        return False
    # compare bytes: compare_digest refuses non-ASCII str (a 500); "surrogatepass" keeps a lone "\ud800" from
    # crashing the encode
    return hmac.compare_digest(given.encode("utf-8", "surrogatepass"), secret.encode("utf-8", "surrogatepass"))


def number(data: Dict[str, Any], key: str) -> Optional[float]:
    """A finite number >= 0 (a numeric string is accepted too); None when missing or empty."""
    value = data.get(key)
    if value is None or value == "":
        return None
    if isinstance(value, bool) or not isinstance(value, (int, float, str)):
        raise BadAlert(400, f"{key} must be a number")
    if isinstance(value, str) and not re.fullmatch(r"\s*\d+(\.\d+)?\s*", value, re.ASCII):
        raise BadAlert(400, f"{key} must be a number")  # float() alone also takes "1_0" and non-ASCII digits
    try:
        result = float(value)
    except ValueError:
        raise BadAlert(400, f"{key} must be a number") from None
    if not math.isfinite(result) or result < 0:
        raise BadAlert(400, f"{key} must be a finite number >= 0")
    return result


def parse_time(value: Any) -> float:
    """``{{timenow}}`` (ISO 8601) or unix seconds / milliseconds -> unix seconds."""
    if isinstance(value, bool):
        raise ValueError(value)
    if isinstance(value, str) and re.fullmatch(r"\d{9,13}(\.\d+)?", value.strip()):
        value = float(value)
    if isinstance(value, (int, float)):
        seconds = float(value)
        return seconds / 1000 if seconds > 1e11 else seconds
    if isinstance(value, str):
        stamp = datetime.fromisoformat(value.strip().replace("Z", "+00:00"))  # Python 3.9 has no "Z"
        if stamp.tzinfo is None:
            stamp = stamp.replace(tzinfo=timezone.utc)
        return stamp.timestamp()
    raise ValueError(value)


@dataclass
class Alert:
    action: str
    symbol: str  # as sent by TradingView, exchange prefix removed
    volume: Optional[float]
    sl: Optional[float]
    tp: Optional[float]
    key: str  # de-duplication key
    sent: Optional[float] = None  # alert time (unix seconds), if the alert has one


def validate(data: Dict[str, Any], cfg: Config, now: float) -> Alert:
    action = str(data.get("action", "")).strip().lower()
    if str(data.get("market_position", "")).strip().lower() == "flat":
        action = "close"  # a strategy exit: {{strategy.market_position}} is "flat" after the order
    if action not in ACTIONS:
        raise BadAlert(400, "action must be buy, sell or close")

    symbol = data.get("symbol")
    if not isinstance(symbol, str):
        raise BadAlert(400, "symbol is missing")
    symbol = symbol.strip().rsplit(":", 1)[-1]  # "OANDA:EURUSD" -> "EURUSD"
    if not SYMBOL_RE.fullmatch(symbol):
        raise BadAlert(400, "symbol has invalid characters")
    if cfg.allowed_symbols and symbol not in cfg.allowed_symbols:
        raise BadAlert(400, f"symbol {symbol} is not in ALLOWED_SYMBOLS")

    volume = None
    if action != "close":
        volume = number(data, "volume")
        volume = cfg.default_volume if volume is None else volume
        if volume is None:
            raise BadAlert(400, "volume is missing (or set DEFAULT_VOLUME)")
        if volume <= 0:
            raise BadAlert(400, "volume must be > 0")
        if volume > cfg.max_volume:
            raise BadAlert(400, f"volume {volume:g} is above MAX_VOLUME {cfg.max_volume:g}")

    position = str(data.get("market_position", "")).strip().lower()
    if (action, position) in (("sell", "long"), ("buy", "short")):
        # a partial exit: the strategy is still long (short). Opening the other side would be wrong.
        raise BadAlert(422, f"partial exit ({action} while market_position={position}) is not supported")

    sent = None
    if "time" in data or cfg.require_time:
        try:
            sent = parse_time(data.get("time"))
        except (ValueError, TypeError, OverflowError, OSError):
            raise BadAlert(400, "time is missing or not a timestamp (use {{timenow}})") from None
        if now - sent > cfg.max_alert_age:
            raise BadAlert(400, f"alert is older than MAX_ALERT_AGE ({cfg.max_alert_age:g} s)")
        if sent - now > 60:
            raise BadAlert(400, "alert time is in the future (check the server clock)")

    alert_id = data.get("id")
    if alert_id not in (None, ""):
        if not isinstance(alert_id, (str, int)) or isinstance(alert_id, bool) or len(str(alert_id)) > 128:
            raise BadAlert(400, "id must be a string of at most 128 characters")
        key = f"id:{symbol}:{action}:{alert_id}"  # the same strategy id may fire on many charts
    else:
        rest = {k: v for k, v in data.items() if k != "secret"}
        key = "body:" + json.dumps(rest, sort_keys=True, separators=(",", ":"))
    # sl / tp are absolute prices; 0 or missing = none
    return Alert(action, symbol, volume, number(data, "sl") or None, number(data, "tp") or None, key, sent)


def round_down(volume: float, step: float) -> float:
    step = step if step > 0 else 0.01
    return round(math.floor(volume / step + 1e-9) * step, 8)


# -- the bridge -----------------------------------------------------------------------------


class Bridge:
    def __init__(self, api: Optional[MetaTraderAPI], cfg: Config, clock: Callable[[], float] = time.time) -> None:
        if api is None and not cfg.dry_run:
            raise ValueError("an API client is required unless DRY_RUN is on")
        self.api = api
        self.cfg = cfg
        self.clock = clock
        self._seen: Dict[str, float] = {}
        self._seen_lock = threading.Lock()
        self._trade_lock = threading.Lock()  # one alert at a time: no two closes race for the same ticket
        self._symbols: Optional[set] = None
        self._symbols_read = 0.0
        self._limits: Dict[str, Dict[str, float]] = {}

    # entry point: raw body in, (HTTP status, JSON answer) out
    def handle(self, body: bytes, client: str = "-") -> Reply:
        try:
            data = parse_json(body)
            if not check_secret(data, self.cfg.secret):
                log.warning("%s: rejected alert: wrong or missing secret", client)
                return 401, {"status": "unauthorized"}
            alert = validate(data, self.cfg, self.clock())
        except BadAlert as e:
            log.warning("%s: rejected alert: %s", client, e)
            return e.status, {"status": "error", "error": str(e)}

        first = self._remember(alert.key)
        if first is None:
            log.warning("%s: rejected alert: too many alerts in DEDUPE_SECONDS", client)
            return 429, {"status": "error", "error": "too many alerts"}
        if not first:
            log.info("%s: duplicate %s %s ignored", client, alert.action, alert.symbol)
            return 200, {"status": "duplicate"}

        # Both exceptions below are raised before any trade call (trade errors are handled in open/close),
        # so nothing was traded and the same alert may be sent again.
        with self._trade_lock:
            try:
                return self.execute(alert)
            except BadAlert as e:
                self._forget(alert.key)
                log.warning("%s: %s %s not traded: %s", client, alert.action, alert.symbol, e)
                return e.status, {"status": "error", "error": str(e)}
            except MetaTraderAPIError as e:  # a read (symbols, volumes, positions) failed
                self._forget(alert.key)
                log.error("%s: %s %s not traded: %s", client, alert.action, alert.symbol, e)
                return 502, {"status": "error", "error": "API request failed, nothing was traded"}

    def _remember(self, key: str) -> Optional[bool]:
        """True = first time seen, False = duplicate, None = de-duplication table full."""
        now = self.clock()
        with self._seen_lock:
            for k in [k for k, t in self._seen.items() if now - t > self.cfg.dedupe_seconds]:
                del self._seen[k]
            if key in self._seen:
                return False
            if len(self._seen) >= MAX_DEDUPE_ENTRIES:
                return None
            self._seen[key] = now
            return True

    def _forget(self, key: str) -> None:
        with self._seen_lock:
            self._seen.pop(key, None)

    # -- symbols and volumes ------------------------------------------------------------------

    def account_symbol(self, symbol: str) -> str:
        """TradingView name -> account name: SYMBOL_MAP first, else add SYMBOL_SUFFIX; must exist."""
        name = self.cfg.symbol_map.get(symbol, symbol + self.cfg.symbol_suffix)
        if self.api is not None:
            stale = self.clock() - self._symbols_read > 60
            if self._symbols is None or (name not in self._symbols and stale):
                self._symbols = set(self.api.symbol_list())  # re-read on a miss: the broker may have added it
                self._symbols_read = self.clock()
            if name not in self._symbols:
                raise BadAlert(422, f"no symbol {name} on this account (check SYMBOL_SUFFIX / SYMBOL_MAP)")
        return name

    def lots(self, symbol: str, volume: float) -> float:
        if self.api is None:
            return round_down(volume, 0.01)
        if symbol not in self._limits:
            group = self.api.symbol_params(symbol).get("symbolGroup") or {}
            # symbol_params volumes are lots x 10000
            self._limits[symbol] = {
                "step": (group.get("volumeStep") or 100) / 10000,
                "min": (group.get("minVolume") or 100) / 10000,
                "max": (group.get("maxVolume") or 0) / 10000,
            }
        lim = self._limits[symbol]
        lots = round_down(volume, lim["step"])
        if lots < lim["min"] - 1e-9:
            raise BadAlert(422, f"volume {volume:g} is below the minimum {lim['min']:g} of {symbol}")
        if lim["max"] and lots > lim["max"] + 1e-9:
            raise BadAlert(422, f"volume {volume:g} is above the maximum {lim['max']:g} of {symbol}")
        return lots

    def positions(self, symbol: str, side: Optional[int] = None) -> List[Dict[str, Any]]:
        assert self.api is not None
        return [
            o for o in self.api.opened_orders()
            if o.get("symbol") == symbol and o.get("orderType") in (BUY, SELL)
            and (side is None or o.get("orderType") == side)
            and (self.cfg.close_all or o.get("expertId") == self.cfg.expert_id)
        ]  # fmt: skip

    # -- trading --------------------------------------------------------------------------------

    def execute(self, alert: Alert) -> Reply:
        if self._expired(alert):
            return 409, {"status": "error", "error": "alert expired before it could be sent"}
        symbol = self.account_symbol(alert.symbol)
        if alert.action == "close":
            return self.close(symbol, None)
        side = BUY if alert.action == "buy" else SELL
        lots = self.lots(symbol, alert.volume or 0)
        if self.cfg.close_opposite:
            status, answer = self.close(symbol, SELL if side == BUY else BUY)
            if status != 200:
                return status, answer  # do not open while the opposite position may still be there
        return self.open(alert, symbol, side, lots)

    def _expired(self, alert: Alert) -> bool:
        """Re-check the age right before trading: an alert may have waited for the lock or for slow reads."""
        if alert.sent is not None and self.clock() - alert.sent > self.cfg.max_alert_age:
            log.error("%s %s not traded: it became older than MAX_ALERT_AGE while waiting", alert.action, alert.symbol)
            return True
        return False

    def open(self, alert: Alert, symbol: str, side: int, lots: float) -> Reply:
        op = Operation.BUY if side == BUY else Operation.SELL
        what = f"{op.value} {symbol} {lots:g}"
        if self.cfg.dry_run:
            log.info("DRY RUN: would send %s sl=%s tp=%s", what, alert.sl, alert.tp)
            return 200, {"status": "dry_run", "would": what}
        assert self.api is not None
        if self._expired(alert):
            return 409, {"status": "error", "error": "alert expired before it could be sent"}
        # same alert -> same clientOrderId, so the API itself also refuses to open it twice
        client_order_id = "tv-" + hashlib.sha256(alert.key.encode()).hexdigest()[:32]
        try:
            order = self.api.order_send(
                symbol, op, lots, stoploss=alert.sl, takeprofit=alert.tp, expert_id=self.cfg.expert_id,
                comment=self.cfg.comment, client_order_id=client_order_id,
            )  # fmt: skip
        except MetaTraderAPIError as e:
            if getattr(e, "may_have_executed", False):
                log.error("%s: MAY HAVE EXECUTED (%s); not retried, check the open positions", what, e)
                return 502, {"status": "uncertain", "error": "order may have executed; not retried"}
            log.error("%s failed: %s", what, e)
            return 502, {"status": "error", "error": "order not sent"}
        if not is_filled(order):
            reason = describe_retcode(order.get("state"))
            log.error("%s refused by the broker: %s", what, reason)
            return 422, {"status": "rejected", "retcode": order.get("state"), "reason": reason}
        log.info("%s filled: #%s", what, order.get("ticket"))
        return 200, {"status": "filled", "ticket": order.get("ticket"), "symbol": symbol, "volume": lots}

    def close(self, symbol: str, side: Optional[int]) -> Reply:
        """Close the bridge's positions on ``symbol`` (one side, or both)."""
        if self.api is None:
            log.info("DRY RUN: would close positions on %s", symbol)
            return 200, {"status": "dry_run", "would": f"close {symbol}"}
        targets = self.positions(symbol, side)
        if not targets:
            log.info("close %s: no open position", symbol)
            return 200, {"status": "nothing_to_close"}
        closed: List[int] = []
        failed: List[Dict[str, Any]] = []
        for pos in targets:
            ticket = pos["ticket"]
            if self.cfg.dry_run:
                log.info("DRY RUN: would close #%s %s %s", ticket, symbol, pos.get("lots"))
                closed.append(ticket)
                continue
            try:
                result = self.api.order_close(ticket)
            except (MetaTraderAPIError, ValueError) as e:  # ValueError: an odd ticket refused by the SDK
                # closes are not de-duplicated by the API: never resend blindly
                uncertain = bool(getattr(e, "may_have_executed", False))
                log.error("close #%s %s failed%s: %s", ticket, symbol, " (MAY HAVE EXECUTED)" if uncertain else "", e)
                failed.append({"ticket": ticket, "error": "uncertain" if uncertain else "not sent"})
                continue
            if is_filled(result):
                log.info("closed #%s %s", ticket, symbol)
                closed.append(ticket)
            else:
                reason = describe_retcode(result.get("state"))
                log.error("close #%s %s refused by the broker: %s", ticket, symbol, reason)
                failed.append({"ticket": ticket, "error": reason})
        status = "dry_run" if self.cfg.dry_run else "closed"
        if failed:
            return 502, {"status": "partial" if closed else "error", "closed": closed, "failed": failed}
        return 200, {"status": status, "closed": closed}


# -- HTTP server ------------------------------------------------------------------------------


class Handler(BaseHTTPRequestHandler):
    server_version = "tradingview-bridge"
    sys_version = ""
    timeout = 10  # seconds per socket read
    deadline = 15  # seconds to deliver the whole request: a slow or stalled client cannot hold a slot longer

    def setup(self) -> None:
        super().setup()
        self._deadline = threading.Timer(self.deadline, self._cut)
        self._deadline.daemon = True
        self._deadline.start()

    def _cut(self) -> None:
        try:
            self.connection.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass

    def finish(self) -> None:
        self._deadline.cancel()
        try:
            super().finish()
        except OSError:
            pass  # the client went away
    bridge: Bridge  # set by make_server()

    def do_GET(self) -> None:
        if self.path == "/health":
            self.reply(200, {"ok": True})
        else:
            self.reply(404, {"status": "not_found"})

    def do_POST(self) -> None:
        cfg = self.bridge.cfg
        if self.path.split("?", 1)[0] != cfg.path:
            return self.reply(404, {"status": "not_found"})
        length_header = self.headers.get("Content-Length")
        if length_header is None:
            return self.reply(411, {"status": "error", "error": "Content-Length required"})
        try:
            length = int(length_header)
        except ValueError:
            length = -1
        if length < 0:
            return self.reply(400, {"status": "error", "error": "bad Content-Length"})
        if length > cfg.max_body_bytes:
            return self.reply(413, {"status": "error", "error": "body too large"})
        try:
            body = self.rfile.read(length)
        except OSError:
            return  # client timed out or went away
        if len(body) != length:
            return self.reply(400, {"status": "error", "error": "incomplete body"})
        self._deadline.cancel()  # the request is in; the trade itself may take longer
        try:
            status, answer = self.bridge.handle(body, client=self.client_address[0])
        except Exception:  # never leak details; the body is not logged (it holds the secret)
            log.exception("unexpected error")
            status, answer = 500, {"status": "error", "error": "internal error"}
        self.reply(status, answer)

    def reply(self, status: int, answer: Dict[str, Any]) -> None:
        data = json.dumps(answer).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def log_message(self, format: str, *args: Any) -> None:
        log.debug("%s %s", self.client_address[0], format % args)


class Server(ThreadingHTTPServer):
    """One thread per connection, at most ``max_connections`` at a time; more are dropped at once."""

    daemon_threads = True

    def __init__(self, address: Tuple[str, int], handler: type, max_connections: int = 32) -> None:
        super().__init__(address, handler)
        self._slots = threading.BoundedSemaphore(max_connections)

    def process_request(self, request: Any, client_address: Any) -> None:
        if not self._slots.acquire(blocking=False):
            self.shutdown_request(request)
            return
        super().process_request(request, client_address)

    def process_request_thread(self, request: Any, client_address: Any) -> None:
        try:
            super().process_request_thread(request, client_address)
        finally:
            self._slots.release()


def make_server(bridge: Bridge, host: str, port: int, max_connections: int = 32) -> Server:
    handler = type("BoundHandler", (Handler,), {"bridge": bridge})
    return Server((host, port), handler, max_connections)


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    try:
        cfg = Config.from_env()
    except ValueError as e:
        raise SystemExit(f"config error: {e}") from None
    key = os.environ.get("MTAPI_KEY", "").strip()
    account = os.environ.get("MTAPI_ID", "").strip()
    api = None
    if key and account:
        base_url = os.environ.get("MTAPI_BASE_URL", "https://api.metatraderapi.net")
        try:
            api = MetaTraderAPI(key, account, base_url=base_url)
        except ValueError as e:
            raise SystemExit(f"config error: {e}") from None
    elif not cfg.dry_run:
        raise SystemExit("set MTAPI_KEY and MTAPI_ID (or DRY_RUN=true)")
    host, port = os.environ.get("HOST", "0.0.0.0"), int(os.environ.get("PORT", "8080"))
    server = make_server(Bridge(api, cfg), host, port)
    log.info("listening on %s:%s%s%s", host, port, cfg.path,
             "  (DRY RUN: no orders are sent)" if cfg.dry_run else "")  # fmt: skip
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()

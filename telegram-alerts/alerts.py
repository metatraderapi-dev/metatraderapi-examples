"""Telegram alerts: post fills, closes and margin-level warnings of an MT4/MT5 account to a Telegram chat.

* Fills and closes come from the account's WebSocket stream (``TRADE`` frames: one per executed deal,
  ``entry`` IN = opened, OUT = closed, INOUT = reversed).
* The margin level is read with ``account_summary()`` every ``MARGIN_POLL_SECONDS``. A warning is sent
  when it falls below ``MARGIN_WARN_LEVEL`` (and again below ``MARGIN_CRITICAL_LEVEL``); the alert is
  re-armed once the level is back above the threshold plus ``MARGIN_REARM_GAP``.
* Telegram is called with plain HTTPS (``requests``, already a dependency of the SDK): the Bot API
  method ``sendMessage``. A ``429`` from Telegram is retried after its ``retry_after``.

Run ``python alerts.py`` with the variables from ``.env.example`` set.
"""

from __future__ import annotations

import asyncio
import logging
import os
import time
from dataclasses import dataclass
from typing import Any, Callable, Dict, Optional, Set

import requests

from metatraderapi import (
    DEFAULT_BASE_URL,
    FrameType,
    MetaTraderAPI,
    MetaTraderAPIError,
    Stream,
    StreamClosed,
    StreamRejected,
)

log = logging.getLogger("alerts")


# -- Telegram -------------------------------------------------------------------------------------


class TelegramError(Exception):
    pass


class Telegram:
    """Minimal Bot API client. The token is part of the URL path, so it is never logged here."""

    def __init__(
        self,
        token: str,
        chat_id: str,
        *,
        base_url: str = "https://api.telegram.org",
        timeout: float = 15.0,
        max_attempts: int = 3,
        sleep: Callable[[float], None] = time.sleep,
        session: Optional[requests.Session] = None,
    ) -> None:
        self._url = f"{base_url.rstrip('/')}/bot{token}/sendMessage"
        self.chat_id = chat_id
        self.timeout = timeout
        self.max_attempts = max_attempts
        self.sleep = sleep
        self.session = session or requests.Session()

    def __repr__(self) -> str:
        return f"Telegram(chat_id={self.chat_id!r}, token=<redacted>)"

    def send(self, text: str) -> None:
        payload = {"chat_id": self.chat_id, "text": text[:4096], "disable_web_page_preview": True}
        for attempt in range(1, self.max_attempts + 1):
            try:
                r = self.session.post(self._url, json=payload, timeout=self.timeout)
            except requests.RequestException as e:
                # the message may or may not have arrived; for alerts a rare duplicate beats a lost one
                if attempt == self.max_attempts:
                    raise TelegramError(f"Telegram unreachable: {type(e).__name__}") from None
                self.sleep(2 ** (attempt - 1))
                continue
            try:
                body = r.json()
            except ValueError:
                body = {}
            if r.status_code == 200 and body.get("ok"):
                return
            if r.status_code == 429 and attempt < self.max_attempts:
                wait = (body.get("parameters") or {}).get("retry_after", 1)
                self.sleep(min(float(wait), 60.0))
                continue
            if r.status_code >= 500 and attempt < self.max_attempts:
                self.sleep(2 ** (attempt - 1))
                continue
            raise TelegramError(f"Telegram answered {r.status_code}: {body.get('description', '')}")


# -- message formatting -----------------------------------------------------------------------------


def fmt_money(value: Any, currency: str) -> str:
    v = float(value or 0)
    return f"{v:+,.2f} {currency}".strip()


def deal_side(data: Dict[str, Any]) -> str:
    side = str(data.get("type") or "").upper()
    for prefix in ("DEAL_TYPE_", "ORDER_TYPE_"):
        if side.startswith(prefix):
            side = side[len(prefix):]
    return side


def format_trade(data: Dict[str, Any], label: str, currency: str) -> Optional[str]:
    """One TRADE frame -> message text; None for deals that are not fills or closes."""
    entry = str(data.get("entry") or "").upper()
    side = deal_side(data)
    if side not in ("BUY", "SELL"):
        return None  # balance, credit and other non-trade deals
    volume = data.get("volume")
    head = f"{data.get('symbol')} {side} {volume} @ {data.get('price')}"
    position = data.get("position") or data.get("ticket")
    if entry == "IN":
        return f"[{label}] Opened {head}\nposition #{position}"
    if entry in ("OUT", "OUT_BY"):
        result = float(data.get("profit") or 0) + float(data.get("swap") or 0) + float(data.get("commission") or 0)
        result += float(data.get("fee") or 0)
        # the closing deal has the opposite side of the position it closes (a SELL deal closes a buy)
        what = f"{data.get('symbol')} {volume} @ {data.get('price')} (closing deal {side})"
        return f"[{label}] Closed {what}\nposition #{position}, result {fmt_money(result, currency)}"
    if entry == "INOUT":
        return f"[{label}] Reversed {head}\nposition #{position}, result {fmt_money(data.get('profit'), currency)}"
    return None


# -- margin monitor ---------------------------------------------------------------------------------


@dataclass
class MarginMonitor:
    """Edge-triggered margin-level alerts with hysteresis. Levels are in percent (equity / margin x 100)."""

    warn_level: float = 200.0
    critical_level: float = 120.0
    rearm_gap: float = 20.0
    _armed_warn: bool = True
    _armed_critical: bool = True

    def check(self, summary: Dict[str, Any], label: str) -> Optional[str]:
        margin = float(summary.get("margin") or 0)
        level = float(summary.get("marginLevel") or 0)
        currency = summary.get("currency") or ""
        if margin <= 0:  # no open positions: margin level is not defined
            self._armed_warn = self._armed_critical = True
            return None
        if level >= self.warn_level + self.rearm_gap:
            self._armed_warn = True
        if level >= self.critical_level + self.rearm_gap:
            self._armed_critical = True
        details = (f"equity {float(summary.get('equity') or 0):,.2f} {currency}, "
                   f"margin {margin:,.2f}, free margin {float(summary.get('freeMargin') or 0):,.2f}")  # fmt: skip
        if level < self.critical_level and self._armed_critical:
            self._armed_critical = self._armed_warn = False
            return f"[{label}] CRITICAL: margin level {level:.0f}% (below {self.critical_level:.0f}%)\n{details}"
        if level < self.warn_level and self._armed_warn:
            self._armed_warn = False
            return f"[{label}] Warning: margin level {level:.0f}% (below {self.warn_level:.0f}%)\n{details}"
        return None


# -- the app -----------------------------------------------------------------------------------------


class Alerts:
    def __init__(
        self,
        api: MetaTraderAPI,
        telegram: Telegram,
        account_id: str,
        stream_factory: Callable[[], Stream],
        *,
        label: str = "",
        margin: Optional[MarginMonitor] = None,
        margin_poll_seconds: float = 30.0,
    ) -> None:
        self.api = api
        self.telegram = telegram
        self.account_id = account_id
        self.stream_factory = stream_factory
        self.label = label or account_id[:8]
        self.margin = margin or MarginMonitor()
        self.margin_poll_seconds = margin_poll_seconds
        self.currency = ""
        self._seen_deals: Set[Any] = set()

    async def notify(self, text: str) -> None:
        try:
            await asyncio.to_thread(self.telegram.send, text)
        except TelegramError as e:
            log.error("could not post to Telegram: %s", e)

    async def handle_trade(self, data: Dict[str, Any]) -> None:
        deal = data.get("deal")
        if deal is not None:
            if deal in self._seen_deals:
                return
            self._seen_deals.add(deal)
        text = format_trade(data, self.label, self.currency)
        if text:
            await self.notify(text)

    async def check_margin(self) -> None:
        try:
            summary = await asyncio.to_thread(self.api.account_summary, account_id=self.account_id)
        except MetaTraderAPIError as e:
            log.warning("account summary failed: %s", e)
            return
        self.currency = summary.get("currency") or self.currency
        text = self.margin.check(summary, self.label)
        if text:
            await self.notify(text)

    async def _margin_loop(self) -> None:
        while True:
            await self.check_margin()
            await asyncio.sleep(self.margin_poll_seconds)

    async def run(self) -> None:
        await self.check_margin()  # also learns the account currency
        poller = asyncio.create_task(self._margin_loop())
        try:
            while True:
                try:
                    async with self.stream_factory() as stream:
                        async for frame in stream:
                            if frame.type == FrameType.TRADE and isinstance(frame.data, dict):
                                await self.handle_trade(frame.data)
                except StreamRejected as e:
                    await self.notify(f"[{self.label}] Alerts stopped: stream refused ({e.reason})")
                    raise
                except StreamClosed as e:
                    log.warning("stream ended (%s); opening a new one in 5 s", e)
                    await asyncio.sleep(5)
        finally:
            poller.cancel()


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    env = os.environ
    key = env["MTAPI_KEY"].strip()
    account = env["MTAPI_ID"].strip()
    base_url = env.get("MTAPI_BASE_URL", DEFAULT_BASE_URL)
    telegram = Telegram(env["TELEGRAM_BOT_TOKEN"].strip(), env["TELEGRAM_CHAT_ID"].strip())
    margin = MarginMonitor(
        warn_level=float(env.get("MARGIN_WARN_LEVEL", "200")),
        critical_level=float(env.get("MARGIN_CRITICAL_LEVEL", "120")),
        rearm_gap=float(env.get("MARGIN_REARM_GAP", "20")),
    )
    app = Alerts(
        MetaTraderAPI(key, base_url=base_url),
        telegram,
        account,
        lambda: Stream(key, account, base_url=base_url, max_reconnect_attempts=0),
        label=env.get("ACCOUNT_LABEL", ""),
        margin=margin,
        margin_poll_seconds=float(env.get("MARGIN_POLL_SECONDS", "30")),
    )
    try:
        asyncio.run(app.run())
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()

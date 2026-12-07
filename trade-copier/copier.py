"""Trade copier: mirror the market positions of one master account onto one or more follower accounts.

How it works
------------
* The master account's WebSocket stream is the trigger: every POSITIONS or TRADE frame (and the
  snapshot after every reconnect) schedules a sync. A timer syncs every ``resync_seconds`` as well, so
  a missed frame or an MT4 account (no snapshot frames) is caught up.
* A sync compares REST state, never frame payloads: the master's ``opened_orders()`` against each
  follower's ``opened_orders()``. Follower positions opened by the copier carry the copier's
  ``expert_id`` and the comment ``cp:<master ticket>``, so the copier finds them again after a restart,
  a reconnect or a timed-out request. The master-ticket -> follower-ticket links are also kept in a
  small JSON state file, for brokers that drop order comments.
* Never double-open: a follower position is only opened when the follower has no position for that
  master ticket. When ``order_send`` fails with an error that means "may have executed" (``Timeout``,
  ``ServerError`` 500, ``TransportTimeout``, ``UnexpectedResponse``: ``may_have_executed`` is True), the
  copier does NOT resend. It marks the master ticket as uncertain, re-reads the follower's open
  positions on the next syncs and only sends again, with a NEW ``clientOrderId``, when the order has
  still not appeared after ``uncertain_grace_seconds``.
* Closes and partial closes follow the master. Close calls are not de-duplicated by the API, so every
  close is decided from a fresh ``opened_orders()`` read.

Run ``python copier.py`` with the variables from ``.env.example`` set.
"""

from __future__ import annotations

import asyncio
import json
import logging
import math
import os
import re
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Set

from metatraderapi import (
    FrameType,
    MetaTraderAPI,
    MetaTraderAPIError,
    Operation,
    Stream,
    StreamClosed,
    StreamRejected,
    describe_retcode,
    is_filled,
)

log = logging.getLogger("copier")

BUY, SELL = 0, 1
TAG_RE = re.compile(r"cp:(\d+)")


# -- configuration ------------------------------------------------------------------------


@dataclass
class Config:
    master_id: str
    follower_ids: List[str]
    multiplier: float = 1.0
    master_suffix: str = ""
    follower_suffix: str = ""
    symbol_map: Dict[str, str] = field(default_factory=dict)
    expert_id: int = 7700
    copy_existing: bool = False
    copy_sl_tp: bool = True
    resync_seconds: float = 30.0
    uncertain_grace_seconds: float = 15.0
    max_open_failures: int = 3
    state_file: str = "copier_state.json"

    @classmethod
    def from_env(cls, env: Optional[Dict[str, str]] = None) -> "Config":
        env = dict(os.environ if env is None else env)
        followers = [f.strip() for f in env.get("FOLLOWER_IDS", "").split(",") if f.strip()]
        if not env.get("MASTER_ID") or not followers:
            raise SystemExit("set MASTER_ID and FOLLOWER_IDS (comma-separated)")
        return cls(
            master_id=env["MASTER_ID"].strip(),
            follower_ids=followers,
            multiplier=float(env.get("VOLUME_MULTIPLIER", "1.0")),
            master_suffix=env.get("MASTER_SUFFIX", ""),
            follower_suffix=env.get("FOLLOWER_SUFFIX", ""),
            symbol_map=parse_symbol_map(env.get("SYMBOL_MAP", "")),
            expert_id=int(env.get("COPIER_EXPERT_ID", "7700")),
            copy_existing=env.get("COPY_EXISTING", "false").lower() in ("1", "true", "yes"),
            copy_sl_tp=env.get("COPY_SL_TP", "true").lower() in ("1", "true", "yes"),
            resync_seconds=float(env.get("RESYNC_SECONDS", "30")),
            state_file=env.get("STATE_FILE", "copier_state.json"),
        )


def parse_symbol_map(text: str) -> Dict[str, str]:
    """``"XAUUSD.m=GOLD,US30.m=DJ30"`` -> ``{"XAUUSD.m": "GOLD", "US30.m": "DJ30"}``."""
    result: Dict[str, str] = {}
    for pair in text.split(","):
        if "=" in pair:
            src, dst = pair.split("=", 1)
            if src.strip() and dst.strip():
                result[src.strip()] = dst.strip()
    return result


def map_symbol(symbol: str, cfg: Config) -> str:
    """Master symbol -> follower symbol: explicit map first, else swap the suffix."""
    if symbol in cfg.symbol_map:
        return cfg.symbol_map[symbol]
    base = symbol
    if cfg.master_suffix and base.endswith(cfg.master_suffix):
        base = base[: -len(cfg.master_suffix)]
    return base + cfg.follower_suffix


def scale_volume(lots: float, multiplier: float, step: float, min_lots: float, max_lots: float) -> float:
    """Scale and round DOWN to the volume step (never more risk than asked); 0.0 = below the minimum."""
    raw = lots * multiplier
    if step <= 0:
        step = 0.01
    steps = math.floor(raw / step + 1e-9)
    volume = round(steps * step, 8)
    if volume < min_lots - 1e-9:
        return 0.0
    if max_lots > 0:
        volume = min(volume, max_lots)
    return volume


def is_position(order: Dict[str, Any]) -> bool:
    return order.get("orderType") in (BUY, SELL)


def master_ticket_of(order: Dict[str, Any]) -> Optional[int]:
    match = TAG_RE.search(str(order.get("comment") or ""))
    return int(match.group(1)) if match else None


def nonzero(value: Any) -> Optional[float]:
    return float(value) if value else None


# -- persistent state -----------------------------------------------------------------------


class State:
    """``{"initialized": bool, "ignored": [master tickets], "links": {follower: {master ticket: link}}}``.

    A link: ``ticket`` (follower ticket once known), ``attempt`` (clientOrderId counter),
    ``uncertain_since`` (unix time of a "may have executed" error), ``failures``, ``skipped``,
    ``last_sl_tp`` (last SL/TP sent, so a refused modify is not repeated forever).
    """

    def __init__(self, path: Optional[str]) -> None:
        self.path = Path(path) if path else None
        self.data: Dict[str, Any] = {"initialized": False, "ignored": [], "links": {}}
        if self.path and self.path.exists():
            self.data.update(json.loads(self.path.read_text()))

    @property
    def ignored(self) -> Set[int]:
        return set(self.data["ignored"])

    def links(self, follower: str) -> Dict[str, Dict[str, Any]]:
        return self.data["links"].setdefault(follower, {})

    def save(self) -> None:
        if self.path:
            tmp = self.path.with_suffix(".tmp")
            tmp.write_text(json.dumps(self.data, indent=1, sort_keys=True))
            tmp.replace(self.path)


# -- the copier -----------------------------------------------------------------------------


class Copier:
    def __init__(
        self,
        api: MetaTraderAPI,
        cfg: Config,
        stream_factory: Optional[Callable[[], Stream]] = None,
        clock: Callable[[], float] = time.time,
    ) -> None:
        self.api = api
        self.cfg = cfg
        self.stream_factory = stream_factory
        self.clock = clock
        self.state = State(cfg.state_file)
        self._symbols: Dict[str, Set[str]] = {}
        self._params: Dict[tuple, Dict[str, float]] = {}
        self._warned: Set[tuple] = set()
        self._dirty: Optional[asyncio.Event] = None

    # -- symbols and volumes --------------------------------------------------------------

    def follower_symbol(self, follower: str, master_symbol: str) -> Optional[str]:
        if follower not in self._symbols:
            self._symbols[follower] = set(self.api.symbol_list(account_id=follower))
        symbol = map_symbol(master_symbol, self.cfg)
        if symbol in self._symbols[follower]:
            return symbol
        self._warn_once((follower, master_symbol), "%s: no symbol %r for master symbol %r, not copied "
                        "(set SYMBOL_MAP or the suffixes)", follower, symbol, master_symbol)  # fmt: skip
        return None

    def volume_limits(self, follower: str, symbol: str) -> Dict[str, float]:
        key = (follower, symbol)
        if key not in self._params:
            group = self.api.symbol_params(symbol, account_id=follower).get("symbolGroup") or {}
            # volumes in symbol_params are lots x 10000
            self._params[key] = {
                "step": (group.get("volumeStep") or 100) / 10000,
                "min": (group.get("minVolume") or 100) / 10000,
                "max": (group.get("maxVolume") or 0) / 10000,
            }
        return self._params[key]

    def target_lots(self, follower: str, symbol: str, master_lots: float) -> float:
        lim = self.volume_limits(follower, symbol)
        return scale_volume(master_lots, self.cfg.multiplier, lim["step"], lim["min"], lim["max"])

    def _warn_once(self, key: tuple, msg: str, *args: Any) -> None:
        if key not in self._warned:
            self._warned.add(key)
            log.warning(msg, *args)

    # -- one sync pass -----------------------------------------------------------------------

    def sync_once(self) -> None:
        """Read the master once, then bring every follower in line. Blocking (REST)."""
        master = {o["ticket"]: o for o in self.api.opened_orders(account_id=self.cfg.master_id) if is_position(o)}
        if not self.state.data["initialized"]:
            if not self.cfg.copy_existing:
                self.state.data["ignored"] = sorted(master)
                if master:
                    log.info("ignoring %d master positions that were open before the first start", len(master))
            self.state.data["initialized"] = True
        else:
            # forget ignored tickets that are closed
            self.state.data["ignored"] = sorted(t for t in self.state.ignored if t in master)
        for follower in self.cfg.follower_ids:
            try:
                self.sync_follower(follower, master)
            except MetaTraderAPIError as e:
                log.error("%s: sync failed: %s", follower, e)
        self.state.save()

    def sync_follower(self, follower: str, master: Dict[int, Dict[str, Any]]) -> None:
        links = self.state.links(follower)
        by_follower_ticket = {link["ticket"]: int(mt) for mt, link in links.items() if link.get("ticket")}
        mine: Dict[int, Dict[str, Any]] = {}
        for order in self.api.opened_orders(account_id=follower):
            if not is_position(order) or order.get("expertId") != self.cfg.expert_id:
                continue
            mt = master_ticket_of(order) or by_follower_ticket.get(order["ticket"])
            if mt is not None:
                mine[mt] = order
        ignored = self.state.ignored
        now = self.clock()

        # what the follower has: remember it
        for mt, order in mine.items():
            link = links.setdefault(str(mt), {"attempt": 0})
            if link.get("ticket") != order["ticket"] or link.get("uncertain_since"):
                log.info("%s: master #%s -> follower #%s", follower, mt, order["ticket"])
            link.update(ticket=order["ticket"], uncertain_since=None)

        # open what is missing
        for mt, morder in master.items():
            if mt in ignored or mt in mine:
                continue
            link = links.get(str(mt))
            if link:
                if link.get("ticket"):
                    continue  # it was open and is gone (stop-out, manual close): never re-open
                if link.get("skipped"):
                    continue
                since = link.get("uncertain_since")
                if since and now - since < self.cfg.uncertain_grace_seconds:
                    continue  # may still have executed: wait before sending again
            self.open_copy(follower, mt, morder, links)

        # close / reduce / modify what the follower has
        for mt, order in mine.items():
            morder = master.get(mt)
            if morder is None:
                self.close_copy(follower, mt, order, None)
                continue
            target = self.target_lots(follower, order["symbol"], float(morder["lots"]))
            step = self.volume_limits(follower, order["symbol"])["step"]
            have = float(order["lots"])
            if target == 0.0:
                self.close_copy(follower, mt, order, None)
            elif have - target >= step - 1e-9:
                self.close_copy(follower, mt, order, round(have - target, 8))
            elif self.cfg.copy_sl_tp:
                self.sync_sl_tp(follower, mt, order, morder, links[str(mt)])

        # drop links whose master and follower positions are both gone
        for mt in [mt for mt, link in links.items() if int(mt) not in master and int(mt) not in mine]:
            del links[mt]

    # -- trade actions -------------------------------------------------------------------------

    def open_copy(self, follower: str, mt: int, morder: Dict[str, Any], links: Dict[str, Dict[str, Any]]) -> None:
        symbol = self.follower_symbol(follower, morder["symbol"])
        if symbol is None:
            return
        lots = self.target_lots(follower, symbol, float(morder["lots"]))
        if lots <= 0:
            self._warn_once((follower, mt, "vol"), "%s: master #%s %.2f lots x %s is below the minimum volume, "
                            "not copied", follower, mt, morder["lots"], self.cfg.multiplier)  # fmt: skip
            return
        link = links.setdefault(str(mt), {"attempt": 0})
        attempt = int(link.get("attempt", 0)) + 1
        # a new id per attempt: the API answers a reused id with the stored first result
        client_order_id = f"cp-{follower[:8]}-{mt}-{attempt}"
        side = Operation.BUY if morder["orderType"] == BUY else Operation.SELL
        link["attempt"] = attempt
        try:
            order = self.api.order_send(
                symbol,
                side,
                lots,
                stoploss=nonzero(morder.get("stopLoss")) if self.cfg.copy_sl_tp else None,
                takeprofit=nonzero(morder.get("takeProfit")) if self.cfg.copy_sl_tp else None,
                expert_id=self.cfg.expert_id,
                comment=f"cp:{mt}",
                client_order_id=client_order_id,
                account_id=follower,
            )
        except MetaTraderAPIError as e:
            if getattr(e, "may_have_executed", False):
                link["uncertain_since"] = self.clock()
                log.warning("%s: open of master #%s may have executed (%s); checking open positions "
                            "before any retry", follower, mt, e)  # fmt: skip
            else:
                # proven not executed (4xx, or "not sent" errors after the SDK's own retries)
                link["failures"] = int(link.get("failures", 0)) + 1
                log.error("%s: open of master #%s failed: %s", follower, mt, e)
                self._maybe_skip(follower, mt, link)
            return
        if is_filled(order):
            link.update(ticket=order["ticket"], uncertain_since=None)
            log.info("%s: copied master #%s: %s %s %.2f -> #%s", follower, mt, side.value, symbol, lots,
                     order["ticket"])  # fmt: skip
        else:
            link["failures"] = int(link.get("failures", 0)) + 1
            log.error("%s: broker refused copy of master #%s: %s %s", follower, mt, order.get("state"),
                      describe_retcode(order.get("state")))  # fmt: skip
            self._maybe_skip(follower, mt, link)

    def _maybe_skip(self, follower: str, mt: int, link: Dict[str, Any]) -> None:
        if link.get("failures", 0) >= self.cfg.max_open_failures:
            link["skipped"] = True
            log.error("%s: giving up on master #%s after %d failures", follower, mt, link["failures"])

    def close_copy(self, follower: str, mt: int, order: Dict[str, Any], lots: Optional[float]) -> None:
        what = "close" if lots is None else f"partial close {lots:.2f} of"
        try:
            result = self.api.order_close(order["ticket"], lots=lots, account_id=follower)
        except MetaTraderAPIError as e:
            # Not de-duplicated by the API: the next sync re-reads opened_orders() and decides again.
            log.warning("%s: %s #%s (master #%s) failed: %s", follower, what, order["ticket"], mt, e)
            return
        if is_filled(result):
            log.info("%s: %s #%s (master #%s)", follower, what, order["ticket"], mt)
        else:
            log.error("%s: broker refused %s #%s: %s %s", follower, what, order["ticket"], result.get("state"),
                      describe_retcode(result.get("state")))  # fmt: skip

    def sync_sl_tp(self, follower: str, mt: int, order: Dict[str, Any], morder: Dict[str, Any],
                   link: Dict[str, Any]) -> None:  # fmt: skip
        want = [float(morder.get("stopLoss") or 0), float(morder.get("takeProfit") or 0)]
        have = [float(order.get("stopLoss") or 0), float(order.get("takeProfit") or 0)]
        point = 10 ** -int(order.get("digits") or 5)
        if all(abs(w - h) < point / 2 for w, h in zip(want, have)) or link.get("last_sl_tp") == want:
            return
        link["last_sl_tp"] = want
        try:
            result = self.api.order_modify(order["ticket"], stoploss=want[0], takeprofit=want[1], account_id=follower)
        except MetaTraderAPIError as e:
            log.warning("%s: SL/TP update of #%s failed: %s", follower, order["ticket"], e)
            link.pop("last_sl_tp", None)
            return
        if not is_filled(result):
            log.warning("%s: broker refused SL/TP update of #%s: %s", follower, order["ticket"],
                        describe_retcode(result.get("state")))  # fmt: skip

    # -- event loop ------------------------------------------------------------------------------

    def sync_soon(self) -> None:
        if self._dirty is not None:
            self._dirty.set()

    async def _sync_worker(self) -> None:
        assert self._dirty is not None
        while True:
            try:
                await asyncio.wait_for(self._dirty.wait(), timeout=self.cfg.resync_seconds)
            except asyncio.TimeoutError:
                pass
            self._dirty.clear()
            try:
                await asyncio.to_thread(self.sync_once)
            except MetaTraderAPIError as e:
                log.error("sync failed: %s", e)

    async def run(self) -> None:
        """Stream the master, sync on every change. Runs until cancelled or the key is refused."""
        assert self.stream_factory is not None
        self._dirty = asyncio.Event()
        self._dirty.set()
        worker = asyncio.create_task(self._sync_worker())
        try:
            while True:
                stream = self.stream_factory()
                try:
                    async with stream:
                        async for frame in stream:
                            if frame.type in (FrameType.POSITIONS, FrameType.TRADE):
                                self.sync_soon()
                            elif frame.type == FrameType.HEARTBEAT and stream.heartbeat_state != "connected":
                                log.info("stream link: %s", stream.heartbeat_state)
                except StreamRejected:
                    raise  # bad key, account scope, stream limit: retrying will not help
                except StreamClosed as e:
                    log.warning("stream ended (%s); opening a new one in 5 s", e)
                    await asyncio.sleep(5)
                self.sync_soon()
        finally:
            worker.cancel()


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    cfg = Config.from_env()
    key = os.environ["MTAPI_KEY"].strip()
    base_url = os.environ.get("MTAPI_BASE_URL", "https://api.metatraderapi.net")
    api = MetaTraderAPI(key, base_url=base_url)

    def on_state(state: str) -> None:
        if state == "connected":
            copier.sync_soon()  # catch up after every (re)connect, also on MT4 (no snapshot frames)

    def make_stream() -> Stream:
        return Stream(key, cfg.master_id, base_url=base_url, max_reconnect_attempts=0, on_state_change=on_state)

    copier = Copier(api, cfg, make_stream)
    try:
        asyncio.run(copier.run())
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()

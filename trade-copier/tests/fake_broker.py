"""A stateful fake broker on top of the SDK's MockAPI.

MockAPI answers every account with the same canned data. The examples need two accounts that behave
differently (a master and a follower), so this subclass keeps open positions and closed trades per
account and lets a test inject faults, e.g. "OrderSend answers 503 TIMEOUT, but the order was executed".
"""

import threading
from collections import defaultdict, deque
from dataclasses import dataclass
from typing import Any, Deque, Dict, List, Optional

from .mock_server import ACCOUNT, OTHER_ACCOUNT, MockAPI, Reply, Request, _classic_auth, _default

MASTER = ACCOUNT
FOLLOWER = OTHER_ACCOUNT


@dataclass
class Fault:
    reply: Reply
    execute: bool  # apply the trade anyway (the "may have executed" case)


class FakeBroker(MockAPI):
    def __init__(self) -> None:
        super().__init__()
        self.state_lock = threading.RLock()
        self.positions: Dict[str, List[Dict[str, Any]]] = {MASTER: [], FOLLOWER: []}
        self.history: Dict[str, List[Dict[str, Any]]] = {MASTER: [], FOLLOWER: []}
        self.symbols: Dict[str, List[str]] = {
            MASTER: ["EURUSD.m", "GBPUSD.m", "XAUUSD.m"],
            FOLLOWER: ["EURUSD", "GBPUSD", "XAUUSD"],
        }
        self.summary: Dict[str, Dict[str, Any]] = {}
        self.faults: Dict[str, Deque[Fault]] = defaultdict(deque)
        self.strip_comments = False
        self._next_ticket = 1000

    # -- test helpers ---------------------------------------------------------------

    def open_position(
        self,
        account: str,
        symbol: str,
        order_type: int,
        lots: float,
        sl: float = 0.0,
        tp: float = 0.0,
        comment: str = "",
        expert_id: int = 0,
        price: float = 1.1,
    ) -> int:
        with self.state_lock:
            self._next_ticket += 1
            ticket = self._next_ticket
            self.positions[account].append(
                {
                    "ticket": ticket,
                    "symbol": symbol,
                    "orderType": order_type,
                    "lots": lots,
                    "volume": int(round(lots * 10000)),
                    "openPrice": price,
                    "stopLoss": sl,
                    "takeProfit": tp,
                    "expertId": expert_id,
                    "comment": "" if self.strip_comments else comment,
                    "state": 10009,
                    "openTime": "2026-10-12T09:15:02Z",
                    "digits": 5,
                }
            )
            return ticket

    def close_position(self, account: str, ticket: int, lots: Optional[float] = None) -> Optional[Dict[str, Any]]:
        with self.state_lock:
            for pos in self.positions[account]:
                if pos["ticket"] == ticket:
                    if lots is not None and lots < pos["lots"] - 1e-9:
                        pos["lots"] = round(pos["lots"] - lots, 8)
                        pos["volume"] = int(round(pos["lots"] * 10000))
                    else:
                        self.positions[account].remove(pos)
                    return dict(pos)
            return None

    def modify_position(self, account: str, ticket: int, sl: Optional[float], tp: Optional[float]) -> None:
        with self.state_lock:
            for pos in self.positions[account]:
                if pos["ticket"] == ticket:
                    if sl is not None:
                        pos["stopLoss"] = sl
                    if tp is not None:
                        pos["takeProfit"] = tp

    def fault(self, path: str, status: int = 503, body: Any = None, execute: bool = False) -> None:
        """The next call of ``path`` answers ``status``/``body``; with ``execute`` the trade happens anyway."""
        with self.state_lock:
            self.faults[path].append(Fault(Reply(status, body if body is not None else {"error": "TIMEOUT"}), execute))

    def trade_calls(self, path: str, account: str) -> List[Request]:
        return [r for r in self.calls(path) if r.q("id") == account]

    # -- server -----------------------------------------------------------------------

    def _reply(self, req: Request) -> Reply:
        with self._lock:
            self.requests.append(req)
        denied = _classic_auth(req)
        if denied is not None:
            return denied
        account = req.q("id") or ""
        with self.state_lock:
            fault = self.faults[req.path].popleft() if self.faults.get(req.path) else None
            if fault is not None:
                if fault.execute:
                    self._apply(req, account)
                return fault.reply
            return self._apply(req, account) or _default(req)

    def _apply(self, req: Request, account: str) -> Optional[Reply]:
        p = req.path
        if p == "/OpenedOrders":
            return Reply(200, [dict(o) for o in self.positions.get(account, [])])
        if p == "/SymbolList" and account in self.symbols:
            return Reply(200, list(self.symbols[account]))
        if p == "/AccountSummary" and account in self.summary:
            return Reply(200, dict(self.summary[account]))
        if p in ("/OrderHistory", "/OrderHistoryPagination") and account in self.history:
            orders = self.history[account]
            if p == "/OrderHistoryPagination":
                per_page = int(req.q("ordersPerPage") or 100)
                page = int(req.q("pageNumber") or 1)
                chunk = orders[(page - 1) * per_page : page * per_page]
                more = page * per_page < len(orders)
                return Reply(200, {"orders": chunk, "internalDeals": [], "internalOrders": [], "action": 0,
                                   "partialResponse": more})  # fmt: skip
            return Reply(200, {"orders": list(orders), "internalDeals": [], "internalOrders": [], "action": 0,
                               "partialResponse": False})  # fmt: skip
        if p == "/OrderSend":
            op = req.q("operation")
            order_type = {"Buy": 0, "Sell": 1}.get(op or "")
            if order_type is None:
                return Reply(200, {"ticket": 0, "state": 10013})
            ticket = self.open_position(
                account,
                req.q("symbol") or "",
                order_type,
                float(req.q("volume") or 0),
                sl=float(req.q("stoploss") or 0),
                tp=float(req.q("takeprofit") or 0),
                comment=req.q("comment") or "",
                expert_id=int(req.q("expertId") or 0),
            )
            pos = next(o for o in self.positions[account] if o["ticket"] == ticket)
            return Reply(200, dict(pos))
        if p == "/OrderClose":
            lots = req.q("lots")
            closed = self.close_position(account, int(req.q("ticket") or 0), float(lots) if lots else None)
            if closed is None:
                return Reply(200, {"ticket": int(req.q("ticket") or 0), "state": 10013})
            return Reply(200, dict(closed, state=10009))
        if p == "/OrderModify":
            sl, tp = req.q("stoploss"), req.q("takeprofit")
            self.modify_position(account, int(req.q("ticket") or 0), float(sl) if sl else None,
                                 float(tp) if tp else None)  # fmt: skip
            return Reply(200, {"ticket": int(req.q("ticket") or 0), "state": 10009})
        return None

"""Trading journal: pull closed trades into SQLite and CSV, then print performance stats.

    python journal.py --days 90                     # MTAPI_KEY + MTAPI_ID from the environment
    python journal.py --since 2026-01-01 --csv trades.csv --starting-balance 10000

Running it again only adds trades that are not in the database yet (key: account id + ticket).
"""

from __future__ import annotations

import argparse
import csv
import math
import os
import sqlite3
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, Iterable, List, Optional, Sequence

from metatraderapi import DEFAULT_BASE_URL, MetaTraderAPI

BUY, SELL = 0, 1

COLUMNS = [
    "account_id", "ticket", "symbol", "side", "lots", "open_time", "close_time", "open_price",
    "close_price", "stop_loss", "take_profit", "profit", "swap", "commission", "net", "expert_id", "comment",
]  # fmt: skip

SCHEMA = """
CREATE TABLE IF NOT EXISTS trades (
    account_id  TEXT    NOT NULL,
    ticket      INTEGER NOT NULL,
    symbol      TEXT,
    side        TEXT,
    lots        REAL,
    open_time   TEXT,
    close_time  TEXT,
    open_price  REAL,
    close_price REAL,
    stop_loss   REAL,
    take_profit REAL,
    profit      REAL,
    swap        REAL,
    commission  REAL,
    net         REAL,
    expert_id   INTEGER,
    comment     TEXT,
    PRIMARY KEY (account_id, ticket)
);
CREATE INDEX IF NOT EXISTS trades_close_time ON trades (close_time);
"""


# -- fetch ------------------------------------------------------------------------------------


def fetch_closed_trades(
    api: MetaTraderAPI, account_id: str, since: datetime, until: datetime, per_page: int = 100, max_pages: int = 1000
) -> List[Dict[str, Any]]:
    """All closed buy/sell trades between ``since`` and ``until``, paged with /OrderHistoryPagination."""
    seen: Dict[int, Dict[str, Any]] = {}
    for page_number in range(1, max_pages + 1):
        page = api.order_history_pagination(since, until, per_page, page_number, account_id=account_id)
        new = 0
        for order in page.orders:
            if order.get("ticket") not in seen:
                seen[order["ticket"]] = order
                new += 1
        if not page.partial_response or not page.orders or new == 0:
            break
    return [o for o in seen.values() if o.get("orderType") in (BUY, SELL) and o.get("closeTime")]


def to_row(account_id: str, order: Dict[str, Any]) -> Dict[str, Any]:
    profit = float(order.get("profit") or 0)
    swap = float(order.get("swap") or 0)
    commission = float(order.get("commission") or 0)
    return {
        "account_id": account_id,
        "ticket": int(order["ticket"]),
        "symbol": order.get("symbol"),
        "side": "BUY" if order.get("orderType") == BUY else "SELL",
        "lots": order.get("lots"),
        "open_time": order.get("openTime"),
        "close_time": order.get("closeTime"),
        "open_price": order.get("openPrice"),
        "close_price": order.get("closePrice"),
        "stop_loss": order.get("stopLoss"),
        "take_profit": order.get("takeProfit"),
        "profit": profit,
        "swap": swap,
        "commission": commission,
        "net": round(profit + swap + commission, 10),
        "expert_id": order.get("expertId"),
        "comment": order.get("comment"),
    }


# -- store ------------------------------------------------------------------------------------


def open_db(path: str) -> sqlite3.Connection:
    db = sqlite3.connect(path)
    db.row_factory = sqlite3.Row
    db.executescript(SCHEMA)
    return db


def store(db: sqlite3.Connection, rows: Iterable[Dict[str, Any]]) -> int:
    """Insert new trades; returns how many were new."""
    before = db.total_changes
    db.executemany(
        f"INSERT OR IGNORE INTO trades ({', '.join(COLUMNS)}) VALUES ({', '.join(':' + c for c in COLUMNS)})",
        list(rows),
    )
    db.commit()
    return db.total_changes - before


def load(db: sqlite3.Connection, account_ids: Optional[Sequence[str]] = None) -> List[Dict[str, Any]]:
    sql = "SELECT * FROM trades"
    args: List[Any] = []
    if account_ids:
        sql += f" WHERE account_id IN ({', '.join('?' for _ in account_ids)})"
        args = list(account_ids)
    sql += " ORDER BY close_time, ticket"
    return [dict(r) for r in db.execute(sql, args)]


def export_csv(rows: Sequence[Dict[str, Any]], path: str) -> None:
    with open(path, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=COLUMNS)
        writer.writeheader()
        for row in rows:
            writer.writerow({c: row.get(c) for c in COLUMNS})


# -- stats ------------------------------------------------------------------------------------


@dataclass
class Stats:
    trades: int
    wins: int
    losses: int
    win_rate: float  # wins / trades
    gross_profit: float
    gross_loss: float  # negative or 0
    net: float
    profit_factor: float  # gross profit / |gross loss|; inf without losses
    expectancy: float  # average net result per trade
    avg_win: float
    avg_loss: float
    max_drawdown: float  # largest peak-to-trough fall of the closed-trade P/L curve (money, >= 0)
    max_drawdown_pct: Optional[float]  # relative to the peak balance, when a starting balance is given


def compute_stats(nets: Sequence[float], starting_balance: Optional[float] = None) -> Stats:
    """Stats over closed-trade net results, in close-time order."""
    wins = [n for n in nets if n > 0]
    losses = [n for n in nets if n < 0]
    gross_profit, gross_loss = sum(wins), sum(losses)
    if gross_loss < 0:
        profit_factor = gross_profit / -gross_loss
    else:
        profit_factor = math.inf if gross_profit > 0 else 0.0

    balance = starting_balance or 0.0
    peak = balance
    max_dd = 0.0
    max_dd_pct = 0.0
    for n in nets:
        balance += n
        peak = max(peak, balance)
        dd = peak - balance
        if dd > max_dd:
            max_dd = dd
        if starting_balance and peak > 0:
            max_dd_pct = max(max_dd_pct, dd / peak * 100)

    count = len(nets)
    return Stats(
        trades=count,
        wins=len(wins),
        losses=len(losses),
        win_rate=len(wins) / count if count else 0.0,
        gross_profit=gross_profit,
        gross_loss=gross_loss,
        net=gross_profit + gross_loss,
        profit_factor=profit_factor,
        expectancy=(gross_profit + gross_loss) / count if count else 0.0,
        avg_win=gross_profit / len(wins) if wins else 0.0,
        avg_loss=gross_loss / len(losses) if losses else 0.0,
        max_drawdown=max_dd,
        max_drawdown_pct=max_dd_pct if starting_balance else None,
    )


def format_stats(s: Stats, currency: str = "") -> str:
    cur = f" {currency}" if currency else ""
    pf = "inf (no losing trades)" if math.isinf(s.profit_factor) else f"{s.profit_factor:.2f}"
    dd = f"{s.max_drawdown:,.2f}{cur}"
    if s.max_drawdown_pct is not None:
        dd += f" ({s.max_drawdown_pct:.1f}%)"
    lines = [
        ("Trades", f"{s.trades} ({s.wins} won, {s.losses} lost)"),
        ("Win rate", f"{s.win_rate * 100:.1f}%"),
        ("Net result", f"{s.net:,.2f}{cur}"),
        ("Gross profit / loss", f"{s.gross_profit:,.2f} / {s.gross_loss:,.2f}{cur}"),
        ("Profit factor", pf),
        ("Expectancy per trade", f"{s.expectancy:,.2f}{cur}"),
        ("Average win / loss", f"{s.avg_win:,.2f} / {s.avg_loss:,.2f}{cur}"),
        ("Max drawdown", dd),
    ]
    width = max(len(k) for k, _ in lines)
    return "\n".join(f"{k.ljust(width)}  {v}" for k, v in lines)


# -- CLI --------------------------------------------------------------------------------------


def parse_args(argv: Optional[Sequence[str]] = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Pull closed trades into SQLite + CSV and print stats.")
    p.add_argument("--days", type=int, default=90, help="history window in days (default 90)")
    p.add_argument("--since", help="start date YYYY-MM-DD (overrides --days)")
    p.add_argument("--db", default="journal.db", help="SQLite file (default journal.db)")
    p.add_argument("--csv", default="trades.csv", help="CSV export path (default trades.csv; '' = none)")
    p.add_argument("--starting-balance", type=float, help="balance before the first trade, for drawdown %%")
    p.add_argument("--accounts", help="comma-separated account ids (default: MTAPI_ID)")
    return p.parse_args(argv)


def main(argv: Optional[Sequence[str]] = None) -> int:
    args = parse_args(argv)
    key = os.environ["MTAPI_KEY"].strip()
    accounts = [a.strip() for a in (args.accounts or os.environ.get("MTAPI_ID", "")).split(",") if a.strip()]
    if not accounts:
        raise SystemExit("set MTAPI_ID or pass --accounts")
    until = datetime.now(timezone.utc)
    if args.since:
        since = datetime.strptime(args.since, "%Y-%m-%d").replace(tzinfo=timezone.utc)
    else:
        since = until - timedelta(days=args.days)

    db = open_db(args.db)
    currency = ""
    with MetaTraderAPI(key, base_url=os.environ.get("MTAPI_BASE_URL", DEFAULT_BASE_URL)) as api:
        for account in accounts:
            orders = fetch_closed_trades(api, account, since, until)
            added = store(db, (to_row(account, o) for o in orders))
            print(f"{account}: {len(orders)} closed trades fetched, {added} new")
            currency = api.account_summary(account_id=account).get("currency") or currency

    rows = load(db, accounts)
    if args.csv:
        export_csv(rows, args.csv)
        print(f"{len(rows)} trades written to {args.csv}")
    print()
    print(format_stats(compute_stats([r["net"] for r in rows], args.starting_balance), currency))
    db.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

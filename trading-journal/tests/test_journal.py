import csv
import math

import pytest

import journal
from journal import compute_stats, export_csv, fetch_closed_trades, load, open_db, store, to_row
from metatraderapi import MetaTraderAPI

from .fake_broker import MASTER, FakeBroker
from .mock_server import API_KEY, CLOSED_ORDER, MockAPI


def trade(ticket, profit, swap=0.0, commission=0.0, order_type=0, close="2026-10-12T10:00:00Z"):
    return dict(CLOSED_ORDER, ticket=ticket, profit=profit, swap=swap, commission=commission,
                orderType=order_type, closeTime=close)


@pytest.fixture
def broker():
    server = FakeBroker()
    yield server
    server.close()


@pytest.fixture
def api(broker):
    client = MetaTraderAPI(API_KEY, base_url=broker.url, sleep=lambda s: None)
    yield client
    client.close()


# -- stats -------------------------------------------------------------------------------------


def test_stats_known_sequence():
    s = compute_stats([100, -50, 200, -100, -50, 100], starting_balance=1000)
    assert (s.trades, s.wins, s.losses) == (6, 3, 3)
    assert s.win_rate == 0.5
    assert s.gross_profit == 400 and s.gross_loss == -200 and s.net == 200
    assert s.profit_factor == 2.0
    assert s.expectancy == pytest.approx(200 / 6)
    assert s.avg_win == pytest.approx(400 / 3) and s.avg_loss == pytest.approx(-200 / 3)
    # balance 1100, 1050, 1250 (peak), 1150, 1100 (trough) -> 150 = 12%
    assert s.max_drawdown == 150
    assert s.max_drawdown_pct == pytest.approx(12.0)


def test_stats_edge_cases():
    empty = compute_stats([])
    assert empty.trades == 0 and empty.win_rate == 0 and empty.profit_factor == 0 and empty.max_drawdown == 0
    only_wins = compute_stats([5, 10])
    assert math.isinf(only_wins.profit_factor) and only_wins.max_drawdown == 0
    assert only_wins.max_drawdown_pct is None
    only_losses = compute_stats([-5, -10])
    assert only_losses.profit_factor == 0 and only_losses.max_drawdown == 15
    breakeven = compute_stats([0, 10, -10])
    assert (breakeven.wins, breakeven.losses) == (1, 1) and breakeven.win_rate == pytest.approx(1 / 3)


def test_net_includes_swap_and_commission():
    row = to_row("acc", trade(1, 10.0, swap=-1.5, commission=-0.7))
    assert row["net"] == pytest.approx(7.8) and row["side"] == "BUY"


def test_format_stats_prints_all_figures():
    text = journal.format_stats(compute_stats([10, -5], 100), "USD")
    for label in ("Win rate", "Profit factor", "Expectancy", "Max drawdown"):
        assert label in text
    assert "2.00" in text and "USD" in text


# -- fetch + store -----------------------------------------------------------------------------


def test_fetch_pages_and_filters(broker, api):
    broker.history[MASTER] = [trade(i, float(i)) for i in range(1, 251)] + [
        trade(999, 0.0, order_type=6),  # a balance operation, not a trade
    ]
    orders = fetch_closed_trades(api, MASTER, "2026-01-01", "2026-12-31", per_page=100)
    assert sorted(o["ticket"] for o in orders) == list(range(1, 251))
    pages = [r.q("pageNumber") for r in broker.calls("/OrderHistoryPagination")]
    assert pages == ["1", "2", "3"]


def test_fetch_stops_when_a_page_repeats():
    """Guard: a server that keeps answering partialResponse=true with the same page must not loop forever."""
    mock = MockAPI()  # its default answer is always partialResponse: true with one order
    try:
        with MetaTraderAPI(API_KEY, base_url=mock.url) as api:
            orders = fetch_closed_trades(api, MASTER, "2026-01-01", "2026-12-31")
        assert len(orders) == 1 and len(mock.calls("/OrderHistoryPagination")) == 2
    finally:
        mock.close()


def test_store_is_idempotent_and_csv(tmp_path):
    db = open_db(str(tmp_path / "j.db"))
    rows = [to_row("acc", trade(1, 5.0, close="2026-10-02T00:00:00Z")), to_row("acc", trade(2, -2.0, close="2026-10-01T00:00:00Z"))]
    assert store(db, rows) == 2
    assert store(db, rows) == 0
    loaded = load(db, ["acc"])
    assert [r["ticket"] for r in loaded] == [2, 1]  # ordered by close time
    export_csv(loaded, str(tmp_path / "t.csv"))
    with open(tmp_path / "t.csv") as f:
        out = list(csv.DictReader(f))
    assert [r["ticket"] for r in out] == ["2", "1"] and out[1]["net"] == "5.0"


def test_cli_end_to_end(broker, tmp_path, monkeypatch, capsys):
    broker.history[MASTER] = [trade(1, 100.0), trade(2, -40.0), trade(3, 20.0)]
    monkeypatch.setenv("MTAPI_KEY", API_KEY)
    monkeypatch.setenv("MTAPI_ID", MASTER)
    monkeypatch.setenv("MTAPI_BASE_URL", broker.url)
    db, out = str(tmp_path / "j.db"), str(tmp_path / "t.csv")
    assert journal.main(["--db", db, "--csv", out, "--starting-balance", "1000"]) == 0
    assert journal.main(["--db", db, "--csv", out]) == 0  # second run: nothing new
    text = capsys.readouterr().out
    assert "3 closed trades fetched, 3 new" in text and "3 closed trades fetched, 0 new" in text
    assert "66.7%" in text and "3.00" in text  # win rate, profit factor 120/40
    assert len(load(open_db(db))) == 3

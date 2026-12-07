import asyncio
import json
from typing import Iterator, List

import pytest

from copier import Config, Copier, map_symbol, parse_symbol_map, scale_volume
from metatraderapi import MetaTraderAPI, Stream, StreamRejected

from .fake_broker import FOLLOWER, MASTER, FakeBroker
from .mock_server import API_KEY, MockStream, WsConnection, authenticate, frame, send_snapshots


class Clock:
    def __init__(self) -> None:
        self.now = 1_000_000.0

    def __call__(self) -> float:
        return self.now


@pytest.fixture
def broker() -> Iterator[FakeBroker]:
    server = FakeBroker()
    yield server
    server.close()


@pytest.fixture
def api(broker: FakeBroker) -> Iterator[MetaTraderAPI]:
    client = MetaTraderAPI(API_KEY, base_url=broker.url, sleep=lambda s: None)
    yield client
    client.close()


@pytest.fixture
def cfg(tmp_path) -> Config:
    return Config(
        master_id=MASTER,
        follower_ids=[FOLLOWER],
        multiplier=2.0,
        master_suffix=".m",
        follower_suffix="",
        state_file=str(tmp_path / "state.json"),
    )


@pytest.fixture
def clock() -> Clock:
    return Clock()


@pytest.fixture
def copier(api: MetaTraderAPI, cfg: Config, clock: Clock) -> Copier:
    c = Copier(api, cfg, clock=clock)
    c.sync_once()  # first start: nothing open on the master yet
    return c


def sends(broker: FakeBroker) -> List:
    return broker.trade_calls("/OrderSend", FOLLOWER)


# -- pure helpers --------------------------------------------------------------------------


def test_scale_volume_rounds_down_to_step():
    assert scale_volume(0.1, 2.0, 0.01, 0.01, 100) == 0.2
    assert scale_volume(0.07, 0.5, 0.01, 0.01, 100) == 0.03  # 0.035 -> 0.03, never up
    assert scale_volume(0.01, 0.5, 0.01, 0.01, 100) == 0.0  # below the minimum: not copied
    assert scale_volume(50, 3, 0.01, 0.01, 100) == 100  # capped at the maximum


def test_symbol_mapping():
    cfg = Config("m", ["f"], master_suffix=".m", follower_suffix=".pro", symbol_map=parse_symbol_map("XAUUSD.m=GOLD"))
    assert map_symbol("EURUSD.m", cfg) == "EURUSD.pro"
    assert map_symbol("XAUUSD.m", cfg) == "GOLD"
    assert map_symbol("US30", cfg) == "US30.pro"


def test_config_from_env():
    cfg = Config.from_env({"MASTER_ID": "a", "FOLLOWER_IDS": "b, c", "VOLUME_MULTIPLIER": "0.5", "SYMBOL_MAP": "X=Y"})
    assert cfg.follower_ids == ["b", "c"] and cfg.multiplier == 0.5 and cfg.symbol_map == {"X": "Y"}
    with pytest.raises(SystemExit):
        Config.from_env({"MASTER_ID": "a"})


# -- sync ----------------------------------------------------------------------------------


def test_copies_new_master_position_once(broker, copier):
    mt = broker.open_position(MASTER, "EURUSD.m", 0, 0.1, sl=1.08, tp=1.095)
    copier.sync_once()
    copier.sync_once()  # a second sync must not open a second copy
    [pos] = broker.positions[FOLLOWER]
    assert pos["symbol"] == "EURUSD" and pos["orderType"] == 0 and pos["lots"] == 0.2
    assert pos["comment"] == f"cp:{mt}" and pos["expertId"] == 7700
    assert (pos["stopLoss"], pos["takeProfit"]) == (1.08, 1.095)
    assert len(sends(broker)) == 1
    assert sends(broker)[0].q("clientOrderId") == f"cp-{FOLLOWER[:8]}-{mt}-1"


def test_existing_master_positions_are_not_copied_by_default(broker, api, cfg, clock):
    broker.open_position(MASTER, "EURUSD.m", 0, 0.1)
    Copier(api, cfg, clock=clock).sync_once()
    assert broker.positions[FOLLOWER] == []


def test_copy_existing(broker, api, cfg, clock):
    cfg.copy_existing = True
    broker.open_position(MASTER, "EURUSD.m", 1, 0.1)
    Copier(api, cfg, clock=clock).sync_once()
    assert [p["orderType"] for p in broker.positions[FOLLOWER]] == [1]


def test_closes_follower_when_master_closes(broker, copier):
    mt = broker.open_position(MASTER, "EURUSD.m", 0, 0.1)
    copier.sync_once()
    broker.close_position(MASTER, mt)
    copier.sync_once()
    assert broker.positions[FOLLOWER] == []
    copier.sync_once()  # the link is dropped once both sides are gone
    assert copier.state.links(FOLLOWER) == {}


def test_partial_close_follows_master(broker, copier):
    mt = broker.open_position(MASTER, "EURUSD.m", 0, 0.3)
    copier.sync_once()
    broker.close_position(MASTER, mt, lots=0.1)  # master 0.3 -> 0.2, follower 0.6 -> 0.4
    copier.sync_once()
    [pos] = broker.positions[FOLLOWER]
    assert pos["lots"] == pytest.approx(0.4)
    assert broker.trade_calls("/OrderClose", FOLLOWER)[0].q("lots") == "0.2"


def test_sl_tp_changes_are_copied(broker, copier):
    mt = broker.open_position(MASTER, "EURUSD.m", 0, 0.1, sl=1.08)
    copier.sync_once()
    broker.modify_position(MASTER, mt, 1.085, 1.1)
    copier.sync_once()
    copier.sync_once()
    [pos] = broker.positions[FOLLOWER]
    assert (pos["stopLoss"], pos["takeProfit"]) == (1.085, 1.1)
    assert len(broker.trade_calls("/OrderModify", FOLLOWER)) == 1


def test_timeout_that_executed_is_found_not_resent(broker, copier, clock):
    """503 TIMEOUT on a trade = may have executed. The copier must check positions, never resend blindly."""
    broker.fault("/OrderSend", 503, {"error": "TIMEOUT"}, execute=True)
    mt = broker.open_position(MASTER, "EURUSD.m", 0, 0.1)
    copier.sync_once()
    assert copier.state.links(FOLLOWER)[str(mt)]["uncertain_since"] == clock.now
    clock.now += 60  # even after the grace period: the order is there, so nothing is sent
    copier.sync_once()
    assert len(sends(broker)) == 1
    assert len(broker.positions[FOLLOWER]) == 1
    assert copier.state.links(FOLLOWER)[str(mt)]["ticket"] == broker.positions[FOLLOWER][0]["ticket"]


def test_timeout_that_did_not_execute_is_resent_with_new_id_after_grace(broker, copier, clock):
    broker.fault("/OrderSend", 500, {"error": "internal error"}, execute=False)
    mt = broker.open_position(MASTER, "EURUSD.m", 0, 0.1)
    copier.sync_once()
    clock.now += 5  # within the grace period: wait
    copier.sync_once()
    assert len(sends(broker)) == 1 and broker.positions[FOLLOWER] == []
    clock.now += 20
    copier.sync_once()
    ids = [r.q("clientOrderId") for r in sends(broker)]
    assert ids == [f"cp-{FOLLOWER[:8]}-{mt}-1", f"cp-{FOLLOWER[:8]}-{mt}-2"]
    assert len(broker.positions[FOLLOWER]) == 1


def test_broker_refusal_gives_up_after_max_failures(broker, copier):
    broker.open_position(MASTER, "EURUSD.m", 0, 0.1)
    for _ in range(3):
        broker.fault("/OrderSend", 200, {"ticket": 0, "state": 10019})  # not enough money
    for _ in range(5):
        copier.sync_once()
    assert len(sends(broker)) == 3 and broker.positions[FOLLOWER] == []


def test_unknown_follower_symbol_is_skipped(broker, copier):
    broker.symbols[FOLLOWER] = ["GBPUSD"]
    broker.open_position(MASTER, "EURUSD.m", 0, 0.1)
    copier.sync_once()
    assert sends(broker) == []


def test_follower_position_closed_by_broker_is_not_reopened(broker, copier):
    broker.open_position(MASTER, "EURUSD.m", 0, 0.1)
    copier.sync_once()
    broker.close_position(FOLLOWER, broker.positions[FOLLOWER][0]["ticket"])  # e.g. stop-out
    copier.sync_once()
    assert len(sends(broker)) == 1 and broker.positions[FOLLOWER] == []


def test_restart_with_state_file_does_not_reopen(broker, api, cfg, clock, copier):
    broker.open_position(MASTER, "EURUSD.m", 0, 0.1)
    copier.sync_once()
    restarted = Copier(api, cfg, clock=clock)
    restarted.sync_once()
    assert len(sends(broker)) == 1
    assert json.loads(open(cfg.state_file).read())["initialized"] is True


def test_comments_dropped_by_broker_are_matched_by_ticket(broker, copier):
    broker.strip_comments = True  # this broker drops order comments, so the copier's cp:<ticket> tag is lost
    mt = broker.open_position(MASTER, "EURUSD.m", 0, 0.1)
    copier.sync_once()
    copier.sync_once()
    assert len(sends(broker)) == 1
    broker.close_position(MASTER, mt)
    copier.sync_once()
    assert broker.positions[FOLLOWER] == []


# -- stream integration ----------------------------------------------------------------------


def test_stream_triggers_sync_and_survives_reconnect(broker, api, cfg):
    outbox: "asyncio.Queue[str]" = None  # type: ignore[assignment]
    drop = None

    async def script(mock: MockStream, conn: WsConnection) -> None:
        if not await authenticate(conn):
            return
        await send_snapshots(conn)
        while True:
            get = asyncio.ensure_future(outbox.get())
            dropped = asyncio.ensure_future(drop.wait())
            gone = asyncio.ensure_future(conn.ws.wait_closed())
            done, _ = await asyncio.wait({get, dropped, gone}, return_when=asyncio.FIRST_COMPLETED)
            if gone in done:
                get.cancel()
                dropped.cancel()
                return
            gone.cancel()
            if dropped in done:
                get.cancel()
                drop.clear()
                await conn.ws.close(1011, "connection unavailable too long")
                return
            dropped.cancel()
            await conn.ws.send(get.result())

    async def wait_for(cond, timeout=5.0):
        async def loop():
            while not cond():
                await asyncio.sleep(0.02)

        await asyncio.wait_for(loop(), timeout)

    async def main():
        nonlocal outbox, drop
        outbox, drop = asyncio.Queue(), asyncio.Event()
        ws = await MockStream(script).start()
        cfg.resync_seconds = 60  # only stream events trigger syncs in this test
        copier = Copier(api, cfg, lambda: Stream(API_KEY, MASTER, base_url=ws.base_url, reconnect_delay=0.05))
        task = asyncio.create_task(copier.run())
        try:
            await wait_for(lambda: copier.state.data["initialized"])
            broker.open_position(MASTER, "EURUSD.m", 0, 0.1)
            await outbox.put(frame("POSITIONS", [{"ticket": 1}]))
            await wait_for(lambda: len(broker.positions[FOLLOWER]) == 1)

            drop.set()  # server closes with 1011; the SDK reconnects, the snapshot triggers a sync
            await ws.wait_connections(2)
            broker.close_position(MASTER, broker.positions[MASTER][0]["ticket"])
            await outbox.put(frame("TRADE", {"deal": 9, "entry": "OUT"}))
            await wait_for(lambda: broker.positions[FOLLOWER] == [])
            assert len(sends(broker)) == 1
        finally:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
            await ws.stop()

    asyncio.run(asyncio.wait_for(main(), 20))


def test_rejected_stream_stops_the_copier(broker, api, cfg):
    async def main():
        ws = await MockStream().start()
        copier = Copier(api, cfg, lambda: Stream("mt5api_wrong_key_123", MASTER, base_url=ws.base_url))
        try:
            with pytest.raises(StreamRejected):
                await asyncio.wait_for(copier.run(), 10)
        finally:
            await ws.stop()

    asyncio.run(main())

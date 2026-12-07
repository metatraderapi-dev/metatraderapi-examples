import asyncio

import pytest

from alerts import Alerts, MarginMonitor, Telegram, TelegramError, format_trade
from metatraderapi import MetaTraderAPI, Stream, StreamRejected

from .fake_broker import MASTER, FakeBroker
from .fake_telegram import TOKEN, FakeTelegram
from .mock_server import ACCOUNT_SUMMARY, API_KEY, MockStream, WsConnection, authenticate, frame, send_snapshots

DEAL_IN = {"deal": 9, "order": 10, "position": 123, "symbol": "EURUSD", "type": "BUY", "entry": "IN",
           "volume": 0.1, "price": 1.08734, "profit": 0.0, "swap": 0.0, "commission": -0.35, "fee": 0.0}
DEAL_OUT = dict(DEAL_IN, deal=11, type="SELL", entry="OUT", price=1.0881, profit=7.6, commission=-0.35)


@pytest.fixture
def tg():
    server = FakeTelegram()
    yield server
    server.close()


@pytest.fixture
def broker():
    server = FakeBroker()
    yield server
    server.close()


def summary(level, margin=100.0):
    return dict(ACCOUNT_SUMMARY, margin=margin, marginLevel=level, equity=margin * level / 100)


# -- formatting -------------------------------------------------------------------------------


def test_format_fill_and_close():
    opened = format_trade(DEAL_IN, "demo", "USD")
    assert opened == "[demo] Opened EURUSD BUY 0.1 @ 1.08734\nposition #123"
    closed = format_trade(DEAL_OUT, "demo", "USD")
    assert "Closed EURUSD 0.1 @ 1.0881 (closing deal SELL)" in closed and "result +7.25 USD" in closed


def test_non_trade_deals_are_ignored():
    assert format_trade(dict(DEAL_IN, type="BALANCE"), "x", "USD") is None
    assert format_trade(dict(DEAL_IN, entry="SOMETHING"), "x", "USD") is None
    assert "Opened" in format_trade(dict(DEAL_IN, type="DEAL_TYPE_BUY"), "x", "USD")


# -- margin -----------------------------------------------------------------------------------


def test_margin_monitor_hysteresis():
    m = MarginMonitor(warn_level=200, critical_level=120, rearm_gap=20)
    assert m.check(summary(500), "a") is None
    assert "Warning: margin level 180%" in m.check(summary(180), "a")
    assert m.check(summary(170), "a") is None  # no repeat while still low
    assert m.check(summary(210), "a") is None  # above 200 but not above 220: not re-armed
    assert m.check(summary(190), "a") is None
    assert m.check(summary(230), "a") is None  # re-armed
    assert "Warning" in m.check(summary(190), "a")
    assert "CRITICAL: margin level 110%" in m.check(summary(110), "a")
    assert m.check(summary(100), "a") is None
    assert m.check(summary(0, margin=0), "a") is None  # flat: re-armed, no alert
    assert "CRITICAL" in m.check(summary(100), "a")  # straight to critical: one message, not two


# -- Telegram client --------------------------------------------------------------------------


def test_telegram_send_and_429_retry(tg):
    sleeps = []
    bot = Telegram(TOKEN, "-100123", base_url=tg.url, sleep=sleeps.append)
    tg.replies.append((429, {"ok": False, "error_code": 429, "description": "Too Many Requests",
                             "parameters": {"retry_after": 3}}))
    bot.send("hello")
    assert tg.texts == ["hello"] and sleeps == [3.0]
    assert tg.messages[0]["chat_id"] == "-100123"
    assert TOKEN not in repr(bot)


def test_telegram_error_does_not_leak_token(tg):
    bot = Telegram("999:wrong", "1", base_url=tg.url, sleep=lambda s: None)
    with pytest.raises(TelegramError) as e:
        bot.send("x")
    assert "401" in str(e.value) and "999:wrong" not in str(e.value)


# -- end to end ------------------------------------------------------------------------------


def test_stream_trades_and_margin_warning_reach_telegram(broker, tg):
    async def script(mock: MockStream, conn: WsConnection) -> None:
        if not await authenticate(conn):
            return
        await send_snapshots(conn)
        await conn.ws.send(frame("TRADE", DEAL_IN))
        await conn.ws.send(frame("TRADE", DEAL_IN))  # duplicate deal: posted once
        await conn.ws.send(frame("TRADE", DEAL_OUT))
        await conn.ws.wait_closed()

    async def main():
        ws = await MockStream(script).start()
        broker.summary[MASTER] = summary(150)
        api = MetaTraderAPI(API_KEY, base_url=broker.url)
        app = Alerts(api, Telegram(TOKEN, "1", base_url=tg.url), MASTER,
                     lambda: Stream(API_KEY, MASTER, base_url=ws.base_url), label="demo", margin_poll_seconds=0.05)
        task = asyncio.create_task(app.run())
        try:
            async def done():
                while len(tg.texts) < 3:
                    await asyncio.sleep(0.02)
            await asyncio.wait_for(done(), 5)
            await asyncio.sleep(0.2)  # more margin polls: still only one warning
        finally:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
            await ws.stop()
            api.close()

    asyncio.run(asyncio.wait_for(main(), 15))
    texts = tg.texts
    assert len(texts) == 3
    assert texts[0].startswith("[demo] Warning: margin level 150%")
    assert texts[1].startswith("[demo] Opened EURUSD BUY")
    assert texts[2].startswith("[demo] Closed EURUSD") and "USD" in texts[2]


def test_rejected_stream_is_reported_and_stops(broker, tg):
    async def main():
        ws = await MockStream().start()
        api = MetaTraderAPI(API_KEY, base_url=broker.url)
        app = Alerts(api, Telegram(TOKEN, "1", base_url=tg.url), MASTER,
                     lambda: Stream("mt5api_wrong_key_123", MASTER, base_url=ws.base_url), label="demo")
        try:
            with pytest.raises(StreamRejected):
                await asyncio.wait_for(app.run(), 10)
        finally:
            await ws.stop()
            api.close()

    asyncio.run(main())
    assert tg.texts == ["[demo] Alerts stopped: stream refused (invalid api key)"]

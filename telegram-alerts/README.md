# Telegram alerts

Post the fills, closes and margin-level warnings of an MT4/MT5 account to a Telegram chat, through
[metatraderapi.net](https://www.metatraderapi.net/). One small Python process, no MetaTrader install,
no bot framework: the Telegram Bot API is called with plain HTTPS.

```
[demo account] Opened EURUSD BUY 0.1 @ 1.08734
position #123

[demo account] Closed EURUSD 0.1 @ 1.0881 (closing deal SELL)
position #123, result +7.25 USD

[demo account] Warning: margin level 180% (below 200%)
equity 18,000.00 USD, margin 10,000.00, free margin 8,000.00
```

## How it works

- **Fills and closes**: the account's WebSocket stream sends a `TRADE` frame for every executed deal
  (`entry` `IN` = opened, `OUT` = closed, `INOUT` = reversed), including SL/TP hits and partial
  closes. The result of a close is `profit + swap + commission + fee`. Deals are de-duplicated by
  deal id; balance and credit operations are skipped.
- **Margin level**: `account_summary()` is read every `MARGIN_POLL_SECONDS`. One warning below
  `MARGIN_WARN_LEVEL`, one critical alert below `MARGIN_CRITICAL_LEVEL`; each is re-armed only after
  the level was back above its threshold + `MARGIN_REARM_GAP`, so a level hovering at the line does
  not flood the chat. Without open positions there is no margin level and nothing is sent.
- **Reconnects** are handled by the SDK's `Stream` (backoff, re-subscribe). If the API refuses the
  stream (bad key, account not active), a last message is posted and the process stops.
- Telegram `429 Too Many Requests` is retried after Telegram's `retry_after`. The bot token is never
  logged or put into error messages.

## Set up the bot

1. In Telegram, talk to `@BotFather`, send `/newbot`, copy the token.
2. Add the bot to your group or channel (as admin for a channel), or start a chat with it.
3. Find the chat id, e.g. send a message to the bot and open
   `https://api.telegram.org/bot<token>/getUpdates`.

## Run it

```bash
python -m venv .venv && . .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env        # fill in the API key, account id, bot token, chat id
set -a; . ./.env; set +a
python alerts.py
```

A read-only API key is enough; this example never trades.

## Tests

Offline, against the SDK's mock server (`tests/mock_server.py`), a fake broker and a fake Telegram
server:

```bash
pip install pytest
pytest
```

Docs: <https://app.metatraderapi.net/docs> · <https://www.metatraderapi.net/mt5-api/> ·
Telegram Bot API: <https://core.telegram.org/bots/api>

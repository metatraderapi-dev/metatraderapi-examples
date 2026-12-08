# TradingView webhook bridge

Turn TradingView alerts into MT4/MT5 market orders. TradingView POSTs an alert message to this small
server; the server checks it and places or closes the order on your account through the
[`metatraderapi`](https://github.com/metatraderapi-dev/metatraderapi-python) Python SDK. One file
(`bridge.py`), Python standard library + the SDK, no web framework.

```
TradingView alert ──HTTPS POST──▶ bridge.py ──SDK──▶ metatraderapi.net API ──▶ your broker account
```

## What it checks, in order

| Step | Refused with |
|---|---|
| Body is a JSON object, at most 4 KB, with a `Content-Length` | `400` / `413` / `411` |
| `secret` equals `WEBHOOK_SECRET` (constant-time compare). Nothing else is read, logged or remembered before this. | `401` |
| `action` is `buy`, `sell` or `close`; symbol is plain (`A-Z 0-9 . _ # + -`) and, if set, in `ALLOWED_SYMBOLS` | `400` |
| `volume` is a number > 0 and <= `MAX_VOLUME` (refused, never silently reduced) | `400` |
| `time` is present and at most `MAX_ALERT_AGE` s old: a captured alert cannot be replayed later | `400` |
| A strategy partial exit (`sell` while `market_position` is still `long`, or `buy` while `short`) | `422` |
| The same alert (symbol + action + `id`, else the whole message) was not seen in the last `DEDUPE_SECONDS` | `200 duplicate`, no trade |
| The mapped symbol exists on the account; volume is rounded **down** to the symbol's volume step and within its min/max | `422` |
| The alert is still younger than `MAX_ALERT_AGE` right before the order is sent | `409` |
| The broker filled the order (`state == 10009`): HTTP 200 from the API alone is not a fill | `422 rejected` |

Alerts are traded one at a time. A trade that failed in a way that **may have executed** (timeout,
network error after sending) is reported as `502 uncertain` and **never retried**: look at the open
positions first. Every order carries a `clientOrderId` derived from the alert, so even a resend of the
same alert after a restart is refused by the API. Unauthenticated requests never reach the API.

`close` closes only the positions this bridge opened (by `EXPERT_ID`) on that symbol, unless
`CLOSE_ALL_POSITIONS=true`. With no open position it answers `200 nothing_to_close`.

## Run it

You need an API key and the id of a connected account; see the [docs](https://www.metatraderapi.net/docs/).
Start with a broker **demo** account.

```bash
cd tradingview-bridge
python -m venv .venv && . .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env          # set WEBHOOK_SECRET, MTAPI_KEY, MTAPI_ID, SYMBOL_SUFFIX, MAX_VOLUME
set -a; . ./.env; set +a
python bridge.py
```

Or with Docker:

```bash
docker build -t tradingview-bridge .
docker run -d --name tv-bridge --env-file .env -p 127.0.0.1:8080:8080 --restart unless-stopped \
  --log-opt max-size=10m --log-opt max-file=3 tradingview-bridge
```

`DRY_RUN=true` is the default: every alert is checked, mapped and logged (`DRY RUN: would send Buy
EURUSD.pro 0.1`), but no order is sent. Switch to `DRY_RUN=false` once a few real alerts looked right.

Try it locally:

```bash
curl -s localhost:8080/webhook -d "{\"secret\":\"$WEBHOOK_SECRET\",\"time\":\"$(date -u +%Y-%m-%dT%H:%M:%SZ)\",
  \"symbol\":\"EURUSD\",\"action\":\"buy\",\"volume\":0.01}"
# {"status": "dry_run", "would": "Buy EURUSD 0.01"}
```

### Put HTTPS in front

TradingView only sends webhooks to ports 80 and 443, and the secret travels in the message body, so
use HTTPS. With [Caddy](https://caddyserver.com/) on a server with a domain pointing at it:

```bash
caddy reverse-proxy --from tv.example.com --to 127.0.0.1:8080
```

The webhook URL is then `https://tv.example.com/webhook`. If you can, also allow only TradingView's
webhook IPs at the firewall or proxy (they are listed in TradingView's help center). The bridge itself
handles at most 32 connections at once and drops a client that has not delivered its request within
15 s; a proxy with request timeouts in front keeps slow clients away from it entirely.

## The TradingView alert

In the alert dialog: **Notifications → Webhook URL** = your URL, and the **Message** is one of the
templates below. Webhooks need a paid TradingView plan with two-factor authentication on.

**Indicator or drawing alert** (one alert per direction):

```json
{
  "secret": "YOUR_WEBHOOK_SECRET",
  "time": "{{timenow}}",
  "symbol": "{{ticker}}",
  "action": "buy",
  "volume": 0.1,
  "sl": 0,
  "tp": 0
}
```

**Strategy alert** (one alert for all orders of a Pine strategy):

```json
{
  "secret": "YOUR_WEBHOOK_SECRET",
  "id": "{{strategy.order.id}}-{{timenow}}",
  "time": "{{timenow}}",
  "symbol": "{{ticker}}",
  "action": "{{strategy.order.action}}",
  "market_position": "{{strategy.market_position}}",
  "volume": 0.1
}
```

| Field | |
|---|---|
| `secret` | Required. The `WEBHOOK_SECRET` of the bridge. |
| `time` | Required (unless `REQUIRE_TIME=false`). `{{timenow}}`, or unix seconds/milliseconds. |
| `symbol` | Required. `{{ticker}}`; an exchange prefix (`OANDA:EURUSD`) is removed. |
| `action` | `buy`, `sell` or `close` (any case). |
| `market_position` | Optional. `flat` turns the alert into `close`, so a strategy exit closes instead of opening the other side. |
| `volume` | Lots. Optional if `DEFAULT_VOLUME` is set; ignored for `close`. |
| `sl`, `tp` | Optional absolute prices; `0` = none. |
| `id` | Optional. Alerts with the same symbol, action and `id` are traded once; without it the whole message is the key. |

Notes:

- Use a fixed `volume` in lots. `{{strategy.order.contracts}}` is in TradingView units (10000 for a
  0.1-lot EURUSD trade), which `MAX_VOLUME` will refuse.
- Partial exits are not supported: a `sell` that leaves the strategy still `long` (or a `buy` that
  leaves it `short`) is refused, because opening the other side would be wrong. Exits that go flat
  become `close`.
- For a strategy that reverses (long straight to short) on a hedging account, set `CLOSE_OPPOSITE=true`:
  a `sell` first closes the bridge's buys on that symbol, then opens the sell. If that close fails, the
  sell is not sent.
- Broker symbols often differ from TradingView's: set `SYMBOL_SUFFIX` (`EURUSD` → `EURUSD.pro`) or
  `SYMBOL_MAP` (`XAUUSD=GOLD`). An unknown symbol is refused with the name the bridge looked for.
- TradingView gives up on a webhook after a few seconds. The bridge finishes the order anyway and logs
  the result; read the log, not TradingView's delivery status.

## Settings

All settings are environment variables; `.env.example` lists every one with its default. The safety
relevant ones: `WEBHOOK_SECRET` (16+ characters, refused at start otherwise), `DRY_RUN`, `MAX_VOLUME`,
`ALLOWED_SYMBOLS`, `MAX_ALERT_AGE`, `DEDUPE_SECONDS` (must be >= `MAX_ALERT_AGE`).

## Responses

| Status | `status` field | Meaning |
|---|---|---|
| 200 | `filled` / `closed` | Done; `ticket` / `closed` hold the tickets |
| 200 | `dry_run` | Checked, nothing sent (`would` says what would have been sent) |
| 200 | `duplicate` / `nothing_to_close` | Nothing to do |
| 400, 401, 411, 413 | `error` / `unauthorized` | Bad alert; nothing sent |
| 409 | `error` | The alert got too old while waiting for slow API reads; nothing sent |
| 422 | `error` / `rejected` | Partial exit, unknown symbol, volume outside the symbol's limits, or the broker refused (`retcode`, `reason`) |
| 429 | `error` | More than 10000 different alerts inside `DEDUPE_SECONDS` |
| 502 | `uncertain` | The order **may** have executed: check the open positions, do not resend |
| 502 | `error` / `partial` | The API call failed; for closes, `failed` lists the tickets |

`GET /health` answers `{"ok": true}` without touching the API.

## Tests

```bash
pip install pytest
pytest
```

The tests use an autospec mock of the SDK client (no key, no network) and cover the trade paths plus
the abuse cases: wrong, missing and non-string secrets, replayed and stale alerts, concurrent duplicates,
oversized/negative/NaN volumes, partial strategy exits, alerts that expire while waiting, malformed and deeply nested JSON, odd symbols, closes with no
position, timeouts that must not be retried, body, connection and slow-client limits, and that the secret never
reaches the log.

MetaTrader is a trademark of MetaQuotes Ltd. metatraderapi.net is not affiliated with MetaQuotes.
This example is not affiliated with TradingView.

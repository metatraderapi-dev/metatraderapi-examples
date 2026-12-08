# metatraderapi-examples

Runnable example projects for [metatraderapi.net](https://www.metatraderapi.net/): a hosted REST +
WebSocket API for MetaTrader 4 and MetaTrader 5 accounts. Your code talks HTTPS to the API; there is
no MetaTrader install, no Windows box and no VPS on your side.

All examples use the official Python SDK,
[`metatraderapi`](https://github.com/metatraderapi-dev/metatraderapi-python), and each one ships with
tests that run offline against the SDK's mock server.

| Example | What it does |
|---|---|
| [`trade-copier/`](trade-copier/) | Copies positions from a master account to one or more follower accounts: volume multiplier, symbol suffix mapping, partial closes, SL/TP sync. Never double-opens (tracks every copy by master ticket) and treats timeouts as "may have executed": it checks open positions before any retry. Survives stream reconnects and restarts. |
| [`trading-journal/`](trading-journal/) | Pulls the closed-trade history into SQLite and CSV and prints win rate, profit factor, expectancy and max drawdown. |
| [`tradingview-bridge/`](tradingview-bridge/) | Turns TradingView alert webhooks into market orders: shared-secret check, replay and duplicate protection, volume cap, symbol mapping, dry-run mode, Dockerfile. Never retries an order that may have executed. |
| [`telegram-alerts/`](telegram-alerts/) | Posts fills, closes and margin-level warnings to a Telegram chat via the Bot API (plain HTTPS, no bot framework). |

## Quickstart

You need an API key (`mt5api_...`) and the account id (a UUID) of each connected account, both from
the dashboard at <https://app.metatraderapi.net/>. There is no sandbox: use broker **demo** accounts
while you try things out.

```bash
git clone https://github.com/metatraderapi-dev/metatraderapi-examples
cd metatraderapi-examples/trading-journal       # or trade-copier, telegram-alerts, tradingview-bridge
python -m venv .venv && . .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env                            # fill in your key and account ids
set -a; . ./.env; set +a
python journal.py --days 30
```

Every example reads its settings from environment variables; `.env.example` in each folder lists
them. Keep `.env` out of version control (it is in `.gitignore`).

## Tests

```bash
pip install "metatraderapi>=1.0" pytest
./run_tests.sh            # or: cd trade-copier && pytest
```

The tests start the SDK's local mock of the API (`tests/mock_server.py`, copied from the SDK
repository) plus a small stateful fake broker, so they need no network, no key and no account. The
`tradingview-bridge` tests use an autospec mock of the SDK client instead.

## Rules these examples follow

From the SDK's [AGENTS.md](https://github.com/metatraderapi-dev/metatraderapi-python/blob/main/AGENTS.md):

- HTTP 200 is not a fill: every trade result is checked with `is_filled()` (`state == 10009`).
- A trade that failed with `Timeout`, a `500` or any error with `may_have_executed` is never resent
  blindly: open positions are read first, and a resend uses a new `clientOrderId`.
- Broker symbol names come from `symbol_list()`; volumes are rounded to the symbol's volume step.
- Keys stay on the server and out of logs.

## Links

- API reference: <https://app.metatraderapi.net/docs>
- MT5 API overview: <https://www.metatraderapi.net/mt5-api/>
- Python SDK: <https://github.com/metatraderapi-dev/metatraderapi-python>

MetaTrader is a trademark of MetaQuotes Ltd. metatraderapi.net is not affiliated with MetaQuotes.

## License

MIT, see [LICENSE](LICENSE).

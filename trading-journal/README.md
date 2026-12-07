# Trading journal

Pull the closed-trade history of one or more MT4/MT5 accounts from
[metatraderapi.net](https://www.metatraderapi.net/) into a local SQLite database and a CSV file, and
print the numbers that matter. No MetaTrader install needed; a read-only API key is enough.

```
00000000-0000-0000-0000-000000000001: 3 closed trades fetched, 3 new
3 trades written to trades.csv

Trades                3 (2 won, 1 lost)
Win rate              66.7%
Net result            80.00 USD
Gross profit / loss   120.00 / -40.00 USD
Profit factor         3.00
Expectancy per trade  26.67 USD
Average win / loss    60.00 / -40.00 USD
Max drawdown          40.00 USD (3.6%)
```

## What is computed

All figures use the **net** result of each closed trade: `profit + swap + commission`.

| Figure | Definition |
|---|---|
| Win rate | trades with net > 0 / all trades (break-even trades count as trades, not wins) |
| Profit factor | gross profit / absolute gross loss (`inf` when there is no losing trade) |
| Expectancy | net result / number of trades: the average outcome of one trade |
| Max drawdown | largest peak-to-trough fall of the cumulative closed-trade P/L, in money; in % of the peak balance when `--starting-balance` is given |

Drawdown here is on closed trades only; floating losses of open positions are not included.
Stats over several accounts assume they share one account currency.

## Run it

```bash
python -m venv .venv && . .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env        # fill in your key and account id
set -a; . ./.env; set +a
python journal.py --days 90 --starting-balance 10000
python journal.py --since 2026-01-01 --csv 2026.csv --db journal.db
```

Re-running only adds trades that are not stored yet (primary key: account id + ticket). History is
read with `order_history_pagination()` (100 trades per page) and filtered to buy/sell trades;
balance operations are left out (see `balance_history()` in the SDK for those).

## Tests

Offline, against the SDK's mock server (`tests/mock_server.py`) and a fake broker with paged history:

```bash
pip install pytest
pytest
```

Docs: <https://app.metatraderapi.net/docs> · <https://www.metatraderapi.net/mt5-api/>

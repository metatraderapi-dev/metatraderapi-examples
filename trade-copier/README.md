# Trade copier

Copy the positions of one master MT4/MT5 account to one or more follower accounts, through
[metatraderapi.net](https://www.metatraderapi.net/). No MetaTrader install, no VPS: the copier is a
single Python process that talks to the hosted REST + WebSocket API.

- **Volume multiplier**: follower lots = master lots x `VOLUME_MULTIPLIER`, rounded down to the
  follower's volume step (read from `symbol_params()`), capped at the symbol's maximum. A result below
  the minimum volume is not copied.
- **Symbol mapping**: `EURUSD.m` on the master becomes `EURUSD.pro` on the follower with
  `MASTER_SUFFIX=.m` and `FOLLOWER_SUFFIX=.pro`; `SYMBOL_MAP` maps names that differ completely
  (`XAUUSD.m=GOLD`). Every mapped name is checked against the follower's `symbol_list()`.
- **Opens, closes, partial closes, SL/TP changes** of the master are mirrored.
- **Never double-opens.** Each follower position carries the copier's `expert_id` and the comment
  `cp:<master ticket>`; the master-to-follower ticket links are also stored in `STATE_FILE`.
  Before anything is opened the copier reads the follower's open positions.
- **"May have executed" is respected.** A `Timeout` (503 `TIMEOUT`, CDN 52x, network failure after
  sending), a `ServerError` 500 or an `UnexpectedResponse` on `order_send` is never retried blindly:
  the copier marks the master ticket as uncertain, re-reads the follower's open positions on the next
  syncs, and sends again only if the order has not appeared after `uncertain_grace_seconds`, with a
  **new** `clientOrderId` (`cp-<follower>-<master ticket>-<attempt>`). This follows the SDK's
  [AGENTS.md](https://github.com/metatraderapi-dev/metatraderapi-python/blob/main/AGENTS.md) rules.
- **Reconnects**: the SDK's `Stream` reconnects by itself and re-subscribes; the copier syncs after
  every (re)connect and every `RESYNC_SECONDS`, so missed frames and MT4 accounts (which send no
  snapshot frames) are caught up.
- A follower position that disappears while the master is still open (stop-out, manual close) is
  **not** re-opened.

## How it works

```
master stream (POSITIONS / TRADE / reconnect)  ──►  sync
                                                    │
         master.opened_orders()  ◄──────────────────┤  REST is the source of truth
   follower.opened_orders()  (per follower)  ◄──────┤
                                                    ▼
          missing → order_send   gone on master → order_close   smaller → partial order_close
```

## Run it

```bash
python -m venv .venv && . .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env        # fill in your key and account ids
set -a; . ./.env; set +a
python copier.py
```

Test with broker **demo** accounts first: there is no sandbox, and a copier moves real money on live
accounts. The API key must be able to address all accounts (a key that is not `accountScoped`).

## Tests

The tests run offline against the SDK's mock server (`tests/mock_server.py`, copied from the SDK) and a
stateful fake broker on top of it (`tests/fake_broker.py`):

```bash
pip install pytest
pytest
```

They cover the volume and symbol rules, no double-open across repeated syncs and restarts, a timed-out
order that did execute (found, not re-sent), a failed order that did not execute (re-sent with a new
id after the grace period), broker refusals, partial closes, SL/TP sync, and a stream that drops with
`1011` and reconnects.

## Files

| File | What |
|---|---|
| `copier.py` | the copier (`Config`, `Copier.sync_once()`, `Copier.run()`) |
| `.env.example` | all settings |
| `tests/` | offline tests |

Docs: <https://app.metatraderapi.net/docs> · <https://www.metatraderapi.net/mt5-api/>

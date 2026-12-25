# Market Pulse AI — MT5 bridge

Connects the dashboard to your MetaTrader 5 terminal and runs the strategies as a bot.

## What is real once connected
- Account, balance, equity, margin, today's P/L: from your MT5 account.
- Prices, positions, trade history, win rate, drawdown: from MT5.
- Economic calendar and countdown: the public weekly calendar feed set in `config.json` (real times, forecast, previous).
- Headlines: the RSS feeds in `config.json`. Currency, impact and bull/bear tags come from keyword rules, so read them as approximate.
- AI scores:
  - **Technical:** EMA/RSI/ATR on the chart timeframe.
  - **Fundamental:** the D1 trend plus your own `fundamental_bias` per currency (-1 to 1).
  - **Sentiment:** the tagged headlines from the last 24 hours.

## Platforms and login
Run the bridge, then click the connection pill in the dashboard:
1. **Pair:** enter the bridge address (default `localhost:8000`) and the 6-digit pairing code the bridge prints. Five wrong codes lock pairing for a minute.
2. **Log in:** pick the platform and enter your account number, password and broker server, exactly as in the platform's login window.
   - **MT5 (this PC):** logs in through the local MetaTrader 5 terminal. Needs Windows and MT5 installed.
   - **MT4** or **MT5 cloud:** connects through MetaApi (metaapi.cloud). It works on Windows, macOS or Linux, with no terminal running. Paste your MetaApi token once. The bridge registers the account with MetaApi and remembers the MetaApi account ID, so later restarts reconnect without the password. To use an existing MetaApi account, enter the same login and server.
3. The password goes only to your local bridge. The browser doesn't keep it, and for MT5 the terminal stores it. An investor (read-only) password lets the dashboard watch the account but not trade.

Other brokers (OANDA, cTrader, Binance) need their own connector; ask for one.

## Crypto exchanges: Bybit and BingX
Pick **BYBIT** or **BINGX** in the login step and paste an API key and secret. The bridge talks to the exchange through CCXT (`pip install ccxt`, already listed in requirements.txt).
- **Key permissions:** read plus contract/perpetual trading. **Never enable withdrawals.** Bind the key to your PC's IP address if the exchange offers it.
- **Testnet:** the "Testnet / demo keys" switch uses Bybit testnet (testnet.bybit.com) or BingX demo trading. Test there first.
- **Markets:** USDT-margined linear perpetuals. The dashboard's `BTCUSD` maps to `BTC/USDT`, `ETHUSD` to `ETH/USDT`, and so on. Lots are contracts (base units). Leverage is set once per symbol from `crypto.leverage` in config.json (default 5x); position size still comes from risk % and stop distance, not from leverage.
- **History:** exchanges have no magic numbers, so the bridge tags the positions it opens and records their open and close in `bridge/tags_<exchange>.json`. Trades from before the first connection don't show in History or Analytics.
- **Keys at rest:** with `crypto.remember_keys: true` the key and secret are saved in `bridge/state.json` on your PC so the bridge reconnects after a restart. Set it to false to type them each time.
- **AlphaX:** listed but disabled. It is an on-chain exchange with wallet custody and has no public trading API for bots, so there is nothing safe to connect to yet.

## Daily guardrails
Set these under Risk; the bot checks them before every entry and stops opening trades until 00:00 UTC once one trips (open trades keep their SL/TP):
- `daily_target_pct` (stop for the day after this much profit), `daily_loss_pct` (halts the bot), `max_trades_day`, `max_loss_streak` (losses in a row), `news_blackout_min` (no entries this many minutes either side of a high-impact event for the pair's currencies; News Fade is exempt because it trades after releases). 0 turns one off.
- `spread_limits` (config.json only): per-symbol max spread in points, for example `{"XAUUSD": 60}`. Symbols not listed use `max_spread_points`.
- On netting accounts (MT5 netting, Bybit/BingX one-way mode) the bot opens at most one position per symbol, because a second entry would add to or close the first.
- Every candle close the log says why each strategy did not trade (for example `outside killzones` or `waiting for RSI to cross up through 45`).

## Scalping settings (M5)
All four strategies run on M5. Per strategy in config.json (`strategies.<id>`); saved values in state.json win, so edit both or close the bridge first:
- `rr`: take profit as a multiple of the stop distance (default 2.0, so 1:2). SMC uses `min_rr` and takes a farther liquidity target when one exists.
- `sl_atr`: stop distance in ATRs for Trend and Breakout (default 1.5).
- `htf` + `htf_filter`: Trend and Breakout only buy when the H1 close is above a rising EMA50 and only sell when it is below a falling one.
- `sessions_utc`: trading hours in UTC (Trend and Breakout: 07-17, London plus the New York morning). SMC uses `killzones_utc`; News Fade trades whenever a high-impact release happens.
- `max_hold_bars`: time stop. The bot closes its own trade after this many bars (Trend/SMC 36 = 3 h, Breakout 24 = 2 h, News Fade 12 = 1 h). 0 turns it off.

**SC-05 M5 Scalper** (`scalper`): enters on every M5 close in the direction of EMA20 vs EMA50 (the last candle's colour when they are flat), SL 1.5 ATR, TP 2R (1:2), risk 0.2% per trade, up to `max_open` (5) positions at once, time stop after 24 bars. It trades often by design and pays the spread on every entry, so judge it on demo results. `max_open` works for every strategy (default 1).

Under `risk` in config.json:
- `breakeven_r` (default 1.0): once a bot trade is +1R, its stop moves to entry plus 0.1R. 0 turns it off.
- `max_spread_risk_pct` (default 15): skip an entry when the spread is more than this % of the stop distance. On M5 the stops are small, so a wide spread can eat most of the edge.
- Management (break-even and time stop) only touches bot trades, never manual ones, and does nothing in dry run.

## Setup (Windows)
1. Install MetaTrader 5, log in to your account and turn on **Algo Trading** (toolbar button).
2. Install 64-bit Python 3.9 or later.
3. `pip install -r bridge/requirements.txt`
4. Edit `bridge/config.json`:
   - Leave `login` at `0` to use the account already logged in, or set `login`/`server`. Put the password in the `MT5_PASSWORD` environment variable, not in the file.
   - `symbol_suffix` defaults to `auto` (handles names like `EURUSD.r` or `EURUSDm`). If your broker calls gold `GOLD`, use `"symbol_aliases": {"XAUUSD": "GOLD"}`.
5. `python bridge/mt5_bridge.py`
6. Copy the printed `ws://localhost:8000/stream?token=…` into the dashboard: **Settings → Stream URL → CONNECT**.

## Safety
- The bot starts **disarmed** and in **dry run**. Dry run sends no orders; every entry is shown as a notice.
- **Turning on live trading:**
  1. Turn off dry run under **Risk → Dry run → Apply**.
  2. Press **RE-ARM BOT**.
  3. A real-money account stays blocked until you set `"allow_live": true` in `config.json` and restart the bridge.
- **Kill switch** (hold for 1 second):
  - Halts the bot and closes positions.
  - `kill_scope: "all"` closes every position on the account; `"bot"` closes only positions the bot or the dashboard opened.
- Daily loss limit, max open positions and max spread are enforced before every entry.
- The bridge only accepts the dashboard from `localhost` / `127.0.0.1` (or opened as a file). Add any other dashboard address to `server.allowed_origins`. The pairing code is a second check. Keep `host` at `127.0.0.1`.
- Test on a demo account first. Trading involves risk of loss; these strategies are examples, not advice.

## Chart accuracy
The dashboard chart is TradingView's own chart. Broker prices differ slightly between feeds. To make the candles line up:
1. In **Settings → TradingView chart source**, pick your broker if TradingView lists it. Otherwise type the exact TradingView symbol for each pair (for example `PEPPERSTONE:EURUSD`).
2. Set the timezone to your broker's server time so H4 and D1 candles open at the same moment as in MT5.

## Analysis inputs (Fundamentals & Sentiment panel, NEWS in the left rail)
- **SMC (technical):**
  - Fractal swing points; BOS when price breaks structure in the trend's direction, CHoCH when it breaks against it.
  - Order block: the last opposite-colour candle before a displacement leg (a candle body of at least 1 ATR, or a FVG left behind).
  - FVGs, liquidity sweeps, premium/discount within the dealing range, and liquidity targets.
  - The `smc` strategy (SM-04):
    1. Waits for the higher timeframe (HTF) to agree.
    2. Needs a BOS (continuation), or a CHoCH that came right after a liquidity sweep (`require_sweep`).
    3. Enters on the first retrace into the OB or FVG, from discount for buys and premium for sells, after a rejection close.
    4. SL goes beyond the zone; TP is the opposing liquidity, at least 2R. Trades only in the killzones, which are in **UTC** (`killzones_utc`, default 07-10 and 12-15 UTC).
  - It starts disabled. Backtest it before enabling.
- **Fundamentals:**
  - Policy rate differential: read from the MT5 calendar, or set `policy_rates` yourself.
  - Economic surprises: actual vs forecast, from the MT5 calendar exporter.
  - CFTC COT speculator positioning: weekly, from the CFTC yearly report files on cftc.gov. It is followed while the trend runs and faded at 3-year extremes.
- **Sentiment:**
  - RSS headline tone.
  - Myfxbook Community Outlook retail positioning, used contrarian. Set `MYFXBOOK_EMAIL` and `MYFXBOOK_PASSWORD`; the free API allows about 100 calls a day, so the bridge polls every 20 minutes.
- Inputs that aren't available are dropped from the score, and the panel shows which sources are live.

## One pair at a time
The bot trades a single pair: pick it in the dashboard's chart header, **BOT TRADES**. Every enabled strategy runs on that pair only; the `symbols` lists under `strategies` in `config.json` are ignored. Switching pairs leaves positions on the old pair open until their SL/TP or until you close them. The choice is saved in `state.json`; set the starting pair with `"bot": {"symbol": "EURUSD"}`.

## Files
- `MP_CalendarExport.mq5`: MT5 service that exports MetaQuotes' economic calendar, including actual values, so the bridge can score data surprises and read policy rates. Copy it to `MQL5\Services`, compile it in MetaEditor, then in the Navigator use Services → Add service → Start.
- `mt5_bridge.py`: WebSocket server, MT5 polling, risk checks, order routing, news and calendar.
- `strategies.py`: indicators, the three strategies and signal scoring. Add your own `Strategy` subclass and list it in `STRATEGIES`.
- `state.json`: written at runtime (token, watchlist, risk and strategy settings changed from the dashboard).

## If the dashboard can't connect
- Use `localhost`, not your LAN IP.
- If your browser blocks the connection from the hosted preview, download this project and open `Market Pulse AI.dc.html` locally.

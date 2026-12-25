# Market Pulse AI — start here

A trading-bot dashboard (MT5 / MT4 / Bybit / BingX) plus a Python "bridge" that connects it to your account.
Without the bridge the dashboard runs on **simulated data**; only the TradingView chart and clock are live.

---

## 1. What's in this folder

| File / folder | What it is |
| --- | --- |
| `Market Pulse AI v2.dc.html` | The dashboard (open this one) |
| `Market Pulse AI.dc.html` | Older v1 dashboard |
| `market-feed.js`, `support.js`, `_ds/` | Files the dashboard needs — keep them next to the HTML |
| `bridge/` | Python bridge: MT5, MT4 (MetaApi), Bybit, BingX, strategies, risk checks |
| `bridge/README.md` | Full bridge manual (safety, risk settings, SMC strategy, troubleshooting) |
| `START-DASHBOARD.bat` / `.sh` | Opens the dashboard in your browser |
| `START-BRIDGE.bat` / `.sh` | Installs the Python packages and starts the bridge |

Keep the folder structure as-is. Moving the HTML away from `support.js`, `market-feed.js` or `_ds/` breaks it.

---

## 2. Install Python (one time)

**Windows**
1. Go to https://www.python.org/downloads/ and download **Python 3.11 or 3.12 (64-bit)**.
2. Run the installer. On the first screen **tick "Add python.exe to PATH"**, then click *Install Now*.
3. Check it worked: open *Command Prompt* and type `python --version`. You should see `-.
   - If Windows opens the Microsoft Store instead: Settings → Apps → Advanced app settings → App execution aliases → turn off the two "python" entries, then reopen Command Prompt.

**macOS**
1. Download the macOS installer from https://www.python.org/downloads/ and run it.
2. Check: open *Terminal* and type `python3 --version`.
3. Note: MT5 "this PC" mode needs Windows. On a Mac, use **MT4 / MT5 cloud (MetaApi)** or **Bybit / BingX**.

---

## 3. Start the dashboard (simulated data)

**Windows:** double-click `START-DASHBOARD.bat`.
**macOS / Linux:** in Terminal, `cd` into this folder and run `sh START-DASHBOARD.sh`.

This runs a tiny local web server and opens
`http://localhost:5500/Market%20Pulse%20AI%20v2.dc.html`.
Keep that window open while you use the dashboard.

Why not just double-click the HTML? Browsers block some files when a page is opened straight from disk, so it may load blank. The local server avoids that.

Manual alternative: open a terminal in this folder and run
`python -m http.server 5500` (Mac: `python3 -m http.server 5500`), then open the address above.

You need internet for the TradingView chart and fonts.

---

## 4. Connect a real account (demo first!)

### MT5 on your Windows PC
1. Install MetaTrader 5, log in to a **demo** account, and click **Algo Trading** in the toolbar so it turns green.
2. Double-click `START-BRIDGE.bat`. The first run installs the packages (takes a minute).
3. The window prints:
   ```
   Bridge address: localhost:8000
   Pairing code:   123456
   ```
4. In the dashboard, click the **connection pill** (top bar) → enter `localhost:8000` and the pairing code → pick **MT5 (this PC)** → enter account number, password and server exactly as in MT5.

### MT4, or MT5 without Windows (MetaApi)
1. Create a free account at https://metaapi.cloud and copy your **API token**.
2. Start the bridge (`START-BRIDGE.bat` or `sh START-BRIDGE.sh`).
3. In the dashboard: connection pill → pair → pick **MT4** or **MT5 cloud** → paste the token, then account number, password and broker server.

### Bybit / BingX
1. On the exchange, create an API key with **read + contract trading only. Never enable withdrawals.** Use **testnet / demo** keys first.
2. Start the bridge.
3. Connection pill → pair → pick **BYBIT** or **BINGX** → paste key + secret → turn on "Testnet / demo keys".

---

## 5. Safety defaults

- The bot starts **disarmed** and in **dry run** — it sends no orders until you turn dry run off and press **RE-ARM BOT**.
- Real-money accounts are refused until you set `"allow_live": true` in `bridge/config.json` and restart the bridge.
- **Kill switch** (hold 1 second) halts the bot and closes positions.
- Your password only goes to the bridge on your own PC. Keep `host` at `127.0.0.1` in `config.json`.
- These strategies are examples, not financial advice. Trading involves risk of loss.

---

## 6. If something doesn't work

| Problem | Fix |
| --- | --- |
| `python` not recognized | Reinstall Python with "Add to PATH" ticked, then open a **new** terminal |
| `pip install` fails on `MetaTrader5` | You need **64-bit** Python on **Windows**. On Mac/Linux it's skipped automatically; use MetaApi |
| Dashboard is blank | Open it through `START-DASHBOARD` (http://localhost:5500), not by double-clicking the HTML |
| "Port already in use" | Something else is using 5500 or 8000. Close it, or change the port in the start script / `bridge/config.json` |
| Dashboard can't reach bridge | Use `localhost`, not your LAN IP; make sure the bridge window is still open |
| MT5 login fails | Check the server name matches MT5 exactly; make sure Algo Trading is on |
| Chart prices differ slightly from MT5 | Settings → TradingView chart source → pick your broker, set timezone to broker server time |

More detail: `bridge/README.md`.

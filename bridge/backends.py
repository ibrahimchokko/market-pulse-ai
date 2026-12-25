"""Broker backends for the Market Pulse AI bridge.

`mt5` (exported below) is a proxy with the same surface as the official MetaTrader5 package,
so the bridge code stays identical whichever platform is active:

  * "mt5"      local MetaTrader 5 terminal on this Windows PC (official MetaTrader5 package)
  * "metaapi"  MT4 or MT5 account in the cloud via MetaApi (metaapi.cloud): login + password +
               broker server, no terminal needed, runs on Windows, macOS or Linux

MetaApi is asynchronous; MetaApiBackend keeps caches that a background task refreshes, and its
sync getters read those caches (None until the first refresh, which the bridge already handles).
Orders are queued on the event loop and reported back through the `on_trade` callback.
"""
import asyncio
import logging
import time
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace as NS

log = logging.getLogger("bridge.backend")

try:
    import MetaTrader5 as _mt5
    MT5_AVAILABLE = True
except Exception:
    _mt5 = None
    MT5_AVAILABLE = False


class C:
    """MetaTrader 5 constant values (identical to the official package)."""
    TIMEFRAME_M1, TIMEFRAME_M5, TIMEFRAME_M15, TIMEFRAME_M30 = 1, 5, 15, 30
    TIMEFRAME_H1, TIMEFRAME_H4, TIMEFRAME_D1, TIMEFRAME_W1 = 16385, 16388, 16408, 32769
    ORDER_TYPE_BUY, ORDER_TYPE_SELL = 0, 1
    TRADE_ACTION_DEAL, TRADE_ACTION_SLTP = 1, 6
    ORDER_FILLING_FOK, ORDER_FILLING_IOC, ORDER_FILLING_RETURN = 0, 1, 2
    ORDER_TIME_GTC = 0
    DEAL_ENTRY_IN, DEAL_ENTRY_OUT, DEAL_ENTRY_INOUT, DEAL_ENTRY_OUT_BY = 0, 1, 2, 3
    DEAL_TYPE_BUY, DEAL_TYPE_SELL = 0, 1
    TRADE_RETCODE_PLACED, TRADE_RETCODE_DONE = 10008, 10009
    ACCOUNT_TRADE_MODE_DEMO, ACCOUNT_TRADE_MODE_CONTEST, ACCOUNT_TRADE_MODE_REAL = 0, 1, 2
    ACCOUNT_MARGIN_MODE_RETAIL_NETTING, ACCOUNT_MARGIN_MODE_EXCHANGE, ACCOUNT_MARGIN_MODE_RETAIL_HEDGING = 0, 1, 2


TF_NAME = {C.TIMEFRAME_M1: "1m", C.TIMEFRAME_M5: "5m", C.TIMEFRAME_M15: "15m", C.TIMEFRAME_M30: "30m",
           C.TIMEFRAME_H1: "1h", C.TIMEFRAME_H4: "4h", C.TIMEFRAME_D1: "1d", C.TIMEFRAME_W1: "1w"}
TF_SEC = {C.TIMEFRAME_M1: 60, C.TIMEFRAME_M5: 300, C.TIMEFRAME_M15: 900, C.TIMEFRAME_M30: 1800,
          C.TIMEFRAME_H1: 3600, C.TIMEFRAME_H4: 14400, C.TIMEFRAME_D1: 86400, C.TIMEFRAME_W1: 604800}
REASON = {"DEAL_REASON_CLIENT": 0, "DEAL_REASON_MOBILE": 1, "DEAL_REASON_WEB": 2, "DEAL_REASON_EXPERT": 3,
          "DEAL_REASON_SL": 4, "DEAL_REASON_TP": 5, "DEAL_REASON_SO": 6}


def _ts(v):
    if v is None:
        return 0
    if isinstance(v, (int, float)):
        return int(v)
    if isinstance(v, str):
        v = datetime.fromisoformat(v.replace("Z", "+00:00"))
    if v.tzinfo is None:
        v = v.replace(tzinfo=timezone.utc)
    return int(v.timestamp())


def _merge_bars(old, new, keep=1500):
    """Merges freshly fetched bars into the cached series by bar time (newer values win)."""
    by = {r["time"]: r for r in old or []}
    by.update({r["time"]: r for r in new})
    return [by[t] for t in sorted(by)][-keep:]


class NullBackend:
    name = "none"

    def __getattr__(self, k):
        if k.isupper():
            return getattr(C, k)
        return lambda *a, **kw: None if k != "initialize" else False


class MetaApiBackend:
    """MT4/MT5 via MetaApi cloud. Requires `pip install metaapi-cloud-sdk` and a MetaApi token."""
    name = "metaapi"

    def __init__(self, token, account_id=None, region=None, on_trade=None):
        self.token, self.account_id, self.region, self.on_trade = token, account_id, region, on_trade
        self.api = self.account = self.conn = None
        self.server_offset = 0
        self._acc = self._spec = None
        self._specs, self._prices, self._positions, self._deals = {}, {}, [], []
        self._symbols, self._watch, self._candles, self._want = [], set(), {}, {}  # _want: (symbol, tf) -> bars needed
        self._ok, self._err, self._task = False, None, None
        self.platform = "mt5"

    # ---- lifecycle (async) ----
    async def start(self, login=None, password=None, server=None, platform="mt5", magic=0, progress=None):
        try:
            from metaapi_cloud_sdk import MetaApi
        except ImportError:
            raise RuntimeError("Install the MetaApi SDK: pip install metaapi-cloud-sdk")
        say = progress or (lambda *_: None)
        self.platform = platform
        self.api = MetaApi(self.token, {"region": self.region} if self.region else {})
        if not self.account_id:
            if not (login and password and server):
                raise RuntimeError("Account number, password and server are required")
            say("login", f"Registering {platform.upper()} account {login} on {server}")
            acc = await self.api.metatrader_account_api.create_account({
                "name": f"Market Pulse {login}", "type": "cloud-g2", "login": str(login), "password": password,
                "server": server, "platform": platform, "magic": int(magic), "application": "MetaApi",
                "quoteStreamingIntervalInSeconds": 1})
            self.account_id = acc.id
        self.account = await self.api.metatrader_account_api.get_account(self.account_id)
        if self.account.state not in ("DEPLOYING", "DEPLOYED"):
            say("login", "Starting the cloud terminal")
            await self.account.deploy()
        say("login", f"Connecting to {getattr(self.account, 'server', server) or 'broker'}")
        await self.account.wait_connected()
        self.conn = self.account.get_rpc_connection()
        await self.conn.connect()
        say("syncing", "Synchronising positions and history")
        await self.conn.wait_synchronized()
        self.platform = getattr(self.account, "platform", platform) or platform
        await self._refresh_core()
        try:
            self._symbols = list(await self.conn.get_symbols())
        except Exception:
            self._symbols = []
        self._ok = True
        self._task = asyncio.ensure_future(self._loop())
        return self.account_id

    async def stop(self):
        self._ok = False
        if self._task:
            self._task.cancel()
        try:
            if self.conn:
                await self.conn.close()
        except Exception:
            pass

    async def _refresh_core(self):
        self._acc = await self.conn.get_account_information()
        self._positions = await self.conn.get_positions()

    async def _loop(self):
        n = 0
        while self._ok:
            try:
                await self._refresh_core()
                for s in list(self._watch):
                    try:
                        p = await self.conn.get_symbol_price(s)
                        self._prices[s] = p
                        if "time" in p:
                            d = _ts(p.get("brokerTime") or p["time"]) - _ts(p["time"]) if p.get("brokerTime") else 0
                            self.server_offset = round(d / 1800) * 1800 if d else self.server_offset
                        if s not in self._specs:
                            self._specs[s] = await self.conn.get_symbol_specification(s)
                    except Exception as e:
                        log.debug("price %s: %s", s, e)
                if n % 5 == 0:
                    for (s, tf), need in list(self._want.items()):
                        have = len((self._candles.get((s, tf)) or ([],))[0])
                        await self._fetch_candles(s, tf, need if have < need else 50)  # full history once, then just the latest bars
                if n % 30 == 0:
                    end = datetime.now(timezone.utc) + timedelta(days=1)
                    self._deals = await self.conn.get_deals_by_time_range(end - timedelta(days=32), end)
                    if isinstance(self._deals, dict):
                        self._deals = self._deals.get("deals", [])
                n += 1
            except Exception as e:
                self._err = str(e)
                log.info("MetaApi refresh failed: %s", e)
            await asyncio.sleep(1)

    async def _fetch_candles(self, symbol, tf, count):
        try:
            rows = await self.account.get_historical_candles(symbol, TF_NAME[tf], None, max(count, 50))
            new = [{"time": _ts(r["time"]) + self.server_offset, "open": r["open"], "high": r["high"], "low": r["low"], "close": r["close"]} for r in rows]
            old = (self._candles.get((symbol, tf)) or ([],))[0]
            self._candles[(symbol, tf)] = (_merge_bars(old, new), time.time())
        except Exception as e:
            log.debug("candles %s %s: %s", symbol, tf, e)

    # ---- MetaTrader5-compatible sync surface ----
    def __getattr__(self, k):
        if k.isupper():
            return getattr(C, k)
        raise AttributeError(k)

    def initialize(self, **kw):
        return self._ok

    def shutdown(self):
        if self._ok:
            asyncio.ensure_future(self.stop())

    def last_error(self):
        return (1, self._err or "")

    def terminal_info(self):
        if not self._ok:
            return None
        return NS(name=f"MetaApi cloud {self.platform.upper()}", build=0, connected=True, trade_allowed=True, commondata_path="")

    def account_info(self):
        a = self._acc
        if not a:
            return None
        typ = str(a.get("type", "")).upper()
        demo = "DEMO" in typ or "CONTEST" in typ  # anything unrecognised counts as real money (fails safe)
        mm = str(a.get("marginMode", "")).upper()
        margin_mode = C.ACCOUNT_MARGIN_MODE_RETAIL_NETTING if "NETTING" in mm else C.ACCOUNT_MARGIN_MODE_EXCHANGE if "EXCHANGE" in mm \
            else C.ACCOUNT_MARGIN_MODE_RETAIL_HEDGING  # MT4 has no margin mode and always hedges
        return NS(login=a.get("login"), server=a.get("server", ""), name=a.get("name", ""), balance=a.get("balance", 0.0),
                  equity=a.get("equity", 0.0), margin=a.get("margin", 0.0), margin_free=a.get("freeMargin", 0.0),
                  margin_level=a.get("marginLevel") or 0.0, currency=a.get("currency", "USD"), margin_mode=margin_mode,
                  trade_mode=C.ACCOUNT_TRADE_MODE_DEMO if demo else C.ACCOUNT_TRADE_MODE_REAL, trade_expert=a.get("tradeAllowed", True))

    def symbols_get(self):
        return [NS(name=s, description="", path="", digits=(self._specs.get(s) or {}).get("digits", 5),
                   trade_contract_size=(self._specs.get(s) or {}).get("contractSize", 100000), visible=s in self._watch, trade_calc_mode=0)
                for s in self._symbols]

    def symbol_select(self, s, enable=True):
        self._watch.add(s) if enable else self._watch.discard(s)
        return True

    def symbol_info(self, s):
        sp, p = self._specs.get(s), self._prices.get(s)
        self._watch.add(s)
        if not sp:
            return None
        digits = sp.get("digits", 5)
        tick = sp.get("tickSize") or 10 ** -digits
        spread = int(round((p["ask"] - p["bid"]) / (10 ** -digits))) if p else 0
        tv = (p or {}).get("lossTickValue") or (p or {}).get("profitTickValue") or tick * sp.get("contractSize", 1)
        return NS(name=s, digits=digits, trade_contract_size=sp.get("contractSize", 1), volume_min=sp.get("minVolume", 0.01),
                  volume_max=sp.get("maxVolume", 100), volume_step=sp.get("volumeStep", 0.01), trade_tick_size=tick,
                  trade_tick_value=tv, spread=spread, filling_mode=1, visible=True, description=sp.get("description", ""), path="")

    def symbol_info_tick(self, s):
        self._watch.add(s)
        p = self._prices.get(s)
        return NS(bid=p["bid"], ask=p["ask"], time=_ts(p.get("time")) + self.server_offset) if p else None

    def copy_rates_from_pos(self, s, tf, start, count):
        need = count + start
        if self._want.get((s, tf), 0) < need:
            self._want[(s, tf)] = need
            asyncio.ensure_future(self._fetch_candles(s, tf, need))
        hit = self._candles.get((s, tf))
        if not hit:
            return None
        rows = hit[0][: len(hit[0]) - start] if start else hit[0]
        return rows[-count:]

    def positions_get(self, ticket=None):
        out = []
        for p in self._positions or []:
            pid = int(p["id"]) if str(p["id"]).isdigit() else p["id"]
            if ticket is not None and str(pid) != str(ticket):
                continue
            out.append(NS(ticket=pid, symbol=p["symbol"], type=0 if p["type"].endswith("BUY") else 1, volume=p["volume"],
                          price_open=p["openPrice"], price_current=p.get("currentPrice", p["openPrice"]), sl=p.get("stopLoss") or 0,
                          tp=p.get("takeProfit") or 0, profit=p.get("profit", 0.0), swap=p.get("swap", 0.0), magic=p.get("magic", 0),
                          time=_ts(p.get("time")) + self.server_offset))
        return tuple(out)

    def _deal(self, d):
        et = {"DEAL_ENTRY_IN": 0, "DEAL_ENTRY_OUT": 1, "DEAL_ENTRY_INOUT": 2, "DEAL_ENTRY_OUT_BY": 3}.get(d.get("entryType"), -1)
        typ = 0 if d.get("type") == "DEAL_TYPE_BUY" else 1 if d.get("type") == "DEAL_TYPE_SELL" else 2
        pid = d.get("positionId")
        return NS(position_id=int(pid) if pid and str(pid).isdigit() else (pid or 0), entry=et, type=typ, volume=d.get("volume", 0),
                  price=d.get("price", 0), profit=d.get("profit", 0.0), commission=d.get("commission", 0.0), swap=d.get("swap", 0.0),
                  fee=0.0, magic=d.get("magic", 0), time=_ts(d.get("time")) + self.server_offset,
                  reason=REASON.get(d.get("reason"), 0), comment=d.get("comment", ""), symbol=d.get("symbol", ""))

    def history_deals_get(self, *a, position=None, **kw):
        ds = [self._deal(d) for d in self._deals or [] if d.get("type") in ("DEAL_TYPE_BUY", "DEAL_TYPE_SELL")]
        if position is not None:
            ds = [d for d in ds if str(d.position_id) == str(position)]
        return tuple(ds)

    def history_orders_get(self, *a, **kw):
        return ()

    def order_send(self, req):
        if not self._ok:
            return None
        asyncio.ensure_future(self._send(req))
        return NS(retcode=C.TRADE_RETCODE_PLACED, comment="queued to MetaApi")

    async def _send(self, req):
        try:
            opts = {"comment": req.get("comment", "")[:26]}
            if req["action"] == C.TRADE_ACTION_SLTP:
                r = await self.conn.modify_position(str(req["position"]), req.get("sl") or None, req.get("tp") or None)
            elif req.get("position"):
                r = await self.conn.close_position(str(req["position"]), opts)
            elif req["type"] == C.ORDER_TYPE_BUY:
                if req.get("magic"):
                    opts["magic"] = int(req["magic"])  # per-strategy id; without it MetaApi uses the account default
                r = await self.conn.create_market_buy_order(req["symbol"], req["volume"], req.get("sl") or None, req.get("tp") or None, opts)
            else:
                if req.get("magic"):
                    opts["magic"] = int(req["magic"])
                r = await self.conn.create_market_sell_order(req["symbol"], req["volume"], req.get("sl") or None, req.get("tp") or None, opts)
            if self.on_trade:
                self.on_trade(True, req, r)
        except Exception as e:
            if self.on_trade:
                self.on_trade(False, req, str(e))


CCXT_TF = {C.TIMEFRAME_M1: "1m", C.TIMEFRAME_M5: "5m", C.TIMEFRAME_M15: "15m", C.TIMEFRAME_M30: "30m",
           C.TIMEFRAME_H1: "1h", C.TIMEFRAME_H4: "4h", C.TIMEFRAME_D1: "1d", C.TIMEFRAME_W1: "1w"}


class CcxtBackend:
    """Bybit / BingX USDT perpetuals through CCXT (pip install ccxt), API key + secret.

    Symbols are exposed under the dashboard's canonical names (BTCUSD = BTC/USDT perpetual),
    'lots' are contracts (base units for both exchanges). Exchanges have no magic numbers, so
    the backend tags positions it opened itself and persists those tags plus synthesised
    open/close deals to `tags_path`, which keeps History and per-strategy stats working.
    """
    name = "ccxt"

    def __init__(self, exchange, key, secret, password=None, demo=False, leverage=5, on_trade=None, tags_path=None):
        self.exchange, self.key, self.secret, self.password, self.demo = exchange, key, secret, password, demo
        self.leverage, self.on_trade, self.tags_path = int(leverage), on_trade, tags_path
        self.ex, self._ok, self._err, self._task = None, False, None, None
        self._mk, self._ticks, self._ohlc, self._want, self._watch = {}, {}, {}, {}, set()  # _want: (symbol, tf) -> bars needed
        self._bal, self._pos, self._lev_set = None, {}, set()
        self._tags = {"next": 900000001, "open": {}, "deals": [], "pending": {}}
        self._load_tags()

    def _load_tags(self):
        import json, os
        if self.tags_path and os.path.exists(self.tags_path):
            try:
                with open(self.tags_path) as f:
                    self._tags.update(json.load(f))
            except Exception:
                pass

    def _save_tags(self):
        import json
        if self.tags_path:
            self._tags["deals"] = self._tags["deals"][-2000:]
            with open(self.tags_path, "w") as f:
                json.dump(self._tags, f)

    async def start(self, progress=None):
        try:
            import ccxt.async_support as ccxt
        except ImportError:
            raise RuntimeError("Install CCXT: pip install ccxt")
        say = progress or (lambda *_: None)
        cls = getattr(ccxt, self.exchange, None)
        if cls is None:
            raise RuntimeError(f"CCXT has no exchange called {self.exchange}")
        opts = {"apiKey": self.key, "secret": self.secret, "enableRateLimit": True, "options": {"defaultType": "swap"}}
        if self.password:
            opts["password"] = self.password
        self.ex = cls(opts)
        if self.demo:
            try:
                self.ex.set_sandbox_mode(True)
            except Exception:
                raise RuntimeError(f"{self.exchange} has no testnet in CCXT. Use a sub-account with small funds instead.")
        say("login", f"Loading {self.exchange.upper()} perpetual markets")
        markets = await self.ex.load_markets()
        for m in markets.values():
            if m.get("swap") and m.get("linear") and m.get("quote") == "USDT" and m.get("settle") == "USDT" and m.get("active", True):
                self._mk[m["base"] + "USD"] = m
        say("login", "Checking API key permissions")
        self._bal = await self.ex.fetch_balance()
        await self._refresh_positions()
        self._ok = True
        self._task = asyncio.ensure_future(self._loop())
        return True

    async def stop(self):
        self._ok = False
        if self._task:
            self._task.cancel()
        try:
            if self.ex:
                await self.ex.close()
        except Exception:
            pass

    async def _refresh_positions(self):
        rows = await self.ex.fetch_positions()
        now, seen = time.time(), {}
        for p in rows:
            amt = float(p.get("contracts") or 0)
            if amt <= 0 or p["symbol"] not in {m["symbol"] for m in self._mk.values()}:
                continue
            canon = next(k for k, m in self._mk.items() if m["symbol"] == p["symbol"])
            side = 0 if p.get("side") == "long" else 1
            key = f"{canon}|{side}"
            o = self._tags["open"].get(key)
            if not o:
                pend = self._tags["pending"].pop(key, None)
                o = {"ticket": self._tags["next"], "magic": (pend or {}).get("magic", 0), "comment": (pend or {}).get("comment", ""),
                     "time": int((p.get("timestamp") or now * 1000) / 1000), "price": float(p.get("entryPrice") or 0), "volume": amt}
                self._tags["next"] += 1
                self._tags["open"][key] = o
                self._tags["deals"].append({"position_id": o["ticket"], "entry": C.DEAL_ENTRY_IN, "type": side, "volume": amt, "price": o["price"],
                                            "profit": 0.0, "commission": 0.0, "swap": 0.0, "magic": o["magic"], "time": o["time"], "reason": 3 if o["magic"] else 0,
                                            "comment": o["comment"], "symbol": canon})
                self._save_tags()
            o["volume"] = amt
            seen[key] = {"ticket": o["ticket"], "symbol": canon, "type": side, "volume": amt, "price_open": float(p.get("entryPrice") or o["price"]),
                         "price_current": float(p.get("markPrice") or 0), "sl": float(p.get("stopLossPrice") or 0), "tp": float(p.get("takeProfitPrice") or 0),
                         "profit": float(p.get("unrealizedPnl") or 0), "swap": 0.0, "magic": o["magic"], "time": o["time"]}
        for key, last in list(self._pos.items()):
            if key not in seen and key in self._tags["open"]:
                o = self._tags["open"].pop(key)
                exit_px, pnl = last["price_current"], last["profit"]
                try:
                    if self.ex.has.get("fetchPositionsHistory"):
                        hist = await self.ex.fetch_positions_history([self._mk[last["symbol"]]["symbol"]], int(o["time"] * 1000), 5)
                        if hist:
                            h = hist[-1]
                            pnl = float(h.get("realizedPnl") or pnl)
                            exit_px = float((h.get("info") or {}).get("avgExitPrice") or h.get("markPrice") or exit_px)
                except Exception:
                    pass
                reason = 4 if last["sl"] and abs(exit_px - last["sl"]) <= abs(last["price_open"] - last["sl"]) * 0.15 else \
                         5 if last["tp"] and abs(exit_px - last["tp"]) <= abs(last["tp"] - last["price_open"]) * 0.15 else 0
                self._tags["deals"].append({"position_id": o["ticket"], "entry": C.DEAL_ENTRY_OUT, "type": 1 - last["type"], "volume": last["volume"], "price": exit_px,
                                            "profit": round(pnl, 4), "commission": 0.0, "swap": 0.0, "magic": o["magic"], "time": int(now), "reason": reason,
                                            "comment": "", "symbol": last["symbol"]})
                self._save_tags()
        self._pos = seen

    async def _loop(self):
        n = 0
        while self._ok:
            try:
                await self._refresh_positions()
                for s in list(self._watch):
                    m = self._mk.get(s)
                    if m:
                        self._ticks[s] = await self.ex.fetch_ticker(m["symbol"])
                if n % 3 == 0:
                    self._bal = await self.ex.fetch_balance()
                if n % 5 == 0:
                    for (s, tf), need in list(self._want.items()):
                        have = len(self._ohlc.get((s, tf)) or [])
                        await self._fetch_ohlc(s, tf, need if have < need else 50)  # full history once, then just the latest bars
                n += 1
                self._err = None
            except Exception as e:
                self._err = str(e)
                log.info("%s refresh failed: %s", self.exchange, e)
                await asyncio.sleep(3)
            await asyncio.sleep(1)

    async def _fetch_ohlc(self, s, tf, count):
        m = self._mk.get(s)
        if not m or tf not in CCXT_TF:
            return
        try:
            rows = await self.ex.fetch_ohlcv(m["symbol"], CCXT_TF[tf], None, min(max(count, 50), 1000))
            new = [{"time": int(r[0] / 1000), "open": r[1], "high": r[2], "low": r[3], "close": r[4], "tick_volume": r[5]} for r in rows]
            self._ohlc[(s, tf)] = _merge_bars(self._ohlc.get((s, tf)), new)
        except Exception as e:
            log.debug("ohlcv %s: %s", s, e)

    def __getattr__(self, k):
        if k.isupper():
            return getattr(C, k)
        raise AttributeError(k)

    def initialize(self, **kw):
        return self._ok

    def shutdown(self):
        if self._ok:
            asyncio.ensure_future(self.stop())

    def last_error(self):
        return (1, self._err or "")

    def terminal_info(self):
        if not self._ok:
            return None
        return NS(name=f"{self.exchange.upper()} USDT perpetuals" + (" (testnet)" if self.demo else ""), build=0, connected=True, trade_allowed=True, commondata_path="")

    def account_info(self):
        b = self._bal
        if not b:
            return None
        u = b.get("USDT") or {}
        total, free, used = float(u.get("total") or 0), float(u.get("free") or 0), float(u.get("used") or 0)
        upnl = sum(p["profit"] for p in self._pos.values())
        return NS(login=f"{self.exchange.upper()} · {self.key[:4]}…{self.key[-3:]}", server=self.exchange + ("-testnet" if self.demo else ""),
                  name="API key", balance=total, equity=total + upnl, margin=used, margin_free=free, margin_level=(total + upnl) / used * 100 if used else 0.0,
                  margin_mode=C.ACCOUNT_MARGIN_MODE_RETAIL_NETTING,  # one-way mode: one net position per symbol
                  currency="USDT", trade_mode=C.ACCOUNT_TRADE_MODE_DEMO if self.demo else C.ACCOUNT_TRADE_MODE_REAL, trade_expert=True)

    def _digits(self, m):
        import math
        p = (m.get("precision") or {}).get("price") or 0.01
        return max(0, int(round(-math.log10(p)))) if p < 1 else 0

    def symbols_get(self):
        return [NS(name=k, description=f"{m['base']}/USDT perpetual", path="Crypto\\Perpetual", digits=self._digits(m), trade_contract_size=m.get("contractSize") or 1,
                   visible=k in self._watch, trade_calc_mode=2) for k, m in self._mk.items()]

    def symbol_select(self, s, enable=True):
        if s in self._mk:
            self._watch.add(s) if enable else self._watch.discard(s)
        return s in self._mk

    def symbol_info(self, s):
        m = self._mk.get(s)
        if not m:
            return None
        self._watch.add(s)
        prec, lim = m.get("precision") or {}, m.get("limits") or {}
        tick = prec.get("price") or 10 ** -self._digits(m)
        step = prec.get("amount") or 0.001
        cs = m.get("contractSize") or 1
        t = self._ticks.get(s) or {}
        spread = int(round(((t.get("ask") or 0) - (t.get("bid") or 0)) / tick)) if t.get("ask") and t.get("bid") else 0
        return NS(name=s, digits=self._digits(m), trade_contract_size=cs, volume_min=(lim.get("amount") or {}).get("min") or step,
                  volume_max=(lim.get("amount") or {}).get("max") or 1e9, volume_step=step, trade_tick_size=tick, trade_tick_value=tick * cs,
                  spread=spread, filling_mode=1, visible=True, description=f"{m['base']}/USDT perpetual", path="Crypto\\Perpetual")

    def symbol_info_tick(self, s):
        self.symbol_select(s, True)
        t = self._ticks.get(s)
        if not t or not t.get("bid"):
            return None
        return NS(bid=float(t["bid"]), ask=float(t["ask"]), time=int((t.get("timestamp") or time.time() * 1000) / 1000))

    def copy_rates_from_pos(self, s, tf, start, count):
        need = count + start
        if s in self._mk and self._want.get((s, tf), 0) < need:
            self._want[(s, tf)] = need
            asyncio.ensure_future(self._fetch_ohlc(s, tf, need))
        rows = self._ohlc.get((s, tf))
        if not rows:
            return None
        rows = rows[: len(rows) - start] if start else rows
        return rows[-count:]

    def positions_get(self, ticket=None):
        return tuple(NS(**p) for p in self._pos.values() if ticket is None or str(p["ticket"]) == str(ticket))

    def history_deals_get(self, *a, position=None, **kw):
        ds = [NS(fee=0.0, **d) for d in self._tags["deals"]]
        if position is not None:
            ds = [d for d in ds if str(d.position_id) == str(position)]
        return tuple(ds)

    def history_orders_get(self, *a, **kw):
        return ()

    def order_send(self, req):
        if not self._ok:
            return None
        asyncio.ensure_future(self._send(req))
        return NS(retcode=C.TRADE_RETCODE_PLACED, comment=f"queued to {self.exchange}")

    def _find(self, ticket):
        return next(((k, p) for k, p in self._pos.items() if str(p["ticket"]) == str(ticket)), (None, None))

    async def _send(self, req):
        try:
            if req["action"] == C.TRADE_ACTION_SLTP:
                key, p = self._find(req["position"])
                if not p:
                    raise RuntimeError("position not found")
                sym = self._mk[p["symbol"]]["symbol"]
                if self.exchange == "bybit":
                    r = await self.ex.private_post_v5_position_trading_stop({"category": "linear", "symbol": self._mk[p["symbol"]]["id"], "positionIdx": 0,
                        "stopLoss": str(req.get("sl") or 0), "takeProfit": str(req.get("tp") or 0), "tpslMode": "Full"})
                else:
                    for o in await self.ex.fetch_open_orders(sym):
                        if o.get("reduceOnly") or o.get("stopPrice") or o.get("triggerPrice"):
                            await self.ex.cancel_order(o["id"], sym)
                    opp = "sell" if p["type"] == 0 else "buy"
                    if req.get("sl"):
                        await self.ex.create_order(sym, "market", opp, p["volume"], None, {"stopLossPrice": req["sl"], "reduceOnly": True})
                    if req.get("tp"):
                        await self.ex.create_order(sym, "market", opp, p["volume"], None, {"takeProfitPrice": req["tp"], "reduceOnly": True})
                    r = "ok"
            elif req.get("position"):
                key, p = self._find(req["position"])
                if not p:
                    raise RuntimeError("position not found")
                r = await self.ex.create_order(self._mk[p["symbol"]]["symbol"], "market", "sell" if p["type"] == 0 else "buy", p["volume"], None, {"reduceOnly": True})
            else:
                canon, m = req["symbol"], self._mk[req["symbol"]]
                side = "buy" if req["type"] == C.ORDER_TYPE_BUY else "sell"
                if canon not in self._lev_set:
                    try:
                        await self.ex.set_leverage(self.leverage, m["symbol"], {"side": "BOTH"} if self.exchange == "bingx" else {})
                    except Exception as e:
                        log.info("set_leverage %s: %s", canon, e)
                    self._lev_set.add(canon)
                params = {}
                if req.get("sl"):
                    params["stopLoss"] = {"triggerPrice": req["sl"]}
                if req.get("tp"):
                    params["takeProfit"] = {"triggerPrice": req["tp"]}
                self._tags["pending"][f"{canon}|{0 if side == 'buy' else 1}"] = {"magic": int(req.get("magic") or 0), "comment": req.get("comment", "")}
                r = await self.ex.create_order(m["symbol"], "market", side, float(self.ex.amount_to_precision(m["symbol"], req["volume"])), None, params)
            if self.on_trade:
                self.on_trade(True, req, r)
        except Exception as e:
            if self.on_trade:
                self.on_trade(False, req, str(e))


class Proxy:
    """`mt5` used by the bridge. Delegates to the active backend; constants always resolve."""
    def __init__(self):
        self._b = _mt5 if MT5_AVAILABLE else NullBackend()
        self.kind = "mt5" if MT5_AVAILABLE else "none"

    def use(self, backend, kind):
        self._b, self.kind = backend, kind

    def use_terminal(self):
        if not MT5_AVAILABLE:
            raise RuntimeError("The MetaTrader5 package needs Windows with a 64-bit Python. Use MT4/MT5 cloud instead.")
        self._b, self.kind = _mt5, "mt5"

    @property
    def backend(self):
        return self._b

    def __getattr__(self, k):
        b = self.__dict__.get("_b")
        if b is not None:
            try:
                return getattr(b, k)
            except AttributeError:
                pass
        if k.isupper():
            return getattr(C, k)
        raise AttributeError(k)


mt5 = Proxy()

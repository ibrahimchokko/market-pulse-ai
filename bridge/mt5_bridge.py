#!/usr/bin/env python3
"""
Market Pulse AI - MetaTrader 5 bridge and trading bot.

Runs on the Windows machine with a logged-in MT5 terminal. Executes the strategies in
strategies.py, pulls a real economic calendar and RSS headlines, and streams everything to
the dashboard over ws://HOST:PORT/stream?token=... (protocol: top of market-feed.js).

Safety defaults: starts DISARMED and in DRY RUN; real-money accounts are refused unless
"allow_live": true in config.json; every connection must present the access token.
"""
import argparse
import asyncio
import csv
import io
import json
import logging
import math
import os
import re
import secrets
import time
import urllib.request
import xml.etree.ElementTree as ET
import zipfile
from datetime import datetime, timedelta, timezone
from email.utils import parsedate_to_datetime
from pathlib import Path
from types import SimpleNamespace as NS
from urllib.parse import parse_qs, urlencode, urlparse

from backends import MT5_AVAILABLE, CcxtBackend, MetaApiBackend, mt5

CRYPTO_PLATFORMS = {"bybit": "Bybit", "bingx": "BingX"}
import websockets

from strategies import HTF_OF, STRATEGIES, TF_MINUTES, Bars, clamp, compute_signal, split_symbol

log = logging.getLogger("bridge")
HERE = Path(__file__).resolve().parent

TF = {"M1": mt5.TIMEFRAME_M1, "M5": mt5.TIMEFRAME_M5, "M15": mt5.TIMEFRAME_M15, "M30": mt5.TIMEFRAME_M30,
      "H1": mt5.TIMEFRAME_H1, "H4": mt5.TIMEFRAME_H4, "D1": mt5.TIMEFRAME_D1, "W1": mt5.TIMEFRAME_W1}
DEAL_REASON = {0: "MANUAL", 1: "MOBILE", 2: "WEB", 3: "BOT EXIT", 4: "SL", 5: "TP", 6: "STOP OUT", 7: "ROLLOVER", 8: "MARGIN", 9: "SPLIT"}
OK_CODES = {getattr(mt5, "TRADE_RETCODE_DONE", 10009), getattr(mt5, "TRADE_RETCODE_PLACED", 10008), 10010}
MANUAL_OFFSET = 9

CUR_WORDS = {
    "USD": ["dollar", " fed ", "fed's", "fomc", "powell", "treasur", " us ", "u.s.", "nonfarm", "payroll", "wall street"],
    "EUR": ["euro", "ecb", "lagarde", "german", "bund", "eurozone"],
    "GBP": ["pound", "sterling", " boe", "bank of england", " uk ", "britain", "gilt"],
    "JPY": [" yen", " boj", "bank of japan", "japan"],
    "AUD": ["aussie", " rba", "australia"],
    "NZD": ["kiwi", "rbnz", "new zealand"],
    "CAD": ["loonie", " boc", "bank of canada", "canada"],
    "CHF": ["franc", " snb", "swiss"],
    "XAU": [" gold", "bullion"],
    "XAG": ["silver"],
    "BTC": ["bitcoin", " btc", "crypto"],
    "ETH": ["ether ", "ethereum"],
}
HIGH_WORDS = ["cpi", "inflation", "payroll", "nfp", "rate decision", "rate cut", "rate hike", "fomc", "gdp", "jobs report", "unemployment"]
MED_WORDS = ["pmi", "retail sales", "central bank", "minutes", "ecb", "boe", "boj", "fed ", "yields", "ism"]
BULL = ["beat", "rise", "rising", "surge", "jump", "gain", "strong", "hawkish", "higher", "rally", "upbeat", "record high", "climb", "firm"]
BEAR = ["miss", "fall", "drop", "slump", "weak", "dovish", "lower", "decline", "plunge", "slide", "recession", "sell-off", "selloff", "tumble"]


def classify(title):
    t = " " + title.lower() + " "
    cur = next((c for c, ws in CUR_WORDS.items() if any(w in t for w in ws)), None)
    if not cur:
        return None
    imp = "high" if any(w in t for w in HIGH_WORDS) else "med" if any(w in t for w in MED_WORDS) else "low"
    b, s = sum(w in t for w in BULL), sum(w in t for w in BEAR)
    return cur, imp, "bull" if b > s else "bear" if s > b else "neutral"


def http_get(url, timeout=10):
    req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0 (MarketPulseBridge)"})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return r.read()


def fetch_rss(url):
    root, out = ET.fromstring(http_get(url)), []
    for it in root.iter("item"):
        title, pub = (it.findtext("title") or "").strip(), it.findtext("pubDate")
        try:
            ts = parsedate_to_datetime(pub).timestamp() if pub else time.time()
        except Exception:
            ts = time.time()
        if title:
            out.append((title, ts))
    atom = "{http://www.w3.org/2005/Atom}"
    for it in root.iter(atom + "entry"):
        title, upd = (it.findtext(atom + "title") or "").strip(), it.findtext(atom + "updated") or it.findtext(atom + "published")
        try:
            ts = datetime.fromisoformat(upd.replace("Z", "+00:00")).timestamp() if upd else time.time()
        except Exception:
            ts = time.time()
        if title:
            out.append((title, ts))
    return out


def fetch_calendar(url):
    out = []
    for e in json.loads(http_get(url)):
        imp = {"High": "high", "Medium": "med", "Low": "low"}.get(e.get("impact"))
        if not imp:
            continue
        try:
            ts = datetime.fromisoformat(e["date"]).timestamp()
        except Exception:
            continue
        out.append({"id": f"{e.get('country')}-{int(ts)}-{e.get('title')}", "ts": ts, "title": e.get("title", ""),
                    "currency": e.get("country", ""), "impact": imp, "forecast": e.get("forecast") or "—", "previous": e.get("previous") or "—", "actual": None})
    return sorted(out, key=lambda x: x["ts"])


RATE_RE = re.compile(r"interest rate decision|rate decision|cash rate|bank rate|refinancing rate|policy rate|overnight rate|deposit facility rate", re.I)
INVERSE_RE = re.compile(r"unemployment|jobless|claims|continuing", re.I)


def load_mt5_calendar(path, server_offset):
    """Reads the file written by MP_CalendarExport.mq5 (MetaQuotes calendar, server time)."""
    data = json.loads(Path(path).read_text(encoding="utf-8", errors="replace"))
    out = []
    fmtv = lambda v, d: "—" if v is None else f"{v:.{max(0, min(4, d))}f}"
    for e in data.get("events", []):
        imp = {3: "high", 2: "med", 1: "low"}.get(e.get("importance"))
        if not imp:
            continue
        d = int(e.get("digits") or 1)
        out.append({"id": f"mt5-{e['id']}", "ts": e["time"] - server_offset, "title": e.get("name", ""), "currency": e.get("currency", ""),
                    "impact": imp, "forecast": fmtv(e.get("forecast"), d), "previous": fmtv(e.get("previous"), d), "actual": fmtv(e.get("actual"), d) if e.get("actual") is not None else None,
                    "_a": e.get("actual"), "_f": e.get("forecast"), "_p": e.get("previous"), "_imp": e.get("impact", 0)})
    return sorted(out, key=lambda x: x["ts"])


def macro_from_calendar(events, now):
    """Surprise index per currency (actual vs forecast, 7-day half-life) and latest policy rates."""
    acc, rates = {}, {}
    for e in events:
        a, f = e.get("_a"), e.get("_f")
        if a is None or e["ts"] > now:
            continue
        if RATE_RE.search(e["title"]):
            prev = rates.get(e["currency"])
            if not prev or e["ts"] > prev[1]:
                rates[e["currency"]] = (a, e["ts"])
        if f is None or e["impact"] == "low" or now - e["ts"] > 14 * 86400:
            continue
        if e.get("_imp") in (1, 2):
            sign = 1 if e["_imp"] == 1 else -1
        else:
            sign = (1 if a > f else -1 if a < f else 0) * (-1 if INVERSE_RE.search(e["title"]) else 1)
        if not sign:
            continue
        mag = clamp(abs(a - f) / max(abs(f) * 0.1, 1e-6), 0.3, 1.0)
        w = (3 if e["impact"] == "high" else 1.5) * 0.5 ** ((now - e["ts"]) / (7 * 86400))
        s, tot = acc.get(e["currency"], (0.0, 0.0))
        acc[e["currency"]] = (s + sign * mag * w, tot + w)
    surprise = {c: round(clamp(s / max(4.0, tot), -1, 1), 3) for c, (s, tot) in acc.items()}
    return surprise, {c: v[0] for c, v in rates.items()}


_COT_YEARS = {}  # year -> rows; past years never change, so they are downloaded once per run


def _cot_year(year, current):
    """Rows of the CFTC Legacy futures-only annual file (www.cftc.gov/files/dea/history/deacotYYYY.zip).
    The publicreporting.cftc.gov API answers 403 to scripts, so the bridge reads these files instead."""
    if year in _COT_YEARS and not current:
        return _COT_YEARS[year]
    with zipfile.ZipFile(io.BytesIO(http_get(f"https://www.cftc.gov/files/dea/history/deacot{year}.zip", timeout=60))) as z:
        text = z.read(z.namelist()[0]).decode("latin-1")
    rows = []
    for r in csv.DictReader(io.StringIO(text)):
        r = {k.strip(): (v or "").strip() for k, v in r.items() if k}
        rows.append((r.get("CFTC Contract Market Code", ""), r.get("As of Date in Form YYYY-MM-DD", ""),
                     r.get("Noncommercial Positions-Long (All)", "0"), r.get("Noncommercial Positions-Short (All)", "0"), r.get("Open Interest (All)", "0")))
    _COT_YEARS[year] = rows
    return rows


def fetch_cot(codes, weeks=156):
    """CFTC Legacy futures-only, non-commercial (speculator) net per currency + 3-year percentile."""
    inv = {v: k for k, v in codes.items()}
    now = datetime.now(timezone.utc)
    since = (now - timedelta(weeks=weeks + 2)).strftime("%Y-%m-%d")
    rows = []
    for year in range(int(since[:4]), now.year + 1):
        try:
            rows += _cot_year(year, year == now.year)
        except Exception:
            if year == now.year and now.month == 1:
                continue  # the new year's file appears after the first January report
            raise
    series = {}
    for code, date, lng, sht, oi in sorted(rows, key=lambda x: x[1]):
        cur = inv.get(code)
        if cur and date > since:
            try:
                net = float(lng) - float(sht)
                series.setdefault(cur, []).append((date, net, float(oi or 0)))
            except ValueError:
                continue
    out = {}
    for cur, s in series.items():
        nets = [x[1] for x in s]
        last, prev = s[-1], (s[-2] if len(s) > 1 else s[-1])
        pct = 100.0 * sum(1 for v in nets if v <= last[1]) / len(nets)
        out[cur] = {"net": last[1], "chg": last[1] - prev[1], "pct": round(pct, 1), "oiPct": round(last[1] / last[2] * 100, 1) if last[2] else None, "date": last[0]}
    return out


class Myfxbook:
    """Myfxbook Community Outlook (retail positioning). Free API: about 100 calls a day."""
    def __init__(self, email, password):
        self.email, self.password, self.session = email, password, None

    def outlook(self):
        if not self.session:
            r = json.loads(http_get("https://www.myfxbook.com/api/login.json?" + urlencode({"email": self.email, "password": self.password})))
            if r.get("error"):
                raise RuntimeError(r.get("message") or "login failed")
            self.session = r["session"]
        r = json.loads(http_get("https://www.myfxbook.com/api/get-community-outlook.json?" + urlencode({"session": self.session})))
        if r.get("error"):
            self.session = None
            raise RuntimeError(r.get("message") or "outlook failed")
        return {s["name"].upper(): {"long": float(s.get("longPercentage", 0)), "short": float(s.get("shortPercentage", 0)),
                                     "avgLong": s.get("avgLongPrice"), "avgShort": s.get("avgShortPrice"), "positions": s.get("totalPositions")}
                for s in r.get("symbols", [])}


def filling(info):
    fm = info.filling_mode if info else 0
    if fm & 1:
        return mt5.ORDER_FILLING_FOK
    if fm & 2:
        return mt5.ORDER_FILLING_IOC
    return mt5.ORDER_FILLING_RETURN


def category(s):
    p, n = (s.path or "").lower(), s.name.upper()
    if "crypto" in p or n[:3] in ("BTC", "ETH", "LTC", "XRP", "SOL", "ADA", "DOG", "BNB"):
        return "crypto"
    if "metal" in p or n[:3] in ("XAU", "XAG", "XPT", "XPD") or n.startswith(("GOLD", "SILVER")):
        return "metal"
    if "forex" in p or (re.fullmatch(r"[A-Z]{6}", n[:6] or "") and getattr(s, "trade_calc_mode", -1) in (0, 5)):
        return "forex"
    if "energ" in p or "oil" in p or n.startswith(("USOIL", "UKOIL", "WTI", "BRENT", "XTI", "XBR", "XNG", "NGAS", "NATGAS", "CL-", "BRN")):
        return "energy"
    if "ind" in p or "cash" in p or n.startswith(("US500", "US30", "US100", "NAS100", "USTEC", "SPX", "NDX", "DJ30", "GER40", "DE40", "UK100", "JP225", "FRA40", "AUS200")):
        return "index"
    if "stock" in p or "share" in p or "equit" in p or "nasdaq" in p or "nyse" in p or getattr(s, "trade_calc_mode", -1) in (32, 33, 34, 35, 36, 37, 38):
        return "stock"
    return "other"


def snap_volume(info, lots):
    step = info.volume_step or 0.01
    dec = max(0, -int(math.floor(math.log10(step))))
    lots = math.floor(lots / step + 1e-9) * step
    return round(min(lots, info.volume_max), dec)


class Bridge:
    def __init__(self, cfg, state_path):
        self.cfg, self.state_path = cfg, state_path
        st = self.load_state()
        bot = cfg.get("bot", {})
        self.token = str(os.environ.get("MP_TOKEN") or cfg.get("server", {}).get("token") or st.get("token") or (secrets.randbelow(900000) + 100000))
        self.acct = st.get("account") or {}
        self._creds, self._fails, self._lock_until = None, 0, 0
        self.metaapi_token = os.environ.get("METAAPI_TOKEN") or cfg.get("metaapi", {}).get("token") or st.get("metaapi_token") or ""
        self.risk = {"max_positions": 4, "daily_loss_pct": 3.0, "max_spread_points": 35, **cfg.get("risk", {}), **st.get("risk", {})}
        self.risk.pop("spread_limits", None)  # read live from config.json so edits there always apply
        self.allow_live = bool(bot.get("allow_live", False))
        self.dry_run = bool(st.get("dry_run", bot.get("dry_run", True)))
        self.magic = int(bot.get("magic", 7317000))
        self.deviation = int(bot.get("deviation_points", 20))
        self.kill_scope = bot.get("kill_scope", "all")
        self.running = bool(bot.get("start_armed", False))
        self.halt_reason = None if self.running else "Bridge started disarmed"
        self._noted = set()
        self.watchlist = st.get("watchlist") or cfg.get("watchlist") or ["EURUSD", "XAUUSD", "GBPUSD", "BTCUSD"]
        self.bot_symbol = st.get("bot_symbol") or bot.get("symbol") or self.watchlist[0]
        scfg, sst = cfg.get("strategies", {}), st.get("strategies", {})
        self.strategies = [cls({**scfg.get(cls.id, {}), **sst.get(cls.id, {})}) for cls in STRATEGIES]
        self.focus = (self.watchlist[0], "H1")
        self.clients = set()
        self.status, self.connected, self.ever = "connecting", False, False
        self.sym, self.rev, self.meta_list, self.suffix = {}, {}, [], ""
        self.server_offset = 0
        self.ticks, self.prev_pos, self.suppress = {}, {}, set()
        self.history, self.r_cache, self.closed_today = [], {}, 0.0
        self.today_pl, self.last_bar, self.signals = 0.0, {}, {}
        self.news, self.news_seen, self.calendar, self.cur_sent, self.cal_at = [], set(), [], {}, 0
        self.cal_kind, self.surprise, self.cal_rates, self.cot, self.retail = None, {}, {}, {}, {}
        self.src = {"calendar": None, "cot": None, "retail": None, "news": None}
        self._inflight = []  # entries sent but not yet visible in positions (async backends): {"t", "magic", "symbol"}
        self._login_busy = False  # a dashboard login is talking to MT5; mt5_loop must not reconnect at the same time
        self.save_state()

    # ---------- persistence ----------
    def load_state(self):
        try:
            return json.loads(self.state_path.read_text())
        except Exception:
            return {}

    def save_state(self):
        self.reload_state_if_changed()  # never overwrite edits made to state.json while the bridge was running
        data = {"token": self.token, "account": self.acct, "metaapi_token": self.metaapi_token if self.cfg.get("metaapi", {}).get("remember_token", True) else "",
                "watchlist": self.watchlist, "bot_symbol": self.bot_symbol, "risk": self.risk, "dry_run": self.dry_run,
                "strategies": {s.id: s.to_cfg() for s in self.strategies}}
        self.state_path.write_text(json.dumps(data, indent=2))
        self._state_mtime = self.state_path.stat().st_mtime

    def reload_state_if_changed(self):
        """Applies state.json when it was edited on disk after the bridge last read or wrote it."""
        try:
            m = self.state_path.stat().st_mtime
        except OSError:
            return False
        if m == getattr(self, "_state_mtime", None):
            return False
        first = not hasattr(self, "_state_mtime")
        self._state_mtime = m
        st = self.load_state()
        if first or not st:
            return False
        self.risk = {"max_positions": 4, "daily_loss_pct": 3.0, "max_spread_points": 35, **self.cfg.get("risk", {}), **st.get("risk", {})}
        self.risk.pop("spread_limits", None)
        self.dry_run = bool(st.get("dry_run", self.dry_run))
        self.watchlist = st.get("watchlist") or self.watchlist
        self.bot_symbol = st.get("bot_symbol") or self.bot_symbol
        scfg, sst = self.cfg.get("strategies", {}), st.get("strategies", {})
        new = [cls({**scfg.get(cls.id, {}), **sst.get(cls.id, {})}) for cls in STRATEGIES]
        for old, n in zip(self.strategies, new):
            if hasattr(old, "_used"):
                n._used = old._used  # zones / releases already traded
        self.strategies = new
        self.last_bar = {k: v for k, v in self.last_bar.items() if any(s.id == k[0] and s.timeframe == k[2] for s in new)}
        act = ", ".join(f"{s.code} {s.timeframe}" for s in new if s.enabled) or "none"
        self.notice("info", f"state.json changed on disk: settings reloaded. Enabled: {act}. Daily loss {self.risk['daily_loss_pct']}%, "
                            f"max positions {self.risk['max_positions']}, dry run {'ON' if self.dry_run else 'OFF'}.")
        self.emit("strategies", self.strategies_view())
        self.emit("config", self.config_view())
        self.emit("bot", self.bot_view())
        return True

    # ---------- transport ----------
    def emit(self, typ, data):
        if not self.clients:
            return
        msg = json.dumps({"type": typ, "data": data}, default=float)
        for ws in list(self.clients):
            asyncio.ensure_future(self._send(ws, msg))

    async def _send(self, ws, msg):
        try:
            await ws.send(msg)
        except Exception:
            self.clients.discard(ws)

    def notice(self, level, text):
        log.info("[%s] %s", level, text)
        self.emit("notice", {"level": level, "text": text})

    def set_status(self, s):
        if s != self.status:
            self.status = s
            self.emit("status", {"state": s})

    def ms(self, server_ts):
        return int((server_ts - self.server_offset) * 1000)

    def login_event(self, stage, text):
        log.info("[login:%s] %s", stage, text)
        self.emit("login", {"stage": stage, "text": text, "platform": self.acct.get("platform"), "login": self.acct.get("login"), "server": self.acct.get("server")})

    def account_view(self):
        a = self.acct
        return {"platform": a.get("platform"), "login": a.get("login"), "server": a.get("server"), "terminalAvailable": MT5_AVAILABLE,
                "hasMetaApiToken": bool(self.metaapi_token), "backend": mt5.kind, "demo": bool(a.get("demo")),
                "hasKeys": bool(a.get("api_key")), "keyHint": (a.get("api_key") or "")[:4] + "…" if a.get("api_key") else None}

    async def connect_crypto(self, plat, d):
        key = (d.get("apiKey") or "").strip() or (self.acct.get("api_key") if self.acct.get("platform") == plat else "")
        sec = (d.get("apiSecret") or "").strip() or (self.acct.get("api_secret") if self.acct.get("platform") == plat else "")
        demo = bool(d.get("demo"))
        if not key or not sec:
            return self.login_event("error", f"Enter your {CRYPTO_PLATFORMS[plat]} API key and secret. Create one with Read + Contract/Futures Trade permission and NO withdrawal permission.")
        self.login_event("connecting", f"Connecting to {CRYPTO_PLATFORMS[plat]}{' testnet' if demo else ''}")
        try:
            if self.connected:
                mt5.shutdown()
            self.connected = False
            cc = self.cfg.get("crypto", {})
            be = CcxtBackend(plat, key, sec, d.get("passphrase") or None, demo, cc.get("leverage", 5), self.on_trade_result,
                             str(HERE / f"tags_{plat}{'_test' if demo else ''}.json"))
            await be.start(self.login_event)
            mt5.use(be, "ccxt")
            remember = cc.get("remember_keys", True)
            self.acct = {"platform": plat, "login": f"{CRYPTO_PLATFORMS[plat]} API", "server": plat + ("-testnet" if demo else ""), "demo": demo,
                         "api_key": key if remember else "", "api_secret": sec if remember else ""}
            if not self.mt5_connect():
                return self.login_event("error", "The exchange accepted the key but returned no balance yet. Try again in a minute.")
            if self.bot_symbol not in be._mk:
                self.bot_symbol = "BTCUSD" if "BTCUSD" in be._mk else next(iter(be._mk), self.bot_symbol)
            self.watchlist = [s for s in self.watchlist if s in be._mk] or [s for s in ("BTCUSD", "ETHUSD", "SOLUSD", "XRPUSD") if s in be._mk]
            self.connected = self.ever = True
            self.save_state()
            self.set_status("connected")
            self.login_event("syncing", "Loading positions, balance and markets")
            self.poll()
            self.load_history()
            self.compute_signals()
            for ws in list(self.clients):
                await self.snapshot(ws)
            self.login_event("done", f"Connected to {CRYPTO_PLATFORMS[plat]} USDT perpetuals ({len(be._mk)} markets)")
        except Exception as e:
            log.exception("crypto login failed")
            msg = str(e)
            if "10003" in msg or "invalid" in msg.lower() or "api key" in msg.lower() or "signature" in msg.lower():
                msg = "The exchange rejected the API key or secret. Check both, the testnet switch, and the key's IP whitelist."
            self.login_event("error", msg[:220])

    async def connect_guarded(self, d):
        if self._login_busy:
            return self.login_event("error", "A login is already in progress. Wait for it to finish.")
        self._login_busy = True
        try:
            await self.connect_account(d)
        finally:
            self._login_busy = False

    async def connect_account(self, d):
        plat = (d.get("platform") or "").lower()
        login, pw, server = str(d.get("login") or "").strip(), d.get("password") or "", (d.get("server") or "").strip()
        if plat in CRYPTO_PLATFORMS:
            return await self.connect_crypto(plat, d)
        if plat not in ("mt5", "mt4", "mt5cloud"):
            return self.login_event("error", "Choose a platform.")
        if not login.isdigit():
            return self.login_event("error", "The account number should be digits only.")
        if not server:
            return self.login_event("error", "Enter your broker's server name exactly as shown in the platform (for example ICMarketsSC-Demo).")
        self.login_event("connecting", f"Connecting {plat.upper().replace('CLOUD', ' cloud')} account {login}")
        try:
            if self.connected:
                mt5.shutdown()
            self.connected = False
            if plat == "mt5":
                mt5.use_terminal()
                if not pw:
                    return self.login_event("error", "Enter the account password.")
                self._creds = {"login": int(login), "password": pw, "server": server}
                self.acct = {"platform": "mt5", "login": login, "server": server}
                ok = await asyncio.to_thread(self.mt5_connect)
                if not ok:
                    err = mt5.last_error()
                    self._creds = None
                    return self.login_event("error", f"MT5 rejected the login ({err[1] if isinstance(err, tuple) else err}). Check the account number, password and server.")
            else:
                tok = (d.get("metaapiToken") or "").strip() or self.metaapi_token
                if not tok:
                    return self.login_event("error", "MT4 and cloud MT5 connect through MetaApi. Paste your MetaApi token (free tier available at metaapi.cloud).")
                same = self.acct.get("login") == login and self.acct.get("server") == server and self.acct.get("platform") == plat
                be = MetaApiBackend(tok, self.acct.get("metaapi_account_id") if same and not pw else None, self.cfg.get("metaapi", {}).get("region"), self.on_trade_result)
                if not same and not pw:
                    return self.login_event("error", "Enter the account password.")
                acc_id = await be.start(login, pw, server, "mt4" if plat == "mt4" else "mt5", self.magic, self.login_event)
                self.metaapi_token = tok
                mt5.use(be, "metaapi")
                self.acct = {"platform": plat, "login": login, "server": server, "metaapi_account_id": acc_id}
                if not self.mt5_connect():
                    return self.login_event("error", "Connected to MetaApi but the account returned no data yet. Try again in a minute.")
            self.connected = self.ever = True
            self.save_state()
            self.set_status("connected")
            self.login_event("syncing", "Loading positions, history and symbols")
            self.poll()
            self.load_history()
            self.compute_signals()
            for ws in list(self.clients):
                await self.snapshot(ws)
            self.login_event("done", f"Connected to {server} as {login}")
        except Exception as e:
            log.exception("login failed")
            self.login_event("error", str(e)[:200])

    def on_trade_result(self, ok, req, res):
        what = "Close" if req.get("position") else "Order"
        self.notice("ok" if ok else "error", f"{what} {req.get('symbol', '')} {'accepted by broker' if ok else 'rejected: ' + str(res)[:160]}")

    # ---------- MT5 ----------
    def mt5_connect(self):
        if mt5.kind == "none":
            return False
        if mt5.kind in ("metaapi", "ccxt"):
            if not mt5.initialize() or mt5.account_info() is None:
                return False
            self.build_symbols()
            for s in self.all_symbols():
                mt5.symbol_select(self.broker(s), True)
            return True
        m, kw = self.cfg.get("mt5", {}), {}
        if m.get("path"):
            kw["path"] = m["path"]
        login = int(os.environ.get("MT5_LOGIN") or m.get("login") or 0)
        if self._creds:
            kw.update(self._creds)
        elif login:
            kw.update(login=login, password=os.environ.get("MT5_PASSWORD") or m.get("password", ""),
                      server=os.environ.get("MT5_SERVER") or m.get("server", ""))
        if not mt5.initialize(**kw):
            log.warning("MT5 initialize failed: %s", mt5.last_error())
            return False
        ai = mt5.account_info()
        if ai is None:
            log.warning("MT5 has no logged-in account: %s", mt5.last_error())
            mt5.shutdown()
            return False
        self.build_symbols()
        for s in self.all_symbols():
            mt5.symbol_select(self.broker(s), True)
        log.info("MT5 connected: #%s on %s (%s)", ai.login, ai.server, self.mode(ai))
        return True

    def build_symbols(self):
        m = self.cfg.get("mt5", {})
        syms = mt5.symbols_get() or ()
        names = {s.name for s in syms}
        suffix = m.get("symbol_suffix", "auto")
        if suffix == "auto":
            suffix = ""
            if "EURUSD" not in names:
                for probe in ("EURUSD", "GBPUSD", "USDJPY"):
                    c = sorted(n for n in names if n.startswith(probe) and len(n) <= len(probe) + 4)
                    if c:
                        suffix = c[0][len(probe):]
                        break
        alias_rev = {v: k for k, v in m.get("symbol_aliases", {}).items()}
        entries, self.rev = {}, {}
        for s in syms:
            canon = alias_rev.get(s.name) or (s.name[: -len(suffix)] if suffix and s.name.endswith(suffix) else s.name)
            self.rev[s.name] = canon
            e = {"name": canon, "broker": s.name, "base": canon, "description": s.description, "digits": s.digits,
                 "contract": s.trade_contract_size, "category": category(s), "visible": bool(s.visible)}
            prev = entries.get(canon)
            if prev is None or (e["visible"] and not prev["visible"]) or (suffix and s.name.endswith(suffix) and not prev["broker"].endswith(suffix)):
                entries[canon] = e
        self.sym = {k: v["broker"] for k, v in entries.items()}
        self.meta_list = sorted(entries.values(), key=lambda x: (not x["visible"], x["category"] != "forex", x["name"]))[:3000]
        self.suffix = suffix

    def broker(self, canon):
        return self.sym.get(canon, canon + self.suffix)

    def all_symbols(self):
        out = set(self.watchlist) | {self.bot_symbol}
        for s in self.strategies:
            out.update(s.symbols)
        return out

    @staticmethod
    def mode(ai):
        return "LIVE" if ai.trade_mode == getattr(mt5, "ACCOUNT_TRADE_MODE_REAL", 2) else "DEMO"

    def strategy_of(self, magic):
        if magic == self.magic + MANUAL_OFFSET:
            return "manual", "MANUAL"
        for i, s in enumerate(self.strategies):
            if magic == self.magic + i + 1:
                return s.id, s.code
        return "external", "EXT"

    def is_ours(self, magic):
        return self.magic < magic <= self.magic + MANUAL_OFFSET

    def can_trade(self):
        ai, ti = mt5.account_info(), mt5.terminal_info()
        if ai is None or ti is None:
            return False, "MT5 is not connected"
        if self.mode(ai) == "LIVE" and not self.allow_live:
            return False, "real-money account detected. Set bot.allow_live = true in config.json to trade it"
        if not ti.trade_allowed:
            return False, "Algo Trading is switched off in the MT5 terminal"
        if not ai.trade_expert:
            return False, "the broker disallows expert trading on this account"
        return True, ""

    # ---------- views ----------
    def pos_view(self, p):
        sid, code = self.strategy_of(p.magic)
        return {"ticket": p.ticket, "symbol": self.rev.get(p.symbol, p.symbol), "side": "BUY" if p.type == 0 else "SELL",
                "lots": p.volume, "entry": p.price_open, "price": p.price_current, "sl": p.sl or None, "tp": p.tp or None,
                "pnl": round(p.profit + p.swap, 2), "strategy": code, "strategyId": sid, "openedAt": self.ms(p.time)}

    def account(self):
        ai = mt5.account_info()
        if ai is None:
            return None
        return {"balance": ai.balance, "equity": ai.equity, "margin": ai.margin, "freeMargin": ai.margin_free,
                "marginLevel": ai.margin_level or None, "todayPL": round(self.today_pl, 2), "currency": ai.currency, "mode": self.mode(ai)}

    def bridge_info(self):
        ti, ai = mt5.terminal_info(), mt5.account_info()
        if ti is None or ai is None:
            return None
        return {"terminal": f"{ti.name}" + (f" build {ti.build}" if ti.build else ""), "server": ai.server, "login": ai.login, "name": ai.name, "platform": self.acct.get("platform") or "mt5",
                "tradeAllowed": bool(ti.trade_allowed and ai.trade_expert), "accountType": self.mode(ai), "suffix": self.suffix}

    def config_view(self):
        r = self.risk
        return {"maxPositions": r["max_positions"], "dailyLossPct": r["daily_loss_pct"], "dailyTargetPct": r.get("daily_target_pct", 0),
                "maxTradesDay": r.get("max_trades_day", 0), "maxLossStreak": r.get("max_loss_streak", 0), "newsBlackoutMin": r.get("news_blackout_min", 0),
                "maxSpreadPts": r["max_spread_points"], "dryRun": self.dry_run, "allowLive": self.allow_live, "magic": self.magic}

    def day_stats(self):
        d0 = self.day_start_ms()
        today = [t for t in self.history if t["closedAt"] >= d0 and t.get("strategyId") != "manual"]
        streak = 0
        for t in today:  # history is newest first
            if t["pnl"] < 0:
                streak += 1
            else:
                break
        opened = sum(1 for p in self.prev_pos.values() if p.get("openedAt", 0) >= d0 and p.get("strategyId") != "manual")
        return {"trades": len(today) + opened + len(self.inflight()), "wins": sum(1 for t in today if t["pnl"] > 0), "losses": sum(1 for t in today if t["pnl"] < 0), "lossStreak": streak}

    def day_start_ms(self):
        n = datetime.now(timezone.utc)
        return int(datetime(n.year, n.month, n.day, tzinfo=timezone.utc).timestamp() * 1000)

    def inflight(self, positions=None):
        """Bot entries sent in the last 2 minutes that the backend does not list as positions yet."""
        live = {(p.magic, p.symbol) for p in (positions if positions is not None else mt5.positions_get() or ())}
        now = time.time()
        self._inflight = [x for x in self._inflight if now - x["t"] < 120 and (x["magic"], x["symbol"]) not in live]
        return self._inflight

    def hedging(self):
        """True when the account can hold a buy and a sell on one symbol (MT5 retail hedging)."""
        ai = mt5.account_info()
        return bool(ai) and getattr(ai, "margin_mode", 2) == getattr(mt5, "ACCOUNT_MARGIN_MODE_RETAIL_HEDGING", 2)

    def day_gate(self, canon=None, strategy_id=None):
        """Daily guardrails. Returns (ok, reason). Checked before every bot entry."""
        r, ds = self.risk, self.day_stats()
        acc = self.account() or {}
        start = (acc.get("balance") or 0) - self.closed_today
        tgt = r.get("daily_target_pct", 0)
        if tgt and start > 0 and self.today_pl >= start * tgt / 100:
            return False, f"Daily target +{tgt}% reached. No new entries until 00:00 UTC."
        if r.get("max_trades_day") and ds["trades"] >= r["max_trades_day"]:
            return False, f"{ds['trades']} of {r['max_trades_day']} trades used today."
        if r.get("max_loss_streak") and ds["lossStreak"] >= r["max_loss_streak"]:
            return False, f"{ds['lossStreak']} losses in a row. Paused for the day to avoid tilt."
        bm = r.get("news_blackout_min", 0)
        if bm and strategy_id != "newsfade":  # News Fade is built to trade right after releases
            sym = canon or self.bot_symbol
            ccys = {sym[:3], sym[3:6]} | ({"USD"} if sym[:3] in ("BTC", "ETH", "SOL", "XRP") else set())
            now = time.time()
            for e in self.calendar or []:
                if e.get("impact") == "high" and e.get("currency") in ccys and abs(e.get("ts", 0) - now) <= bm * 60:
                    return False, f"News blackout: {e.get('currency')} {e.get('title', 'event')} within {bm} min."
        return True, None

    def bot_view(self):
        ok, why = self.day_gate() if self.connected else (True, None)
        return {"running": self.running, "reason": self.halt_reason, "dryRun": self.dry_run, "symbol": self.bot_symbol,
                "gate": {"ok": ok, "reason": why}, "day": self.day_stats() if self.connected else None}

    def calendar_view(self):
        now = time.time()
        return [{**{k: e.get(k) for k in ("id", "title", "currency", "impact", "forecast", "previous", "actual")}, "time": int(e["ts"] * 1000)}
                for e in self.calendar if e["ts"] > now - 7200][:60]

    def strategies_view(self):
        d0, out = self.day_start_ms(), []
        for s in self.strategies:
            h = [t for t in self.history if t["strategyId"] == s.id]
            w = sum(1 for t in h if t["pnl"] > 0)
            out.append({"id": s.id, "code": s.code, "name": s.name, "enabled": s.enabled, "risk": s.risk, "timeframe": s.timeframe,
                        "symbols": s.symbols, "winRate": round(w / len(h) * 100) if h else 0, "trades": len(h),
                        "tradesToday": sum(1 for t in h if t["closedAt"] >= d0)})
        return out

    def performance(self):
        ai = mt5.account_info()
        h = list(reversed(self.history))
        eq = (ai.balance if ai else 0) - sum(t["pnl"] for t in h)
        curve = [round(eq, 2)]
        for t in h:
            eq += t["pnl"]
            curve.append(round(eq, 2))
        if ai:
            curve.append(round(ai.equity, 2))
        peak, dd = -1e18, 0.0
        for v in curve:
            peak = max(peak, v)
            if peak > 0:
                dd = max(dd, (peak - v) / peak)
        wins, losses = [t for t in h if t["pnl"] > 0], [t for t in h if t["pnl"] <= 0]
        gw, gl = sum(t["pnl"] for t in wins), abs(sum(t["pnl"] for t in losses))
        return {"equityCurve": curve[-160:], "winRate": round(len(wins) / len(h) * 100, 1) if h else 0, "wins": len(wins),
                "losses": len(losses), "netPL": round(gw - gl, 2), "maxDD": round(dd * 100, 2), "profitFactor": round(gw / gl, 2) if gl else None}

    # ---------- history ----------
    def trade_from_deals(self, pid, deals):
        ins = [d for d in deals if d.entry == mt5.DEAL_ENTRY_IN]
        outs = [d for d in deals if d.entry in (mt5.DEAL_ENTRY_OUT, getattr(mt5, "DEAL_ENTRY_OUT_BY", 3))]
        if not ins or not outs:
            return None
        din, dout = ins[0], outs[-1]
        pnl = sum(d.profit + d.commission + d.swap + getattr(d, "fee", 0.0) for d in deals)
        lots = sum(d.volume for d in ins)
        vol_out = sum(d.volume for d in outs) or 1
        exit_px = sum(d.price * d.volume for d in outs) / vol_out
        sid, code = self.strategy_of(din.magic)
        comment = (dout.comment or "").lower()
        reason = "KILL" if "kill" in comment else "MANUAL" if "mp close" in comment else "TIME" if "mp time" in comment else DEAL_REASON.get(dout.reason, "CLOSED")
        return {"ticket": pid, "symbol": self.rev.get(din.symbol, din.symbol), "side": "BUY" if din.type == mt5.DEAL_TYPE_BUY else "SELL",
                "lots": lots, "entry": din.price, "exit": exit_px, "pnl": round(pnl, 2), "r": self.r_multiple(pid, din, pnl, lots),
                "reason": reason, "strategy": code, "strategyId": sid, "openedAt": self.ms(din.time), "closedAt": self.ms(dout.time)}

    def r_multiple(self, pid, din, pnl, lots):
        if pid in self.r_cache:
            return self.r_cache[pid]
        orders = mt5.history_orders_get(position=pid) or ()
        sl = next((o.sl for o in orders if o.sl), 0)
        info, r = mt5.symbol_info(din.symbol), None
        if sl and info and info.trade_tick_size:
            risk = abs(din.price - sl) / info.trade_tick_size * info.trade_tick_value * lots
            r = round(pnl / risk, 2) if risk > 0 else None
        self.r_cache[pid] = r
        return r

    def load_history(self):
        days = int(self.cfg.get("history_days", 30))
        deals = mt5.history_deals_get(datetime.now() - timedelta(days=days + 1), datetime.now() + timedelta(days=1)) or ()
        midnight = self.day_start_ms() / 1000 + self.server_offset  # 00:00 UTC in server time (deal times are server time)
        by, closed_today = {}, 0.0
        for d in deals:
            if d.position_id:
                by.setdefault(d.position_id, []).append(d)
            if d.time >= midnight and d.type in (mt5.DEAL_TYPE_BUY, mt5.DEAL_TYPE_SELL):
                closed_today += d.profit + d.commission + d.swap + getattr(d, "fee", 0.0)
        trades = [t for pid, ds in by.items() for t in [self.trade_from_deals(pid, ds)] if t]
        self.history = sorted(trades, key=lambda t: -t["closedAt"])[:500]
        self.closed_today = closed_today

    # ---------- loops ----------
    async def mt5_loop(self):
        while True:
            if self._login_busy:
                await asyncio.sleep(1)
                continue
            if not self.connected:
                if mt5.kind == "none" or (mt5.kind in ("metaapi", "ccxt") and not mt5.initialize()):
                    self.set_status("offline")
                    await asyncio.sleep(3)
                    continue
                self.set_status("reconnecting" if self.ever else "connecting")
                if self.mt5_connect():
                    self.connected = self.ever = True
                    self.set_status("connected")
                    self.poll()
                    self.load_history()
                    self.compute_signals()
                    for ws in list(self.clients):
                        await self.snapshot(ws)
                else:
                    await asyncio.sleep(5)
                    continue
            else:
                ti = mt5.terminal_info()
                if ti is None:
                    self.connected = False
                    mt5.shutdown()
                    self.notice("warn", "Lost the MT5 terminal. Reconnecting.")
                elif not ti.connected:
                    if self.status != "reconnecting":
                        self.notice("warn", "MT5 terminal lost its broker connection.")
                    self.set_status("reconnecting")
                else:
                    self.set_status("connected")
            await asyncio.sleep(3)

    async def tick_loop(self):
        while True:
            await asyncio.sleep(1)
            if self.connected:
                try:
                    self.poll()
                except Exception:
                    log.exception("poll failed")

    def emit_candles(self, full=False):
        """Focus symbol bars for the dashboard's Bot Analysis chart. Times are UTC seconds."""
        sym, tf = self.focus
        r = mt5.copy_rates_from_pos(self.broker(sym), TF.get(tf, mt5.TIMEFRAME_H1), 0, 320 if full else 2)
        if r is None or not len(r):
            return
        off = getattr(self, "server_offset", 0) or 0
        bars = [{"time": int(x["time"]) - off, "open": float(x["open"]), "high": float(x["high"]), "low": float(x["low"]), "close": float(x["close"])} for x in r]
        last = getattr(self, "_cdl_last", None)
        if full or last is None or getattr(self, "_cdl_focus", None) != self.focus:
            if not full:
                return self.emit_candles(full=True)
            self._cdl_focus = self.focus
            self.emit("candles", {"symbol": sym, "tf": tf, "bars": bars})
        else:
            for b in bars if bars[-1]["time"] != last else bars[-1:]:
                self.emit("bar", {"symbol": sym, "tf": tf, "bar": b})
        self._cdl_last = bars[-1]["time"]

    def poll(self):
        now, ticks, newest = time.time(), {}, 0
        try:
            self.emit_candles()
        except Exception:
            log.debug("candles failed", exc_info=True)
        syms = set(self.watchlist) | {p["symbol"] for p in self.prev_pos.values()}
        for canon in syms:
            t = mt5.symbol_info_tick(self.broker(canon))
            if t and t.bid:
                newest = max(newest, t.time)
                ticks[canon] = {"bid": t.bid, "ask": t.ask, "time": t.time}
        if newest:
            d = newest - now
            off = round(d / 1800) * 1800
            if abs(d - off) < 90:
                self.server_offset = off
        for v in ticks.values():
            v["time"] = self.ms(v["time"])
        self.ticks = ticks
        self.emit("ticks", ticks)

        cur = {p.ticket: p for p in (mt5.positions_get() or ())}
        closed = [t for t in self.prev_pos if t not in cur]
        self.prev_pos = {t: self.pos_view(p) for t, p in cur.items()}
        self.emit("positions", list(self.prev_pos.values()))
        if closed:
            for ticket in closed:
                if ticket in self.suppress:
                    self.suppress.discard(ticket)
                    continue
                deals = mt5.history_deals_get(position=ticket) or ()
                tr = self.trade_from_deals(ticket, deals) if deals else None
                if tr:
                    self.emit("trade_closed", tr)
            self.load_history()
            self.emit("history", self.history[:200])
            self.emit("strategies", self.strategies_view())
            self.emit("performance", self.performance())

        self.today_pl = self.closed_today + sum(p["pnl"] for p in self.prev_pos.values())
        acc = self.account()
        if acc:
            self.emit("account", acc)
            start = acc["balance"] - self.closed_today
            if self.running and start > 0 and self.today_pl <= -start * self.risk["daily_loss_pct"] / 100:
                self.running, self.halt_reason = False, "Daily loss limit hit"
                self.notice("warn", f"Daily loss limit ({self.risk['daily_loss_pct']}%) reached. Bot halted until you re-arm.")
                self.emit("bot", self.bot_view())

    async def strategy_loop(self):
        while True:
            await asyncio.sleep(2)
            if self.connected and self.status == "connected":
                try:
                    self.run_strategies()
                except Exception:
                    log.exception("strategy loop failed")
                try:
                    self.manage_positions()
                except Exception:
                    log.exception("position management failed")

    def manage_positions(self):
        """Scalp management for the bot's own positions: stop to break-even at +`breakeven_r` R,
        and a time stop after the strategy's `max_hold_bars`. Manual and external trades are left alone."""
        if self.dry_run or not self.can_trade()[0]:
            return
        be_r = float(self.cfg.get("risk", {}).get("breakeven_r", 1.0))
        now_srv = time.time() + self.server_offset
        done = getattr(self, "_managed", set())
        self._managed = done
        for p in mt5.positions_get() or ():
            sid, code = self.strategy_of(p.magic)
            s = next((x for x in self.strategies if x.id == sid), None)
            if not s:
                continue
            buy = p.type == 0
            if s.max_hold_bars and ("time", p.ticket) not in done:
                held = now_srv - p.time
                if held >= s.max_hold_bars * TF_MINUTES.get(s.timeframe, 5) * 60:
                    done.add(("time", p.ticket))
                    res = self.close_position(p, "MP time")
                    ok = res is not None and res.retcode in OK_CODES
                    self.notice("info" if ok else "error", f"{code} {self.rev.get(p.symbol, p.symbol)} #{p.ticket}: time stop after {s.max_hold_bars} {s.timeframe} bars"
                                + (", closed." if ok else f", close failed: {self.err(res)}"))
                    continue
            if not be_r or not p.sl or ("be", p.ticket) in done:
                continue
            risk = (p.price_open - p.sl) if buy else (p.sl - p.price_open)
            if risk <= 0:  # stop already at or past entry
                done.add(("be", p.ticket))
                continue
            gain = (p.price_current - p.price_open) if buy else (p.price_open - p.price_current)
            if gain >= be_r * risk:
                info = mt5.symbol_info(p.symbol)
                new_sl = p.price_open + (0.1 * risk if buy else -0.1 * risk)  # lock a sliver to cover costs
                new_sl = round(new_sl, info.digits) if info else new_sl
                done.add(("be", p.ticket))
                res = mt5.order_send({"action": mt5.TRADE_ACTION_SLTP, "position": p.ticket, "symbol": p.symbol, "sl": new_sl, "tp": p.tp or 0.0})
                ok = res is not None and res.retcode in OK_CODES
                self.notice("ok" if ok else "error", f"{code} {self.rev.get(p.symbol, p.symbol)} #{p.ticket} reached +{be_r:g}R: stop moved to break-even {new_sl}"
                            if ok else f"{code} #{p.ticket}: break-even move failed: {self.err(res)}")

    def run_strategies(self):
        now = time.time()
        positions = list(mt5.positions_get() or ())
        positions += [NS(magic=x["magic"], symbol=x["symbol"], ticket=None) for x in self.inflight(positions)]
        for i, s in enumerate(self.strategies):
            if not s.enabled or s.timeframe not in TF:
                continue
            magic = self.magic + i + 1
            for canon in [self.bot_symbol]:  # one pair at a time; all enabled strategies run on it
                b = self.broker(canon)
                rates = mt5.copy_rates_from_pos(b, TF[s.timeframe], 0, s.min_bars + 2)
                if rates is None or len(rates) < s.min_bars + 1:
                    nk = ("norates", s.id, b)
                    if nk not in self._noted:
                        self._noted.add(nk)
                        self.notice("warn", f"{s.code}: MT5 returned no {s.timeframe} candles for '{b}' (need {s.min_bars}). Check the symbol is in Market Watch and the name/suffix matches your broker.")
                    continue
                closed_t, key = int(rates[-2]["time"]), (s.id, canon, s.timeframe)
                prev = self.last_bar.get(key)
                self.last_bar[key] = closed_t
                if prev is None:
                    self.notice("info", f"{s.code} {s.name} watching {canon} {s.timeframe}. First check at the next candle close.")
                    continue
                if prev == closed_t:
                    continue
                if not self.running:
                    if "disarmed" not in self._noted:
                        self._noted.add("disarmed")
                        self.notice("warn", f"{s.code} skipped the {canon} {s.timeframe} close: bot is disarmed. Press RE-ARM BOT.")
                    continue
                mine = sum(1 for p in positions if p.magic == magic and p.symbol == b)
                if mine >= s.max_open:
                    self.notice("info", f"{s.code} {canon} {s.timeframe} close: {mine} of {s.max_open} allowed {s.code} trade(s) already open, not adding another.")
                    continue
                tick = mt5.symbol_info_tick(b)
                if not tick:
                    continue
                ctx = {"bid": tick.bid, "ask": tick.ask, "now": now, "events": self.calendar,
                       "currencies": split_symbol(canon), "server_offset": self.server_offset}
                if getattr(s, "htf", None) in TF:
                    hr = mt5.copy_rates_from_pos(b, TF[s.htf], 1, 300)
                    ctx["htf"] = Bars(hr) if hr is not None and len(hr) > 60 else None
                s.why = ""
                setup = s.evaluate(canon, Bars(rates[:-1]), ctx)
                if setup:
                    self.execute_setup(s, magic, canon, setup, positions)
                else:
                    self.notice("info", f"{s.code} checked {canon} {s.timeframe} close: no setup" + (f" ({s.why})." if s.why else ", waiting."))

    def spread_limit(self, canon):
        """Per-symbol override from risk.spread_limits in config.json (points), else the global max_spread_points."""
        lim = self.cfg.get("risk", {}).get("spread_limits") or {}
        return lim.get(canon) or lim.get(self.broker(canon)) or self.risk["max_spread_points"]

    def execute_setup(self, s, magic, canon, setup, positions):
        ok, why = self.day_gate(canon, s.id)
        if not ok:
            log.info("%s %s skipped: %s", s.code, canon, why)
            if why != getattr(self, "_last_gate", None):
                self._last_gate = why
                self.notice("info", f"Setup on {canon} skipped. {why}")
            return
        if sum(1 for p in positions if self.is_ours(p.magic)) >= self.risk["max_positions"]:
            self.notice("info", f"{s.code} {setup.side} {canon} skipped: {self.risk['max_positions']} bot positions already open (max positions).")
            return
        b = self.broker(canon)
        if not self.hedging() and any(p.symbol == b for p in positions):
            # netting / one-way accounts merge positions per symbol: a second entry would add to or close the first
            self.notice("info", f"{s.code} {setup.side} {canon} skipped: this account nets positions per symbol and {canon} already has one.")
            return
        info, ai, tick = mt5.symbol_info(b), mt5.account_info(), mt5.symbol_info_tick(b)
        if not info or not ai or not tick:
            return
        lim = self.spread_limit(canon)
        if info.spread > lim:
            self.notice("info", f"{s.code} {setup.side} {canon} skipped: spread {info.spread} pts > {lim}. Raise risk.spread_limits.{canon} in config.json if this is normal for your broker.")
            return
        price = tick.ask if setup.side == "BUY" else tick.bid
        dist = abs(price - setup.sl)
        cap = float(self.cfg.get("risk", {}).get("max_spread_risk_pct", 15))
        if cap and dist > 0 and (tick.ask - tick.bid) > dist * cap / 100:
            self.notice("info", f"{s.code} {setup.side} {canon} skipped: spread is {(tick.ask - tick.bid) / dist * 100:.0f}% of the stop distance "
                                f"(max {cap:g}%). On a stop this tight the spread eats too much of the reward.")
            return
        loss_per_lot = dist / info.trade_tick_size * info.trade_tick_value if info.trade_tick_size else 0
        lots = snap_volume(info, ai.balance * s.risk / 100 / loss_per_lot) if loss_per_lot > 0 else 0
        if lots < info.volume_min:
            self.notice("warn", f"{s.code} {setup.side} {canon} skipped: {s.risk}% risk is below the minimum lot")
            return
        msg = f"{s.code} {setup.side} {lots} {canon} @ {price:.{info.digits}f} SL {setup.sl:.{info.digits}f} TP {setup.tp:.{info.digits}f} ({setup.reason})"
        if self.dry_run:
            self.notice("info", "DRY RUN · would send " + msg)
            return
        ok, why = self.can_trade()
        if not ok:
            self.notice("error", f"Order blocked: {why}.")
            return
        res = self.send_market(b, setup.side, lots, setup.sl, setup.tp, magic, f"MP {s.code}")
        if res is not None and res.retcode in OK_CODES:
            self._inflight.append({"t": time.time(), "magic": magic, "symbol": b})
            positions.append(NS(magic=magic, symbol=b, ticket=None))
            queued = "queued" in str(getattr(res, "comment", ""))
            self.notice("ok", ("Sent " if queued else "Filled ") + msg + (" (waiting for the broker to confirm)" if queued else ""))
        else:
            self.notice("error", f"{s.code} order rejected: {self.err(res)}")

    async def slow_loop(self):
        n = 0
        while True:
            await asyncio.sleep(5)
            n += 1
            try:
                self.reload_state_if_changed()
            except Exception:
                log.exception("state reload failed")
            if not self.connected:
                continue
            try:
                self.compute_signals()
                if n % 6 == 0:
                    self.load_history()
                    self.emit("history", self.history[:200])
                    self.emit("performance", self.performance())
                    self.emit("strategies", self.strategies_view())
            except Exception:
                log.exception("slow loop failed")

    def compute_signals(self):
        tf, out = self.focus[1], {}
        for canon in self.watchlist:
            b = self.broker(canon)
            r = mt5.copy_rates_from_pos(b, TF.get(tf, mt5.TIMEFRAME_H1), 0, 260)
            if r is None or len(r) < 60:
                continue
            htf_name = HTF_OF.get(tf, "D1")
            htf = mt5.copy_rates_from_pos(b, TF[htf_name], 0, 300)
            info = mt5.symbol_info(b)
            sig = compute_signal(canon, tf, Bars(r), Bars(htf) if htf is not None and len(htf) >= 60 else None,
                                 self.macro_inputs(), info.digits if info else 5, htf_name)
            sig["updatedAt"] = int(time.time() * 1000)
            sig["levels"] = self.key_levels(b, info)
            out[canon] = sig
        self.signals = out
        self.emit("signals", out)
        self.emit("bot", self.bot_view())

    def key_levels(self, b, info):
        """Previous-day high/low, today's open, weekly open, Asian range (00:00-07:00 UTC), daily ATR(14)."""
        try:
            d1 = mt5.copy_rates_from_pos(b, mt5.TIMEFRAME_D1, 0, 20)
            w1 = mt5.copy_rates_from_pos(b, mt5.TIMEFRAME_W1, 0, 2)
            h1 = mt5.copy_rates_from_pos(b, mt5.TIMEFRAME_H1, 0, 30)
            if d1 is None or len(d1) < 16:
                return None
            tr = [max(d1[i]["high"], d1[i - 1]["close"]) - min(d1[i]["low"], d1[i - 1]["close"]) for i in range(len(d1) - 14, len(d1))]
            out = {"pdh": float(d1[-2]["high"]), "pdl": float(d1[-2]["low"]), "dayOpen": float(d1[-1]["open"]), "atrD": sum(tr) / len(tr),
                   "dayRange": float(d1[-1]["high"] - d1[-1]["low"]), "weekOpen": float(w1[-1]["open"]) if w1 is not None and len(w1) else None}
            if h1 is not None and len(h1):
                day0 = int(d1[-1]["time"])
                asia = [r for r in h1 if day0 <= int(r["time"]) < day0 + 7 * 3600]
                if asia:
                    out["asiaHigh"], out["asiaLow"] = float(max(r["high"] for r in asia)), float(min(r["low"] for r in asia))
            out["spreadPts"] = info.spread if info else None
            return out
        except Exception:
            log.debug("levels failed", exc_info=True)
            return None

    async def news_loop(self):
        ncfg, first = self.cfg.get("news", {}), True
        while True:
            items = []
            for url in ncfg.get("rss", []):
                try:
                    items += await asyncio.to_thread(fetch_rss, url)
                except Exception as e:
                    log.info("RSS %s failed: %s", url, e)
            fresh = self.ingest(items)
            if first:
                self.emit("news_snapshot", self.news[:40])
            else:
                for nitem in sorted(fresh, key=lambda x: x["time"]):
                    self.emit("news", nitem)
            first = False
            self.src["news"] = {"ok": bool(self.news), "at": int(time.time() * 1000), "name": f"{len(ncfg.get('rss', []))} RSS feeds, {len(self.news)} tagged headlines"}
            self.update_sentiment()
            await asyncio.sleep(max(30, int(ncfg.get("refresh_sec", 120))))

    def ingest(self, items):
        fresh, cutoff = [], time.time() - 86400
        for title, ts in items:
            key = re.sub(r"\W+", " ", title.lower()).strip()[:140]
            if key in self.news_seen or ts < cutoff:
                continue
            self.news_seen.add(key)
            c = classify(title)
            if not c:
                continue
            n = {"id": "n" + secrets.token_hex(5), "time": int(ts * 1000), "headline": title, "currency": c[0], "impact": c[1], "sentiment": c[2]}
            self.news.append(n)
            fresh.append(n)
        self.news = sorted(self.news, key=lambda x: -x["time"])[:80]
        return fresh

    def macro_inputs(self):
        rates = {**self.cal_rates, **{k: float(v) for k, v in self.cfg.get("policy_rates", {}).items() if v is not None}}
        return {"news": self.cur_sent, "bias": self.cfg.get("fundamental_bias", {}), "rates": rates, "surprise": self.surprise,
                "cot": self.cot, "retail": self.retail_for_watchlist(), "calendar_source": "MT5 calendar" if self.cal_kind == "mt5" else "",
                "rate_source": "MT5 calendar" if self.cal_rates else "config.json"}

    def retail_for_watchlist(self):
        return {c: self.retail[self.broker(c).upper()] if self.broker(c).upper() in self.retail else self.retail.get(c.upper())
                for c in set(self.watchlist) if (self.broker(c).upper() in self.retail or c.upper() in self.retail)}

    def macro_view(self):
        m = self.macro_inputs()
        curs = sorted({x for c in self.watchlist for x in split_symbol(c) if x})
        return {"currencies": {c: {"rate": m["rates"].get(c), "surprise": self.surprise.get(c), "news": self.cur_sent.get(c), "cot": self.cot.get(c)} for c in curs},
                "retail": m["retail"], "sources": self.src, "simulated": False}

    async def calendar_loop(self):
        ncfg = self.cfg.get("news", {})
        while True:
            done = False
            try:
                ti = mt5.terminal_info() if self.connected else None
                p = Path(ti.commondata_path) / "Files" / "mp_calendar.json" if ti and getattr(ti, "commondata_path", "") else None
                if p and p.exists() and time.time() - p.stat().st_mtime < 900:
                    self.calendar = load_mt5_calendar(p, self.server_offset)
                    self.cal_kind, done = "mt5", True
                    self.surprise, self.cal_rates = macro_from_calendar(self.calendar, time.time())
                    self.src["calendar"] = {"ok": True, "at": int(time.time() * 1000), "name": "MT5 economic calendar (actuals)"}
            except Exception as e:
                log.info("MT5 calendar file unreadable: %s", e)
            if not done and ncfg.get("calendar_url") and time.time() - self.cal_at > int(ncfg.get("calendar_refresh_sec", 1800)):
                try:
                    self.calendar = await asyncio.to_thread(fetch_calendar, ncfg["calendar_url"])
                    self.cal_at, self.cal_kind = time.time(), "ff"
                    self.surprise = {}
                    self.src["calendar"] = {"ok": True, "at": int(time.time() * 1000), "name": "Weekly calendar feed (no actuals; run MP_CalendarExport for surprises)"}
                except Exception as e:
                    log.info("Calendar fetch failed: %s", e)
                    self.cal_at = time.time() - int(ncfg.get("calendar_refresh_sec", 1800)) + 300
                    self.src["calendar"] = {"ok": False, "at": int(time.time() * 1000), "name": str(e)[:120]}
            self.emit("calendar", self.calendar_view())
            self.emit("macro", self.macro_view())
            await asyncio.sleep(60)

    async def cot_loop(self):
        codes = self.cfg.get("cot", {}).get("codes", {})
        while codes:
            try:
                self.cot = await asyncio.to_thread(fetch_cot, codes)
                latest = max((v["date"] for v in self.cot.values()), default="")
                self.src["cot"] = {"ok": True, "at": int(time.time() * 1000), "name": f"CFTC COT, report of {latest}"}
                self.emit("macro", self.macro_view())
                await asyncio.sleep(6 * 3600)
            except Exception as e:
                log.info("COT fetch failed: %s", e)
                self.src["cot"] = {"ok": False, "at": int(time.time() * 1000), "name": str(e)[:120]}
                await asyncio.sleep(900)

    async def retail_loop(self):
        rc = self.cfg.get("retail", {})
        email = os.environ.get("MYFXBOOK_EMAIL") or rc.get("myfxbook_email")
        pw = os.environ.get("MYFXBOOK_PASSWORD") or rc.get("myfxbook_password")
        if not email or not pw:
            self.src["retail"] = {"ok": False, "at": None, "name": "Set MYFXBOOK_EMAIL and MYFXBOOK_PASSWORD to enable"}
            return
        api = Myfxbook(email, pw)
        while True:
            try:
                self.retail = await asyncio.to_thread(api.outlook)
                self.src["retail"] = {"ok": True, "at": int(time.time() * 1000), "name": f"Myfxbook Community Outlook, {len(self.retail)} symbols"}
                self.emit("macro", self.macro_view())
            except Exception as e:
                log.info("Myfxbook failed: %s", e)
                self.src["retail"] = {"ok": False, "at": int(time.time() * 1000), "name": str(e)[:120]}
            await asyncio.sleep(max(900, int(rc.get("refresh_sec", 1200))))

    def update_sentiment(self):
        now, acc = time.time() * 1000, {}
        for n in self.news:
            w = {"high": 3, "med": 2, "low": 1}[n["impact"]] * math.exp(-(now - n["time"]) / 3.6e6 / 8)
            sg = {"bull": 1, "bear": -1}.get(n["sentiment"], 0)
            s, tot = acc.get(n["currency"], (0.0, 0.0))
            acc[n["currency"]] = (s + w * sg, tot + w)
        self.cur_sent = {c: clamp(s / max(3.0, tot), -1, 1) for c, (s, tot) in acc.items()}

    # ---------- orders ----------
    @staticmethod
    def err(res):
        return f"{res.retcode} {res.comment}" if res is not None else str(mt5.last_error())

    def send_market(self, b, side, lots, sl, tp, magic, comment):
        info, tick = mt5.symbol_info(b), mt5.symbol_info_tick(b)
        if info is None or tick is None:
            return None
        d = info.digits
        req = {"action": mt5.TRADE_ACTION_DEAL, "symbol": b, "volume": float(lots),
               "type": mt5.ORDER_TYPE_BUY if side == "BUY" else mt5.ORDER_TYPE_SELL,
               "price": tick.ask if side == "BUY" else tick.bid, "sl": round(sl, d) if sl else 0.0, "tp": round(tp, d) if tp else 0.0,
               "deviation": self.deviation, "magic": magic, "comment": comment[:31],
               "type_time": mt5.ORDER_TIME_GTC, "type_filling": filling(info)}
        return mt5.order_send(req)

    def close_position(self, p, comment):
        info, tick = mt5.symbol_info(p.symbol), mt5.symbol_info_tick(p.symbol)
        if info is None or tick is None:
            return None
        req = {"action": mt5.TRADE_ACTION_DEAL, "symbol": p.symbol, "volume": p.volume, "position": p.ticket,
               "type": mt5.ORDER_TYPE_SELL if p.type == 0 else mt5.ORDER_TYPE_BUY, "price": tick.bid if p.type == 0 else tick.ask,
               "deviation": self.deviation, "magic": p.magic, "comment": comment, "type_time": mt5.ORDER_TIME_GTC, "type_filling": filling(info)}
        return mt5.order_send(req)

    # ---------- commands ----------
    async def handle(self, typ, d):
        if typ in (None, "hello"):
            return
        if typ == "account.connect":
            asyncio.ensure_future(self.connect_guarded(d))
            return
        if typ == "account.disconnect":
            mt5.shutdown()
            self.connected, self.acct, self._creds = False, {}, None
            if mt5.kind in ("metaapi", "ccxt"):
                mt5.use(MetaApiBackend(""), "none")
            self.save_state()
            self.set_status("offline")
            self.emit("account_info", self.account_view())
            self.login_event("idle", "Disconnected")
            return
        if typ == "subscribe":
            sym, tf = d.get("symbol"), d.get("timeframe")
            if sym:
                self.focus = (sym, tf if tf in TF else self.focus[1])
                if self.connected:
                    mt5.symbol_select(self.broker(sym), True)
                    self.compute_signals()
                    self.emit_candles(full=True)
            return
        if not self.connected:
            self.notice("error", "No trading account is connected.")
            return
        if typ == "watchlist.set":
            syms = [s for s in d.get("symbols", []) if isinstance(s, str)][:12]
            if syms:
                self.watchlist = syms
                for s in syms:
                    mt5.symbol_select(self.broker(s), True)
                self.save_state()
                self.compute_signals()
        elif typ in ("strategy.toggle", "strategy.config"):
            s = next((x for x in self.strategies if x.id == d.get("id")), None)
            if not s:
                return
            if "enabled" in d:
                s.enabled = bool(d["enabled"])
            if "risk" in d:
                s.risk = clamp(float(d["risk"]), 0.01, 5.0)
            if d.get("timeframe") in TF:
                s.timeframe = d["timeframe"]
            if isinstance(d.get("symbols"), list):
                s.symbols = [x for x in d["symbols"] if isinstance(x, str)]
            self.save_state()
            self.emit("strategies", self.strategies_view())
            if typ == "strategy.toggle":
                self.notice("info", f"{s.code} {s.name} {'armed' if s.enabled else 'disabled'}.")
        elif typ == "config.set":
            if "maxPositions" in d:
                self.risk["max_positions"] = int(clamp(int(d["maxPositions"]), 1, 50))
            if "dailyLossPct" in d:
                self.risk["daily_loss_pct"] = float(clamp(float(d["dailyLossPct"]), 0.1, 50))
            if "maxSpreadPts" in d:
                self.risk["max_spread_points"] = int(clamp(int(d["maxSpreadPts"]), 1, 5000))
            for k, rk, lo, hi in (("dailyTargetPct", "daily_target_pct", 0, 50), ("maxTradesDay", "max_trades_day", 0, 100),
                                  ("maxLossStreak", "max_loss_streak", 0, 20), ("newsBlackoutMin", "news_blackout_min", 0, 240)):
                if k in d:
                    v = clamp(float(d[k]), lo, hi)
                    self.risk[rk] = v if rk == "daily_target_pct" else int(v)
            if "dryRun" in d:
                self.dry_run = bool(d["dryRun"])
            self.save_state()
            self.emit("config", self.config_view())
            self.emit("bot", self.bot_view())
            self.notice("ok", "Risk settings applied" + (" · dry run ON" if self.dry_run else " · dry run OFF, orders go to MT5"))
        elif typ == "position.close":
            p = next(iter(mt5.positions_get(ticket=int(d.get("ticket", 0))) or ()), None)
            if not p:
                self.notice("warn", f"Position {d.get('ticket')} is already closed.")
                return
            res = self.close_position(p, "MP close")
            if res is None or res.retcode not in OK_CODES:
                self.notice("error", f"Close {p.ticket} failed: {self.err(res)}")
        elif typ == "position.modify":
            p = next(iter(mt5.positions_get(ticket=int(d.get("ticket", 0))) or ()), None)
            if p:
                res = mt5.order_send({"action": mt5.TRADE_ACTION_SLTP, "position": p.ticket, "symbol": p.symbol,
                                      "sl": float(d.get("sl") or 0), "tp": float(d.get("tp") or 0)})
                if res is None or res.retcode not in OK_CODES:
                    self.notice("error", f"Modify {p.ticket} failed: {self.err(res)}")
        elif typ == "order.open":
            canon, side = d.get("symbol"), d.get("side")
            b = self.broker(canon or "")
            info = mt5.symbol_info(b)
            if info is None or side not in ("BUY", "SELL"):
                self.notice("error", f"Unknown symbol {canon}.")
                return
            lots = snap_volume(info, float(d.get("lots") or 0))
            if lots < info.volume_min:
                self.notice("error", f"Volume below the {canon} minimum of {info.volume_min}.")
                return
            text = f"{side} {lots} {canon} SL {d.get('sl') or '—'} TP {d.get('tp') or '—'}"
            if self.dry_run:
                self.notice("info", "DRY RUN · manual order not sent: " + text)
                return
            ok, why = self.can_trade()
            if not ok:
                self.notice("error", f"Order blocked: {why}.")
                return
            res = self.send_market(b, side, lots, float(d.get("sl") or 0), float(d.get("tp") or 0), self.magic + MANUAL_OFFSET, "MP manual")
            self.notice("ok", f"Filled {text}") if res is not None and res.retcode in OK_CODES else self.notice("error", f"Order rejected: {self.err(res)}")
            if not d.get("sl"):
                self.notice("warn", f"Manual {side} {canon} has no stop loss. The bot's daily loss limit only stops new bot entries; it does not close this trade.")
        elif typ == "bot.kill":
            self.running, self.halt_reason = False, "Kill switch engaged"
            closed, pnl = 0, 0.0
            for p in mt5.positions_get() or ():
                if self.kill_scope == "bot" and not self.is_ours(p.magic):
                    continue
                res = self.close_position(p, "MP kill")
                if res is not None and res.retcode in OK_CODES:
                    closed += 1
                    pnl += p.profit + p.swap
                    self.suppress.add(p.ticket)
                else:
                    self.notice("error", f"Kill: closing {p.ticket} failed: {self.err(res)}")
            self.emit("bot", self.bot_view())
            self.emit("kill_report", {"closed": closed, "pnl": round(pnl, 2)})
        elif typ == "bot.symbol":
            canon = d.get("symbol") or ""
            if mt5.symbol_info(self.broker(canon)) is None:
                self.notice("error", f"{canon} is not available on this account.")
                self.emit("bot", self.bot_view())
                return
            old, self.bot_symbol = self.bot_symbol, canon
            mt5.symbol_select(self.broker(canon), True)
            self.last_bar = {k: v for k, v in self.last_bar.items() if k[1] == canon}
            self.save_state()
            left = sum(1 for p in mt5.positions_get() or () if self.is_ours(p.magic) and self.rev.get(p.symbol, p.symbol) == old)
            self.emit("bot", self.bot_view())
            self.notice("ok", f"Bot now trades {canon} only." + (f" {left} open {old} position(s) stay open until SL/TP or you close them." if left and old != canon else ""))
        elif typ == "bot.arm":
            ok, why = self.can_trade()
            if not ok and not self.dry_run:
                self.notice("error", f"Cannot arm: {why}.")
                return
            self.running, self.halt_reason = True, None
            self._noted.discard("disarmed")
            self.emit("bot", self.bot_view())
            act = [f"{s.code} {s.timeframe}" for s in self.strategies if s.enabled]
            if not act:
                self.notice("warn", "No strategies are enabled. Turn one on under Strategies or the bot will never trade.")
            else:
                self.notice("info", f"Bot watching {self.bot_symbol} with {', '.join(act)}. Each checks once per candle close.")
            self.notice("ok", "Bot armed" + (" in DRY RUN. No orders will be sent." if self.dry_run else ". Live order routing is ON."))

    async def snapshot(self, ws):
        msgs = [("status", {"state": self.status}), ("account_info", self.account_view()), ("config", self.config_view()), ("bot", self.bot_view()),
                ("news_snapshot", self.news[:40]), ("calendar", self.calendar_view()), ("macro", self.macro_view())]
        if self.connected:
            msgs += [("bridge", self.bridge_info()), ("symbols", self.meta_list), ("account", self.account()), ("ticks", self.ticks),
                     ("positions", list(self.prev_pos.values())), ("signals", self.signals), ("strategies", self.strategies_view()),
                     ("performance", self.performance()), ("history", self.history[:200])]
        for t, data in msgs:
            await ws.send(json.dumps({"type": t, "data": data}, default=float))

    def origin_ok(self, origin):
        """Only the dashboard served from this PC (or opened as a file) may connect."""
        if not origin or origin == "null":  # non-browser client, or a page opened from disk
            return True
        extra = self.cfg.get("server", {}).get("allowed_origins", [])
        if origin in extra or "*" in extra:
            return True
        host = (urlparse(origin).hostname or "").lower()
        return host in ("localhost", "127.0.0.1", "::1")

    async def handler(self, ws, *args):
        req = getattr(ws, "request", None)
        path = getattr(req, "path", None) or getattr(ws, "path", None) or (args[0] if args else "")
        headers = getattr(req, "headers", None) or getattr(ws, "request_headers", None) or {}
        origin = headers.get("Origin")
        if not self.origin_ok(origin):
            # another web page in your browser trying to reach the bridge; not counted toward the pairing lockout
            log.warning("Rejected a connection from web page %s. Add it to server.allowed_origins in config.json if it is yours.", origin)
            await ws.close(4003, "origin not allowed")
            return
        if time.time() < self._lock_until:
            await ws.close(4003, "too many attempts")
            return
        if parse_qs(urlparse(path).query).get("token", [""])[0] != self.token:
            self._fails += 1
            if self._fails >= 5:
                self._lock_until, self._fails = time.time() + 60, 0
            log.warning("Rejected a connection with a wrong pairing code")
            await ws.close(4001, "invalid token")
            return
        self.clients.add(ws)
        log.info("Dashboard connected (%d open)", len(self.clients))
        try:
            await self.snapshot(ws)
            async for raw in ws:
                try:
                    msg = json.loads(raw)
                except ValueError:
                    continue
                try:
                    await self.handle(msg.get("type"), msg.get("data") or {})
                except Exception as e:
                    log.exception("Command failed")
                    self.notice("error", f"{msg.get('type')}: {e}")
        except websockets.ConnectionClosed:
            pass
        finally:
            self.clients.discard(ws)

    async def run(self):
        if self.acct.get("platform") in CRYPTO_PLATFORMS and self.acct.get("api_key"):
            a = dict(self.acct)
            asyncio.get_running_loop().call_later(1, lambda: asyncio.ensure_future(self.connect_guarded({"platform": a["platform"], "demo": a.get("demo")})))
        elif self.acct.get("platform") in ("mt4", "mt5cloud") and self.acct.get("metaapi_account_id") and self.metaapi_token:
            asyncio.get_running_loop().call_later(1, lambda: asyncio.ensure_future(self.connect_guarded(dict(self.acct))))
        elif not MT5_AVAILABLE:
            mt5.use(MetaApiBackend(""), "none")
        srv = self.cfg.get("server", {})
        host, port = srv.get("host", "127.0.0.1"), int(srv.get("port", 8000))
        async with websockets.serve(self.handler, host, port, max_size=2 ** 22):
            shown = "localhost" if host in ("127.0.0.1", "0.0.0.0") else host
            print("\n  Market Pulse AI bridge running.")
            print(f"  Bridge address: {shown}:{port}")
            print(f"  Pairing code:   {self.token}\n")
            print("  In the dashboard click the connection pill, enter the code, then log in to your account.\n")
            print(f"  Bot: {'ARMED' if self.running else 'DISARMED'} · {'DRY RUN' if self.dry_run else 'LIVE ORDERS'} · live accounts {'allowed' if self.allow_live else 'blocked'}\n")
            await asyncio.gather(self.mt5_loop(), self.tick_loop(), self.strategy_loop(), self.slow_loop(), self.news_loop(),
                                 self.calendar_loop(), self.cot_loop(), self.retail_loop())


def main():
    ap = argparse.ArgumentParser(description="Market Pulse AI MT5 bridge")
    ap.add_argument("--config", default=str(HERE / "config.json"))
    ap.add_argument("--state", default=str(HERE / "state.json"))
    ap.add_argument("-v", "--verbose", action="store_true")
    a = ap.parse_args()
    logging.basicConfig(level=logging.DEBUG if a.verbose else logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    cfg = json.loads(Path(a.config).read_text())
    try:
        asyncio.run(Bridge(cfg, Path(a.state)).run())
    except KeyboardInterrupt:
        pass
    finally:
        mt5.shutdown()


if __name__ == "__main__":
    main()

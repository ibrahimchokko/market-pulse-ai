"""Indicators, Smart Money Concepts (SMC) engine, strategies and signal scoring.

Strategies receive CLOSED bars only (the caller drops the forming bar) and return a Setup or
None. The bridge handles sizing, risk limits and order routing.

SMC rules implemented (rule-based reading of the common definitions):
  * Swing points: fractal pivots (N bars each side), confirmed only after N bars close.
  * Market structure: a close beyond the last unbroken swing high/low. In the direction of
    the current trend it is a BOS (continuation); against it, a CHoCH (character change).
  * Order block (OB): the last opposite-colour candle before the impulse leg that broke
    structure. Valid only if the leg shows displacement (a body >= 1 ATR) or leaves a FVG.
    Mitigated on first touch, invalidated on a close through its far side.
  * Fair value gap (FVG): three-candle imbalance where candle 1 and candle 3 wicks do not
    overlap. Filled once price trades back through it.
  * Liquidity sweep: the leg's origin wick ran a prior swing (stops) and closed back inside.
  * Premium / discount: position inside the current dealing range. Buys only from discount
    (< 50%), sells only from premium (> 50%).
  * Liquidity targets: nearest unswept swing high/low (equal highs/lows preferred) beyond
    entry; used as take profit when it gives at least the minimum reward:risk.
"""
import math
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Optional

TF_MINUTES = {"M1": 1, "M5": 5, "M15": 15, "M30": 30, "H1": 60, "H4": 240, "D1": 1440, "W1": 10080}
HTF_OF = {"M1": "M15", "M5": "H1", "M15": "H4", "M30": "H4", "H1": "D1", "H4": "D1", "D1": "W1", "W1": "W1"}


def clamp(x, a, b):
    return max(a, min(b, x))


def split_symbol(name):
    n = "".join(ch for ch in name.upper() if ch.isalpha())
    return (n[:3], n[3:6]) if len(n) >= 6 else (n, "")


def ema(v, n):
    k, out, e = 2 / (n + 1), [], None
    for x in v:
        e = x if e is None else x * k + e * (1 - k)
        out.append(e)
    return out


def rsi(v, n=14):
    out = [50.0] * len(v)
    if len(v) <= n:
        return out
    g = sum(max(v[i] - v[i - 1], 0) for i in range(1, n + 1)) / n
    l = sum(max(v[i - 1] - v[i], 0) for i in range(1, n + 1)) / n
    out[n] = 100 - 100 / (1 + g / l) if l else 100.0
    for i in range(n + 1, len(v)):
        d = v[i] - v[i - 1]
        g = (g * (n - 1) + max(d, 0)) / n
        l = (l * (n - 1) + max(-d, 0)) / n
        out[i] = 100 - 100 / (1 + g / l) if l else 100.0
    return out


def atr(h, l, c, n=14):
    tr = [h[0] - l[0]] + [max(h[i] - l[i], abs(h[i] - c[i - 1]), abs(l[i] - c[i - 1])) for i in range(1, len(c))]
    out, a = [], 0.0
    for i, t in enumerate(tr):
        a = sum(tr[: i + 1]) / (i + 1) if i < n else (a * (n - 1) + t) / n
        out.append(a)
    return out


class Bars:
    def __init__(self, rates):
        self.t = [int(r["time"]) for r in rates]
        self.o = [float(r["open"]) for r in rates]
        self.h = [float(r["high"]) for r in rates]
        self.l = [float(r["low"]) for r in rates]
        self.c = [float(r["close"]) for r in rates]

    def __len__(self):
        return len(self.c)


# ---------------------------------------------------------------- SMC engine
def pivots(h, l, n):
    highs, lows = [], []
    for i in range(n, len(h) - n):
        if h[i] >= max(h[i - n:i + n + 1]) and h[i] > max(h[i - n:i]):
            highs.append((i, h[i]))
        if l[i] <= min(l[i - n:i + n + 1]) and l[i] < min(l[i - n:i]):
            lows.append((i, l[i]))
    return highs, lows


def smc_analyze(b: Bars, n=3, disp_atr=1.0):
    """Returns the current SMC read of a bar series (closed bars)."""
    o, h, l, c, N = b.o, b.h, b.l, b.c, len(b)
    if N < 4 * n + 20:
        return None
    a = atr(h, l, c, 14)
    ph, pl = pivots(h, l, n)
    conf_h = {i + n: (i, p) for i, p in ph}
    conf_l = {i + n: (i, p) for i, p in pl}
    sh = sl = None
    sh_open = sl_open = False
    trend, events, known_h, known_l = 0, [], [], []

    for j in range(N):
        if j in conf_h:
            sh, sh_open = conf_h[j], True
            known_h.append(sh)
        if j in conf_l:
            sl, sl_open = conf_l[j], True
            known_l.append(sl)
        if sh and sh_open and c[j] > sh[1]:
            events.append(_event(b, a, j, +1, sh, trend, known_l, disp_atr))
            trend, sh_open = 1, False
        if sl and sl_open and c[j] < sl[1]:
            events.append(_event(b, a, j, -1, sl, trend, known_h, disp_atr))
            trend, sl_open = -1, False

    last = events[-1] if events else None
    px, A = c[-1], a[-1] or 1e-9

    # order blocks / FVGs: newest valid, unmitigated, in trend direction
    def zone_state(z, start):
        touched = filled = False
        for k in range(start + 1, N):
            if z["dir"] > 0:
                if l[k] <= z["hi"]:
                    touched = True
                if c[k] < z["lo"]:
                    filled = True
                    break
            else:
                if h[k] >= z["lo"]:
                    touched = True
                if c[k] > z["hi"]:
                    filled = True
                    break
        return touched, filled

    ob = fvg = None
    for ev in reversed(events[-6:]):
        if ev["dir"] != trend:
            continue
        if ob is None and ev.get("ob") and ev["valid"]:
            t_, f_ = zone_state(ev["ob"], ev["i"])
            if not f_:
                ob = {**ev["ob"], "mitigated": t_, "age": N - 1 - ev["i"]}
        if fvg is None:
            for g in reversed(ev["fvgs"]):
                t_, f_ = zone_state(g, g["i"])
                if not f_:
                    fvg = {**g, "touched": t_, "age": N - 1 - g["i"]}
                    break
        if ob and fvg:
            break

    # dealing range and premium/discount
    if last:
        lo = min(l[last["origin"]:]) if last["dir"] > 0 else min(l[last["swing"]:])
        hi = max(h[last["swing"]:]) if last["dir"] > 0 else max(h[last["origin"]:])
    else:
        lo, hi = min(l[-50:]), max(h[-50:])
    rng = max(hi - lo, 1e-12)
    pct = clamp((px - lo) / rng, 0, 1)
    zone = "discount" if pct < 0.45 else "premium" if pct > 0.55 else "equilibrium"

    # liquidity pools: unswept swing highs above / lows below; equal highs/lows preferred
    above = [p for i, p in known_h if p > px and max(h[i + 1:] or [0]) < p]
    below = [p for i, p in known_l if p < px and min(l[i + 1:] or [1e18]) > p]
    eqh = _equal_levels([p for p in above], 0.1 * A)
    eql = _equal_levels([p for p in below], 0.1 * A)
    liq_above = min(eqh) if eqh else (min(above) if above else None)
    liq_below = max(eql) if eql else (max(below) if below else None)

    return {"trend": trend, "event": last, "events": events[-8:], "ob": ob, "fvg": fvg, "lo": lo, "hi": hi, "pct": pct,
            "zone": zone, "liq_above": liq_above, "liq_below": liq_below, "eq_above": bool(eqh), "eq_below": bool(eql), "atr": A}


def _event(b, a, j, d, swing, trend, opp_known, disp_atr):
    o, h, l, c = b.o, b.h, b.l, b.c
    s_i = swing[0]
    seg = range(s_i, j + 1)
    origin = min(seg, key=lambda k: l[k]) if d > 0 else max(seg, key=lambda k: h[k])
    ob_i = None
    for k in range(origin, max(origin - 6, -1), -1):
        if (d > 0 and c[k] < o[k]) or (d < 0 and c[k] > o[k]):
            ob_i = k
            break
    if ob_i is None:
        ob_i = origin
    fvgs = []
    for m in range(max(ob_i + 2, 2), j + 1):
        if d > 0 and l[m] > h[m - 2]:
            fvgs.append({"dir": 1, "lo": h[m - 2], "hi": l[m], "i": m, "kind": "FVG"})
        if d < 0 and h[m] < l[m - 2]:
            fvgs.append({"dir": -1, "lo": h[m], "hi": l[m - 2], "i": m, "kind": "FVG"})
    disp = any(abs(c[k] - o[k]) >= disp_atr * (a[k] or 1e-9) for k in range(origin, j + 1))
    sweep = False
    ref = [p for i, p in opp_known if i < origin]
    if ref:
        p = ref[-1]
        sweep = (l[origin] < p and c[origin] > p) if d > 0 else (h[origin] > p and c[origin] < p)
    return {"i": j, "dir": d, "type": "BOS" if trend == d else "CHoCH", "level": swing[1], "swing": s_i, "origin": origin,
            "ob": {"dir": d, "lo": l[ob_i], "hi": h[ob_i], "i": ob_i, "kind": "OB"}, "fvgs": fvgs, "displacement": disp,
            "valid": disp or bool(fvgs), "sweep": sweep}


def _equal_levels(levels, tol):
    s = sorted(levels)
    return [s[i] for i in range(len(s) - 1) if abs(s[i + 1] - s[i]) <= tol]


def in_killzone(ts_utc, zones):
    hr = datetime.fromtimestamp(ts_utc, tz=timezone.utc).hour
    return any(a <= hr < b for a, b in zones)


# ---------------------------------------------------------------- strategies
@dataclass
class Setup:
    side: str
    sl: float
    tp: float
    reason: str


class Strategy:
    id = code = name = ""
    default_tf, default_risk, min_bars, htf = "H1", 0.5, 60, None

    def __init__(self, cfg):
        self.enabled = bool(cfg.get("enabled", False))
        self.risk = float(cfg.get("risk", self.default_risk))
        self.timeframe = cfg.get("timeframe", self.default_tf)
        self.symbols = list(cfg.get("symbols", []))
        self.opts = cfg
        self.why = ""  # why the last evaluate() returned no setup (shown in the bridge log)
        # scalping options (config.json / state.json, per strategy)
        self.rr = float(cfg.get("rr", 2.0))                    # take profit = rr x stop distance
        self.sl_atr = float(cfg.get("sl_atr", 1.5))            # stop distance in ATRs
        self.sessions = cfg.get("sessions_utc") or []          # [[from_hour, to_hour], ...] UTC; empty = any time
        self.max_hold_bars = int(cfg.get("max_hold_bars", 0))  # time stop in bars of this timeframe; 0 = off
        self.htf_filter = bool(cfg.get("htf_filter", False))   # only trade with the higher-timeframe EMA50 trend
        self.max_open = max(1, int(cfg.get("max_open", 1)))    # positions this strategy may hold at once on the bot pair
        if self.htf_filter or cfg.get("htf"):
            self.htf = cfg.get("htf") or HTF_OF.get(self.timeframe, "H1")

    def no(self, why):
        self.why = why
        return None

    def session_block(self, now):
        """Reason string when `now` is outside the configured trading sessions, else None."""
        if self.sessions and not in_killzone(now, self.sessions):
            return "outside trading hours (" + ", ".join(f"{a:02d}-{b:02d}" for a, b in self.sessions) + " UTC)"
        return None

    def htf_block(self, ctx, side):
        """Reason string when the higher timeframe disagrees with `side`, else None."""
        if not self.htf_filter:
            return None
        h = ctx.get("htf")
        if h is None or len(h) < 60:
            return f"no {self.htf} bars for the trend filter"
        e = ema(h.c, 50)
        up, down = h.c[-1] > e[-1] and e[-1] > e[-4], h.c[-1] < e[-1] and e[-1] < e[-4]
        if (side == "BUY" and up) or (side == "SELL" and down):
            return None
        state = "uptrend" if up else "downtrend" if down else "flat"
        return f"{side.lower()} signal against the {self.htf} trend ({state}, close vs rising/falling EMA50)"

    def with_rr(self, side, entry, sl, reason):
        """Builds the Setup with TP at `rr` x the stop distance."""
        risk = abs(entry - sl)
        tp = entry + self.rr * risk if side == "BUY" else entry - self.rr * risk
        return Setup(side, sl, tp, f"{reason}, 1:{self.rr:g}")

    def to_cfg(self):
        return {**{k: v for k, v in self.opts.items() if k not in ("enabled", "risk", "timeframe", "symbols")},
                "enabled": self.enabled, "risk": self.risk, "timeframe": self.timeframe, "symbols": self.symbols}

    def evaluate(self, symbol, b: Bars, ctx) -> Optional[Setup]:
        raise NotImplementedError


class SMCStrategy(Strategy):
    """HTF structure bias -> LTF liquidity sweep + CHoCH/BOS with displacement -> entry on the
    first retrace into the unmitigated OB or FVG from discount (buys) / premium (sells), with a
    rejection close. SL beyond the zone's far side; TP at opposing liquidity, min `min_rr`."""
    id, code, name, default_tf, default_risk, min_bars = "smc", "SM-04", "SMC Sweep + OB", "M15", 0.5, 200

    def __init__(self, cfg):
        super().__init__(cfg)
        self.htf = cfg.get("htf") or HTF_OF.get(self.timeframe, "H4")
        self.require_sweep = bool(cfg.get("require_sweep", True))
        self.min_rr = float(cfg.get("min_rr", 2.0))
        self.killzones = cfg.get("killzones_utc", [[7, 10], [12, 15]])
        self.max_event_age = int(cfg.get("max_event_age_bars", 30))
        self._used = set()

    def evaluate(self, symbol, b, ctx):
        htf = ctx.get("htf")
        if self.killzones and not in_killzone(ctx["now"], self.killzones):
            zones = ", ".join(f"{a:02d}-{b_:02d}" for a, b_ in self.killzones)
            return self.no(f"outside killzones ({zones} UTC)")
        L = smc_analyze(b)
        H = smc_analyze(htf) if htf is not None and len(htf) > 60 else None
        if not L or not H:
            return self.no(f"not enough {self.timeframe}/{self.htf} bars")
        if not L["event"]:
            return self.no(f"no {self.timeframe} structure break yet")
        d, ev = L["trend"], L["event"]
        trend = lambda x: "bullish" if x > 0 else "bearish" if x < 0 else "no trend"
        if d == 0 or H["trend"] != d:
            return self.no(f"{self.htf} {trend(H['trend'])} vs {self.timeframe} {trend(d)}, need both aligned")
        age = len(b) - 1 - ev["i"]
        if age > self.max_event_age:
            return self.no(f"last {ev['type']} is {age} bars old (max {self.max_event_age})")
        if not ev["valid"]:
            return self.no(f"last {ev['type']} had no displacement or FVG")
        if self.require_sweep and not ev["sweep"] and ev["type"] != "BOS":
            return self.no("CHoCH without a liquidity sweep")
        if (d > 0 and L["zone"] == "premium") or (d < 0 and L["zone"] == "discount"):
            return self.no(f"price in {L['zone']} ({L['pct'] * 100:.0f}% of range), wrong side for a {'buy' if d > 0 else 'sell'}")
        if not L["ob"] and not L["fvg"]:
            return self.no("no unmitigated OB or FVG in trend direction")
        o, h, l, c, A = b.o[-1], b.h[-1], b.l[-1], b.c[-1], L["atr"]
        self.why = f"{trend(d)} setup armed; waiting for a rejection close inside the {'OB' if L['ob'] else 'FVG'}"
        for z in (L["ob"], L["fvg"]):
            if not z:
                continue
            key = (symbol, z["kind"], z["i"], b.t[z["i"]])
            if key in self._used:
                continue
            if d > 0 and l <= z["hi"] and c > z["lo"] and c > o:
                entry, sl = ctx["ask"], z["lo"] - 0.2 * A
                risk = entry - sl
                if risk <= 0:
                    continue
                tgt = L["liq_above"]
                tp = tgt if tgt and tgt - entry >= self.min_rr * risk else entry + self.min_rr * risk
                self._used.add(key)
                why = f"{self.htf} bullish, {self.timeframe} {ev['type']}{' after sweep' if ev['sweep'] else ''}, retrace into {z['kind']} {z['lo']:g}-{z['hi']:g} from discount"
                return Setup("BUY", sl, tp, why)
            if d < 0 and h >= z["lo"] and c < z["hi"] and c < o:
                entry, sl = ctx["bid"], z["hi"] + 0.2 * A
                risk = sl - entry
                if risk <= 0:
                    continue
                tgt = L["liq_below"]
                tp = tgt if tgt and entry - tgt >= self.min_rr * risk else entry - self.min_rr * risk
                self._used.add(key)
                why = f"{self.htf} bearish, {self.timeframe} {ev['type']}{' after sweep' if ev['sweep'] else ''}, retrace into {z['kind']} {z['lo']:g}-{z['hi']:g} from premium"
                return Setup("SELL", sl, tp, why)
        return None


class TrendFollow(Strategy):
    """EMA50/EMA200 trend filter; enters when RSI(14) resets back through 45/55 in trend direction."""
    id, code, name, default_tf, default_risk, min_bars = "trend", "TF-01", "Trend Follow", "H1", 0.5, 220

    def evaluate(self, symbol, b, ctx):
        c = b.c
        e50, e200, r = ema(c, 50), ema(c, 200), rsi(c, 14)
        a = atr(b.h, b.l, c, 14)[-1]
        if a <= 0:
            return self.no("ATR is zero")
        blocked = self.session_block(ctx["now"])
        if blocked:
            return self.no(blocked)
        bid, ask = ctx["bid"], ctx["ask"]
        side = "BUY" if e50[-1] > e200[-1] and c[-1] > e50[-1] and r[-2] < 45 <= r[-1] else \
               "SELL" if e50[-1] < e200[-1] and c[-1] < e50[-1] and r[-2] > 55 >= r[-1] else None
        if side:
            blocked = self.htf_block(ctx, side)
            if blocked:
                return self.no(blocked)
            entry = ask if side == "BUY" else bid
            sl = entry - self.sl_atr * a if side == "BUY" else entry + self.sl_atr * a
            return self.with_rr(side, entry, sl, f"{self.timeframe} {'up' if side == 'BUY' else 'down'}trend, RSI reset {r[-1]:.0f}")
        up = e50[-1] > e200[-1]
        if (c[-1] > e50[-1]) != up:
            return self.no(f"{'up' if up else 'down'}trend (EMA50 {'>' if up else '<'} EMA200) but close is {'below' if up else 'above'} EMA50")
        return self.no(f"{'up' if up else 'down'}trend, RSI {r[-1]:.0f}; waiting for RSI to cross {'up through 45' if up else 'down through 55'}")


class Breakout(Strategy):
    """Close beyond the prior 20-bar range on an expanding bar; stop at range midpoint or 1.5 ATR."""
    id, code, name, default_tf, default_risk, min_bars = "breakout", "BO-02", "Breakout", "M15", 0.75, 60
    lookback = 20

    def evaluate(self, symbol, b, ctx):
        n = self.lookback
        hh, ll = max(b.h[-n - 1:-1]), min(b.l[-n - 1:-1])
        a = atr(b.h, b.l, b.c, 14)
        if a[-2] <= 0:
            return self.no("ATR is zero")
        bid, ask, mid = ctx["bid"], ctx["ask"], (hh + ll) / 2
        if not (b.c[-1] > hh or b.c[-1] < ll):
            return self.no(f"close {b.c[-1]:g} inside the {n}-bar range {ll:g}-{hh:g}")
        if (b.h[-1] - b.l[-1]) < a[-2]:
            return self.no(f"breakout bar range {b.h[-1] - b.l[-1]:g} is smaller than ATR {a[-2]:g}")
        if not (b.c[-1] > hh and b.c[-2] <= hh) and not (b.c[-1] < ll and b.c[-2] >= ll):
            return self.no("no breakout on this bar")
        side = "BUY" if b.c[-1] > hh else "SELL"
        blocked = self.session_block(ctx["now"]) or self.htf_block(ctx, side)
        if blocked:
            return self.no(blocked)
        if side == "BUY":
            sl = max(ask - self.sl_atr * a[-1], mid)
            if ask - sl > 0:
                return self.with_rr("BUY", ask, sl, f"close above {n}-bar high {hh:g}")
            return self.no("price already back below the stop level")
        sl = min(bid + self.sl_atr * a[-1], mid)
        if sl - bid > 0:
            return self.with_rr("SELL", bid, sl, f"close below {n}-bar low {ll:g}")
        return self.no("price already back above the stop level")


class NewsFade(Strategy):
    """5-30 min after a high-impact release, fades a spike larger than 2.5 ATR once a reversal bar prints."""
    id, code, name, default_tf, default_risk, min_bars = "newsfade", "NF-03", "News Fade", "M5", 0.25, 40

    def __init__(self, cfg):
        super().__init__(cfg)
        self._used = set()

    def evaluate(self, symbol, b, ctx):
        now, curs = ctx["now"], ctx["currencies"]
        evs = [e for e in ctx["events"] if e["impact"] == "high" and e["currency"] in curs and 300 <= now - e["ts"] <= 1800]
        evs = [e for e in evs if (symbol, e["id"]) not in self._used]
        if not evs:
            return self.no(f"no high-impact {'/'.join(x for x in curs if x)} event 5-30 min ago")
        ev = max(evs, key=lambda e: e["ts"])
        t0 = ev["ts"] + ctx["server_offset"] - TF_MINUTES.get(self.timeframe, 5) * 60
        idx = [i for i, t in enumerate(b.t) if t >= t0]
        if not idx or idx[0] < 15:
            return self.no("not enough bars before the release")
        i0 = idx[0]
        a = atr(b.h[:i0], b.l[:i0], b.c[:i0], 14)[-1]
        hi, lo = max(b.h[i0:]), min(b.l[i0:])
        if a <= 0 or hi - lo < 2.5 * a:
            return self.no(f"{ev['title']} spike is {(hi - lo) / a if a > 0 else 0:.1f} ATR (needs 2.5)")
        bid, ask, move = ctx["bid"], ctx["ask"], b.c[-1] - b.o[i0]
        if move > 0 and b.c[-1] < b.o[-1]:
            sl = hi + 0.25 * a
            self._used.add((symbol, ev["id"]))
            return self.with_rr("SELL", bid, sl, f"fading {ev['title']} spike")
        if move < 0 and b.c[-1] > b.o[-1]:
            sl = lo - 0.25 * a
            self._used.add((symbol, ev["id"]))
            return self.with_rr("BUY", ask, sl, f"fading {ev['title']} spike")
        return self.no(f"{ev['title']} spike found; waiting for a reversal bar")


class Scalper(Strategy):
    """Enters on every candle close in the direction of short-term momentum (EMA20 vs EMA50; when
    they are tangled, the last candle's colour). SL `sl_atr` x ATR, TP `rr` x SL. High frequency by
    design: it has no setup quality filter beyond the optional sessions / HTF filter and the bridge's
    spread checks, so most of its edge (or loss) comes down to spread and the rr ratio."""
    id, code, name, default_tf, default_risk, min_bars = "scalper", "SC-05", "M5 Scalper", "M5", 0.2, 60

    def evaluate(self, symbol, b, ctx):
        blocked = self.session_block(ctx["now"])
        if blocked:
            return self.no(blocked)
        c = b.c
        e20, e50 = ema(c, 20), ema(c, 50)
        a = atr(b.h, b.l, c, 14)[-1]
        if a <= 0:
            return self.no("ATR is zero")
        gap = e20[-1] - e50[-1]
        if abs(gap) > 0.1 * a:
            side, why = ("BUY", "EMA20 above EMA50") if gap > 0 else ("SELL", "EMA20 below EMA50")
        elif c[-1] != b.o[-1]:
            side, why = ("BUY", "EMAs flat, last candle green") if c[-1] > b.o[-1] else ("SELL", "EMAs flat, last candle red")
        else:
            return self.no("EMAs flat and a doji candle: no direction")
        blocked = self.htf_block(ctx, side)
        if blocked:
            return self.no(blocked)
        entry = ctx["ask"] if side == "BUY" else ctx["bid"]
        sl = entry - self.sl_atr * a if side == "BUY" else entry + self.sl_atr * a
        return self.with_rr(side, entry, sl, f"{self.timeframe} scalp, {why}")


STRATEGIES = [TrendFollow, Breakout, NewsFade, SMCStrategy, Scalper]


# ---------------------------------------------------------------- scoring
def _wavg(items):
    """items: [(score -1..1 or None, weight)] -> weighted mean over available, or None."""
    av = [(s, w) for s, w in items if s is not None]
    tw = sum(w for _, w in av)
    return sum(s * w for s, w in av) / tw if tw else None


def cot_currency_score(row):
    """Speculator positioning: follow the trend in positioning, fade 3-year extremes."""
    if not row:
        return None
    pct, chg, net = row.get("pct"), row.get("chg", 0), row.get("net", 0)
    if pct is None:
        return None
    if pct >= 90:
        return -0.5
    if pct <= 10:
        return 0.5
    s = (pct - 50) / 40
    if chg and net:
        s += 0.25 if chg > 0 else -0.25
    return clamp(s, -1, 1)


def retail_score(row):
    """Contrarian: crowd long -> bearish. No signal inside 45-55%."""
    if not row or row.get("long") is None:
        return None
    lp = row["long"]
    if 45 <= lp <= 55:
        return 0.0
    return clamp(-(lp - 50) / 25, -1, 1)


def compute_signal(symbol, tf, b: Bars, htf: Optional[Bars], macro, digits, htf_name="D1"):
    """Scores 0-100 (50 = neutral) and an explained factor list.
    macro = {news:{CUR:-1..1}, bias:{CUR:-1..1}, rates:{CUR:%}, surprise:{CUR:-1..1},
             cot:{CUR:{net,pct,chg,date}}, retail:{SYMBOL:{long,short}}}"""
    c = b.c
    base, quote = split_symbol(symbol)
    fmt = lambda v: f"{v:,.{max(0, digits)}f}"
    L = smc_analyze(b)
    H = smc_analyze(htf) if htf is not None and len(htf) > 60 else None
    e50 = ema(c, 50)
    e200 = ema(c, 200) if len(c) >= 200 else ema(c, max(2, len(c) // 2))
    r = rsi(c, 14)[-1]
    f = []

    def add(group, key, label, value, score, weight, source):
        f.append({"group": group, "key": key, "label": label, "value": value,
                  "score": None if score is None else round(clamp(score, -1, 1), 3), "weight": weight, "source": source})

    # technical
    dirw = {1: "Bullish", -1: "Bearish", 0: "No structure"}
    if H:
        add("technical", "htf", f"{htf_name} structure", dirw[H["trend"]] + (f" · {H['event']['type']} {fmt(H['event']['level'])}" if H["event"] else ""),
            H["trend"] * (1.0 if H["event"] and H["event"]["type"] == "BOS" else 0.7), 0.30, "MT5 bars")
    if L:
        ev = L["event"]
        add("technical", "ltf", f"{tf} structure", dirw[L["trend"]] + (f" · {ev['type']} {fmt(ev['level'])}{' · swept liquidity' if ev['sweep'] else ''}" if ev else ""),
            L["trend"] * (0.9 if ev and ev["type"] == "BOS" else 0.6) + (0.1 * L["trend"] if ev and ev["sweep"] else 0), 0.25, "MT5 bars")
        add("technical", "pd", "Premium / discount", f"{L['zone'].title()} · {L['pct'] * 100:.0f}% of range", (0.5 - L["pct"]) * 2, 0.15, "MT5 bars")
        z = L["ob"] or L["fvg"]
        if z:
            inside = z["lo"] - 0.1 * L["atr"] <= c[-1] <= z["hi"] + 0.1 * L["atr"]
            add("technical", "zone", f"{z['kind']} {'demand' if z['dir'] > 0 else 'supply'}", f"{fmt(z['lo'])}-{fmt(z['hi'])}{' · price inside' if inside else ''}",
                z["dir"] * (0.8 if inside else 0.3), 0.05, "MT5 bars")
    add("technical", "ema", "EMA 50 / 200", "50 above 200" if e50[-1] > e200[-1] else "50 below 200",
        (0.6 if e50[-1] > e200[-1] else -0.6) + (0.4 if c[-1] > e50[-1] else -0.4), 0.15, "MT5 bars")
    add("technical", "rsi", "RSI 14", f"{r:.0f}", (r - 50) / 25, 0.10, "MT5 bars")

    # fundamental
    rates, sur, cot = macro.get("rates", {}), macro.get("surprise", {}), macro.get("cot", {})
    rb, rq = rates.get(base), rates.get(quote)
    if base in ("XAU", "XAG", "BTC", "ETH") and rq is not None:
        rb = 0.0
    if rb is not None and rq is not None:
        add("fundamental", "rate", "Policy rate differential", f"{base} {rb:.2f}% vs {quote} {rq:.2f}% ({rb - rq:+.2f}pp)", (rb - rq) / 2.0, 0.35, macro.get("rate_source", ""))
    else:
        add("fundamental", "rate", "Policy rate differential", "No rate data", None, 0.35, "")
    sb, sq = sur.get(base), sur.get(quote)
    if sb is not None or sq is not None:
        add("fundamental", "surprise", "Economic data surprises (14d)", f"{base} {sb or 0:+.2f} · {quote} {sq or 0:+.2f}", (sb or 0) - (sq or 0), 0.35, macro.get("calendar_source", ""))
    else:
        add("fundamental", "surprise", "Economic data surprises (14d)", "Needs calendar with actuals", None, 0.35, "")
    cb, cq = cot_currency_score(cot.get(base)), cot_currency_score(cot.get(quote))
    if cb is not None or cq is not None:
        pb = cot.get(base, {}).get("pct")
        pq = cot.get(quote, {}).get("pct")
        add("fundamental", "cot", "CFTC speculator positioning", f"{base} {'—' if pb is None else f'{pb:.0f}th pct'} · {quote} {'—' if pq is None else f'{pq:.0f}th pct'}",
            (cb or 0) - (cq or 0), 0.20, "CFTC COT")
    else:
        add("fundamental", "cot", "CFTC speculator positioning", "No COT data", None, 0.20, "")
    mb = macro.get("bias", {})
    if mb.get(base) or mb.get(quote):
        add("fundamental", "manual", "Your macro bias", f"{base} {mb.get(base, 0):+g} · {quote} {mb.get(quote, 0):+g}", mb.get(base, 0) - mb.get(quote, 0), 0.10, "config.json")

    # sentiment
    ns = macro.get("news", {})
    if ns.get(base) is not None or ns.get(quote) is not None:
        add("sentiment", "news", "Headline tone (24h)", f"{base} {ns.get(base, 0):+.2f} · {quote} {ns.get(quote, 0):+.2f}", ns.get(base, 0) - ns.get(quote, 0), 0.5, "RSS")
    else:
        add("sentiment", "news", "Headline tone (24h)", "No tagged headlines", None, 0.5, "")
    rt = macro.get("retail", {}).get(symbol)
    rs = retail_score(rt)
    add("sentiment", "retail", "Retail positioning (contrarian)", f"{rt['long']:.0f}% long · {rt['short']:.0f}% short" if rt else "No retail data", rs, 0.5, "Myfxbook" if rt else "")

    g = lambda grp: _wavg([(x["score"], x["weight"]) for x in f if x["group"] == grp])
    gt, gf, gs = g("technical"), g("fundamental"), g("sentiment")
    T = 50 + 50 * (gt or 0)
    F = 50 + 50 * (gf or 0)
    S = 50 + 50 * (gs or 0)
    weights = [(T, 0.5, gt), (F, 0.25, gf), (S, 0.25, gs)]
    tw = sum(w for _, w, gv in weights if gv is not None) or 1
    comp = sum(v * w for v, w, gv in weights if gv is not None) / tw
    bias = "BUY" if comp >= 58 else "SELL" if comp <= 42 else "WAIT"
    conf = int(round(clamp(50 + abs(comp - 50) * 2.2, 28, 97)))

    # reason: strongest aligned factors, then the plan
    sgn = 1 if bias == "BUY" else -1 if bias == "SELL" else 0
    ranked = sorted([x for x in f if x["score"] is not None], key=lambda x: -abs(x["score"]) * x["weight"])
    if sgn:
        ranked = [x for x in ranked if x["score"] * sgn > 0.15]
    parts = [f"{x['label']}: {x['value']}" for x in ranked[:3]]
    if L and bias != "WAIT":
        z = L["ob"] or L["fvg"]
        if z and z["dir"] == sgn:
            act = f"Waiting for retrace into {z['kind']} {fmt(z['lo'])}-{fmt(z['hi'])}."
        else:
            act = "No fresh zone; waiting for the next structure break."
    elif L:
        act = f"No edge. Liquidity at {fmt(L['liq_above']) if L['liq_above'] else '—'} above / {fmt(L['liq_below']) if L['liq_below'] else '—'} below."
    else:
        act = "Not enough bars."
    reason = (". ".join(parts) + ". " if parts else "") + act

    smc = None
    if L:
        smc = {"trend": L["trend"], "htfTrend": H["trend"] if H else 0, "htf": htf_name,
               "event": L["event"]["type"] if L["event"] else None, "eventLevel": L["event"]["level"] if L["event"] else None,
               "sweep": bool(L["event"] and L["event"]["sweep"]), "zone": L["zone"], "zonePct": round(L["pct"] * 100),
               "ob": {k: L["ob"][k] for k in ("lo", "hi", "dir")} if L["ob"] else None,
               "fvg": {k: L["fvg"][k] for k in ("lo", "hi", "dir")} if L["fvg"] else None,
               "liqAbove": L["liq_above"], "liqBelow": L["liq_below"]}
    return {"symbol": symbol, "timeframe": tf, "bias": bias, "confidence": conf, "technical": int(round(T)),
            "fundamental": int(round(F)), "sentiment": int(round(S)), "reason": reason, "factors": f, "smc": smc,
            "missing": [grp for grp, gv in (("fundamental", gf), ("sentiment", gs)) if gv is None]}

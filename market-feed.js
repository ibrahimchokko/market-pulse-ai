/* Market Pulse AI — data layer.
 * The UI only talks to a Feed: feed.on(type, fn) to receive, feed.send({type, data}) to command.
 * MockFeed simulates the MT5 bridge. WsFeed speaks the same protocol over a WebSocket
 * (default ws://localhost:8000/stream). Swap sources without touching the UI.
 *
 * Server -> client envelope: { "type": <event>, "data": <payload> }
 *   status        {state:'connecting'|'connected'|'reconnecting'|'offline', attempt?}
 *   reset         (no payload) drop all cached data
 *   account       {balance, equity, margin, freeMargin, marginLevel, todayPL, currency, mode:'DEMO'|'LIVE'}
 *   ticks         {[symbol]: {bid, ask, time}}
 *   positions     [{ticket, symbol, side, lots, entry, price, sl, tp, pnl, strategy, strategyId, openedAt}]
 *   signals       {[symbol]: {bias:'BUY'|'SELL'|'WAIT', confidence, technical, fundamental, sentiment, reason, updatedAt}}
 *   news_snapshot [newsItem]          news  {id, time, headline, currency, impact:'low'|'med'|'high', sentiment:'bull'|'bear'|'neutral'}
 *   calendar      [{id, time, title, currency, impact, forecast, previous}]
 *   strategies    [{id, code, name, enabled, winRate, trades, tradesToday, risk, symbols}]
 *   performance   {equityCurve:[number], winRate, wins, losses, netPL, maxDD, profitFactor}
 *   history       [closedTrade]       trade_closed {ticket, symbol, side, lots, entry, exit, pnl, r, reason, strategy, openedAt, closedAt}
 *   candles       {symbol, tf, bars:[{time(sec), open, high, low, close}]}   bar {symbol, tf, bar}   (focus symbol only)
 *   bot           {running, haltedAt?, symbol, gate:{ok, reason}, day:{trades, wins, losses, lossStreak}}
 *   kill_report   {closed, pnl}
 *   symbols       [{name, broker, description, digits, contract, category:'forex'|'metal'|'crypto'|'index'|'other', visible}]
 *   config        {maxPositions, dailyLossPct, dailyTargetPct, maxTradesDay, maxLossStreak, newsBlackoutMin, maxSpreadPts, dryRun, allowLive}
 *   signals[sym].levels {pdh, pdl, dayOpen, weekOpen, asiaHigh, asiaLow, atrD, dayRange, spreadPts}
 *   bridge        {terminal, server, login, tradeAllowed, accountType}
 *   notice        {level:'info'|'ok'|'warn'|'error', text}
 * Client -> server: strategy.toggle {id, enabled} · strategy.config {id, risk?, timeframe?} · position.close {ticket}
 *   position.modify {ticket, sl, tp} · order.open {symbol, side, lots, sl, tp} · bot.kill {} · bot.arm {} · bot.symbol {symbol}
 *   subscribe {symbol, timeframe} · watchlist.set {symbols} · config.set {maxPositions?, dailyLossPct?, dailyTargetPct?, maxTradesDay?, maxLossStreak?, newsBlackoutMin?, maxSpreadPts?, dryRun?}
 *   account.connect {platform:'mt5'|'mt4'|'mt5cloud'|'bybit'|'bingx', login?, password?, server?, metaapiToken?, apiKey?, apiSecret?, demo?} · account.disconnect {}
 * The real implementation is bridge/mt5_bridge.py (MetaTrader 5, Windows).
 */
(function () {
  const SYMBOLS = {
    EURUSD: { price: 1.08547, digits: 5, vol: 0.00011, spread: 0.00008, contract: 100000, lev: 100, base: 'EUR', quote: 'USD', label: 'EUR', sl: 0.0020, cat: 'forex', desc: 'Euro vs US Dollar' },
    XAUUSD: { price: 2648.35, digits: 2, vol: 0.42, spread: 0.24, contract: 100, lev: 100, base: 'XAU', quote: 'USD', label: 'gold', sl: 7.5, cat: 'metal', desc: 'Gold vs US Dollar' },
    GBPUSD: { price: 1.27184, digits: 5, vol: 0.00013, spread: 0.00011, contract: 100000, lev: 100, base: 'GBP', quote: 'USD', label: 'GBP', sl: 0.0024, cat: 'forex', desc: 'Pound Sterling vs US Dollar' },
    BTCUSD: { price: 96420.5, digits: 1, vol: 28, spread: 14, contract: 1, lev: 5, base: 'BTC', quote: 'USD', label: 'BTC', sl: 650, cat: 'crypto', desc: 'Bitcoin vs US Dollar' },
    AUDUSD: { price: 0.65812, digits: 5, vol: 0.00009, spread: 0.00009, contract: 100000, lev: 100, base: 'AUD', quote: 'USD', label: 'AUD', sl: 0.0016, cat: 'forex', desc: 'Australian Dollar vs US Dollar' },
    NZDUSD: { price: 0.59874, digits: 5, vol: 0.00008, spread: 0.00012, contract: 100000, lev: 100, base: 'NZD', quote: 'USD', label: 'NZD', sl: 0.0015, cat: 'forex', desc: 'New Zealand Dollar vs US Dollar' },
    XAGUSD: { price: 31.142, digits: 3, vol: 0.012, spread: 0.025, contract: 5000, lev: 100, base: 'XAG', quote: 'USD', label: 'silver', sl: 0.22, cat: 'metal', desc: 'Silver vs US Dollar' },
    ETHUSD: { price: 3412.65, digits: 2, vol: 2.1, spread: 1.8, contract: 1, lev: 5, base: 'ETH', quote: 'USD', label: 'ETH', sl: 48, cat: 'crypto', desc: 'Ethereum vs US Dollar' },
    USDJPY: { price: 152.384, digits: 3, vol: 0.012, spread: 0.012, contract: 656, lev: 100, base: 'USD', quote: 'JPY', label: 'USD', sl: 0.32, cat: 'forex', desc: 'US Dollar vs Japanese Yen' },
    USDCHF: { price: 0.80512, digits: 5, vol: 0.00008, spread: 0.00013, contract: 124200, lev: 100, base: 'USD', quote: 'CHF', label: 'USD', sl: 0.0017, cat: 'forex', desc: 'US Dollar vs Swiss Franc' },
    USDCAD: { price: 1.37804, digits: 5, vol: 0.0001, spread: 0.00014, contract: 72570, lev: 100, base: 'USD', quote: 'CAD', label: 'USD', sl: 0.0021, cat: 'forex', desc: 'US Dollar vs Canadian Dollar' },
    EURGBP: { price: 0.84216, digits: 5, vol: 0.00006, spread: 0.00012, contract: 127100, lev: 100, base: 'EUR', quote: 'GBP', label: 'EUR', sl: 0.0012, cat: 'forex', desc: 'Euro vs Pound Sterling' },
    EURJPY: { price: 165.214, digits: 3, vol: 0.014, spread: 0.018, contract: 656, lev: 100, base: 'EUR', quote: 'JPY', label: 'EUR', sl: 0.38, cat: 'forex', desc: 'Euro vs Japanese Yen' },
    GBPJPY: { price: 193.762, digits: 3, vol: 0.019, spread: 0.025, contract: 656, lev: 100, base: 'GBP', quote: 'JPY', label: 'GBP', sl: 0.48, cat: 'forex', desc: 'Pound Sterling vs Japanese Yen' },
    AUDJPY: { price: 100.284, digits: 3, vol: 0.011, spread: 0.016, contract: 656, lev: 100, base: 'AUD', quote: 'JPY', label: 'AUD', sl: 0.28, cat: 'forex', desc: 'Australian Dollar vs Japanese Yen' },
    XPTUSD: { price: 984.6, digits: 2, vol: 0.6, spread: 0.9, contract: 50, lev: 100, base: 'XPT', quote: 'USD', label: 'platinum', sl: 11, cat: 'metal', desc: 'Platinum vs US Dollar' },
    USOIL: { price: 71.42, digits: 2, vol: 0.035, spread: 0.03, contract: 1000, lev: 20, base: 'OIL', quote: 'USD', label: 'crude', sl: 0.85, cat: 'energy', desc: 'WTI Crude Oil' },
    UKOIL: { price: 75.08, digits: 2, vol: 0.035, spread: 0.04, contract: 1000, lev: 20, base: 'OIL', quote: 'USD', label: 'Brent', sl: 0.85, cat: 'energy', desc: 'Brent Crude Oil' },
    NGAS: { price: 2.846, digits: 3, vol: 0.004, spread: 0.006, contract: 10000, lev: 20, base: 'GAS', quote: 'USD', label: 'nat gas', sl: 0.07, cat: 'energy', desc: 'Natural Gas' },
    US500: { price: 5821.4, digits: 1, vol: 1.4, spread: 0.5, contract: 1, lev: 20, base: 'SPX', quote: 'USD', label: 'S&P 500', sl: 18, cat: 'index', desc: 'S&P 500 Index' },
    NAS100: { price: 20446.8, digits: 1, vol: 5.5, spread: 1.2, contract: 1, lev: 20, base: 'NDX', quote: 'USD', label: 'Nasdaq', sl: 62, cat: 'index', desc: 'Nasdaq 100 Index' },
    US30: { price: 42611, digits: 1, vol: 9, spread: 2.4, contract: 1, lev: 20, base: 'DJI', quote: 'USD', label: 'Dow', sl: 115, cat: 'index', desc: 'Dow Jones 30 Index' },
    GER40: { price: 19352.5, digits: 1, vol: 5.5, spread: 1.5, contract: 1, lev: 20, base: 'DAX', quote: 'USD', label: 'DAX', sl: 58, cat: 'index', desc: 'Germany 40 Index' },
    AAPL: { price: 228.42, digits: 2, vol: 0.11, spread: 0.04, contract: 1, lev: 5, base: 'AAPL', quote: 'USD', label: 'Apple', sl: 2.6, cat: 'stock', desc: 'Apple Inc.' },
    NVDA: { price: 132.71, digits: 2, vol: 0.16, spread: 0.03, contract: 1, lev: 5, base: 'NVDA', quote: 'USD', label: 'Nvidia', sl: 3.2, cat: 'stock', desc: 'NVIDIA Corp.' },
    TSLA: { price: 248.06, digits: 2, vol: 0.32, spread: 0.06, contract: 1, lev: 5, base: 'TSLA', quote: 'USD', label: 'Tesla', sl: 6.4, cat: 'stock', desc: 'Tesla Inc.' },
    MSFT: { price: 418.17, digits: 2, vol: 0.18, spread: 0.06, contract: 1, lev: 5, base: 'MSFT', quote: 'USD', label: 'Microsoft', sl: 4.4, cat: 'stock', desc: 'Microsoft Corp.' },
    AMZN: { price: 186.52, digits: 2, vol: 0.14, spread: 0.04, contract: 1, lev: 5, base: 'AMZN', quote: 'USD', label: 'Amazon', sl: 2.8, cat: 'stock', desc: 'Amazon.com Inc.' },
    META: { price: 582.34, digits: 2, vol: 0.33, spread: 0.1, contract: 1, lev: 5, base: 'META', quote: 'USD', label: 'Meta', sl: 7.2, cat: 'stock', desc: 'Meta Platforms Inc.' },
    SOLUSD: { price: 172.36, digits: 2, vol: 0.24, spread: 0.08, contract: 1, lev: 5, base: 'SOL', quote: 'USD', label: 'SOL', sl: 4.6, cat: 'crypto', desc: 'Solana vs US Dollar' },
    XRPUSD: { price: 0.5421, digits: 4, vol: 0.0009, spread: 0.0006, contract: 1000, lev: 5, base: 'XRP', quote: 'USD', label: 'XRP', sl: 0.014, cat: 'crypto', desc: 'Ripple vs US Dollar' },
    BNBUSD: { price: 585.4, digits: 2, vol: 0.6, spread: 0.3, contract: 1, lev: 5, base: 'BNB', quote: 'USD', label: 'BNB', sl: 12, cat: 'crypto', desc: 'BNB vs US Dollar' },
    DOGEUSD: { price: 0.11842, digits: 5, vol: 0.00022, spread: 0.00012, contract: 10000, lev: 5, base: 'DOGE', quote: 'USD', label: 'DOGE', sl: 0.0035, cat: 'crypto', desc: 'Dogecoin vs US Dollar' },
    ADAUSD: { price: 0.3612, digits: 4, vol: 0.0007, spread: 0.0004, contract: 1000, lev: 5, base: 'ADA', quote: 'USD', label: 'ADA', sl: 0.01, cat: 'crypto', desc: 'Cardano vs US Dollar' },
  };
  const TF_SEC = { M1: 60, M5: 300, M15: 900, M30: 1800, H1: 3600, H4: 14400, D1: 86400, W1: 604800 };
  const STRATS = [
    { id: 'trend', code: 'TF-01', name: 'Trend Follow', risk: 0.5, timeframe: 'H1', symbols: ['EURUSD', 'XAUUSD', 'GBPUSD'], enabled: true },
    { id: 'breakout', code: 'BO-02', name: 'Breakout', risk: 0.75, timeframe: 'M15', symbols: ['XAUUSD', 'BTCUSD', 'GBPUSD'], enabled: true },
    { id: 'newsfade', code: 'NF-03', name: 'News Fade', risk: 0.25, timeframe: 'M5', symbols: ['EURUSD', 'GBPUSD'], enabled: false },
    { id: 'smc', code: 'SM-04', name: 'SMC Sweep + OB', risk: 0.5, timeframe: 'M15', symbols: ['EURUSD', 'GBPUSD', 'XAUUSD'], enabled: true },
  ];
  const HEADLINES = [
    ['OPEC+ signals output hike delay; WTI jumps 2.1% to session high', 'OIL', 'high', 'bull'],
    ['EIA: US crude inventories rise 4.3M barrels vs 1.2M draw expected', 'OIL', 'high', 'bear'],
    ['Nvidia guides data-center revenue above consensus; shares up 4% after hours', 'NVDA', 'high', 'bull'],
    ['S&P 500 futures slip 0.4% as 10-year yield climbs to 4.18%', 'SPX', 'med', 'bear'],
    ['Tesla deliveries miss estimates for the quarter; stock falls premarket', 'TSLA', 'med', 'bear'],
    ['Solana network fees hit record as DEX volume tops $4B in 24h', 'SOL', 'med', 'bull'],
    ['BoJ official: "no urgency" to raise rates further; yen weakens', 'JPY', 'high', 'bear'],
    ['Silver breaks above $31 on industrial demand and softer dollar', 'XAG', 'med', 'bull'],
    ['US initial jobless claims 219K vs 226K expected', 'USD', 'high', 'bull'],
    ['ECB President: inflation path "broadly on track", further cuts data-dependent', 'EUR', 'high', 'neutral'],
    ['Gold extends gains as 10-year Treasury yield slips below 4.10%', 'XAU', 'med', 'bull'],
    ['UK services PMI revised up to 53.2 from 52.8 flash', 'GBP', 'med', 'bull'],
    ['Spot bitcoin ETFs log $480M net inflows, third straight session', 'BTC', 'med', 'bull'],
    ['Fed Governor: "no rush" to ease while core PCE stays sticky', 'USD', 'high', 'bull'],
    ['German factory orders fall 1.8% m/m, weakest reading since spring', 'EUR', 'med', 'bear'],
    ['BoE Governor signals gradual approach to further rate cuts', 'GBP', 'high', 'bear'],
    ['Crude slips 2% on OPEC+ supply signals; risk tone mixed', 'USD', 'low', 'neutral'],
    ['On-chain trackers flag 12,000 BTC moved to exchange wallets', 'BTC', 'low', 'bear'],
    ['Eurozone flash CPI 2.1% y/y, in line with consensus', 'EUR', 'high', 'neutral'],
    ['US 10-year yield climbs to 4.22% ahead of CPI release', 'USD', 'med', 'bull'],
    ['Gold ETF holdings rise for a fifth consecutive week', 'XAU', 'low', 'bull'],
    ['UK retail sales −0.4% m/m vs +0.2% expected', 'GBP', 'high', 'bear'],
    ['ISM services 54.1 beats forecast; dollar firms across the board', 'USD', 'high', 'bull'],
    ['Bund–OAT spread widens 6bp on French budget concerns', 'EUR', 'med', 'bear'],
    ['Central bank gold purchases hit 9-month high, survey shows', 'XAU', 'med', 'bull'],
    ['Bitcoin funding rates turn negative as perp open interest drops', 'BTC', 'med', 'bear'],
    ['SNB sight deposits steady; franc little changed', 'CHF', 'low', 'neutral'],
    ['US consumer confidence 98.7 vs 101.0 expected', 'USD', 'med', 'bear'],
  ];
  const rnd = (a, b) => a + Math.random() * (b - a);
  const gauss = () => { let u = 0, v = 0; while (!u) u = Math.random(); while (!v) v = Math.random(); return Math.sqrt(-2 * Math.log(u)) * Math.cos(2 * Math.PI * v); };
  const clamp = (v, a, b) => Math.max(a, Math.min(b, v));
  const round = (v, d) => Math.round(v * Math.pow(10, d)) / Math.pow(10, d);
  const pick = (a) => a[Math.floor(Math.random() * a.length)];

  class Emitter {
    constructor() { this._h = {}; }
    on(t, fn) { (this._h[t] = this._h[t] || new Set()).add(fn); return () => this._h[t].delete(fn); }
    emit(t, d) { (this._h[t] || []).forEach((fn) => { try { fn(d); } catch (e) { console.error(e); } }); }
  }

  class MockFeed extends Emitter {
    constructor(o = {}) { super(); this.scenario = o.scenario || 'live'; this.mode = o.mode || 'DEMO'; this.status = 'offline'; this._seed(); }

    _seed() {
      const now = Date.now();
      const d = new Date(now);
      let ss = Date.UTC(d.getUTCFullYear(), d.getUTCMonth(), d.getUTCDate(), 21);
      if (ss > now) ss -= 86400e3;
      this.sessionStart = ss;
      this.ticket = 48213000;
      this._n = 0; this._nid = 0; this._wasEmpty = false;
      this.prices = {};
      for (const k in SYMBOLS) { const s = SYMBOLS[k]; this.prices[k] = { mid: s.price, bid: round(s.price - s.spread / 2, s.digits), ask: round(s.price + s.spread / 2, s.digits) }; }
      this.strategies = STRATS.map((s) => ({ ...s, symbols: [...s.symbols] }));
      this.history = this._seedHistory(now, ss);
      const chron = [...this.history].reverse();
      this.balance = round(10000 + chron.reduce((a, t) => a + t.pnl, 0), 2);
      this.dayStart = round(10000 + chron.filter((t) => t.closedAt < ss).reduce((a, t) => a + t.pnl, 0), 2);
      let eq = 10000; this.equityCurve = [eq];
      chron.forEach((t) => { for (let i = 0; i < 3; i++) this.equityCurve.push(round(eq + t.pnl * (i / 3) + gauss() * 18, 2)); eq += t.pnl; this.equityCurve.push(round(eq, 2)); });
      this.bot = { running: true, symbol: (this.bot && this.bot.symbol) || 'EURUSD' };
      this._sigT = { EURUSD: { t: 68, f: 58, s: 64, x: 0 }, XAUUSD: { t: 34, f: 42, s: 38, x: 1 }, GBPUSD: { t: 52, f: 47, s: 55, x: 2 }, BTCUSD: { t: 63, f: 55, s: 71, x: 1 } };
      for (const k in SYMBOLS) if (!this._sigT[k]) this._sigT[k] = { t: rnd(30, 70), f: rnd(35, 65), s: rnd(35, 65), x: Math.floor(Math.random() * 3) };
      this.watchlist = ['EURUSD', 'XAUUSD', 'GBPUSD', 'BTCUSD']; this.tf = 'H1';
      this.config = { maxPositions: 4, dailyLossPct: 3, dailyTargetPct: 1.5, maxTradesDay: 4, maxLossStreak: 2, newsBlackoutMin: 30, maxSpreadPts: 35, dryRun: false, allowLive: false };
      this._sigV = {};
      for (const k in this._sigT) { const t = this._sigT[k]; this._sigV[k] = { t: t.t, f: t.f, s: t.s }; }
      this.signals = {}; this._computeSignals();
      const mk = (sym, side, lots, off, sid, ageMin, exitIn) => {
        const S = SYMBOLS[sym], p = this.prices[sym], dir = side === 'BUY' ? 1 : -1, st = this.strategies.find((s) => s.id === sid);
        const entry = round(p.mid - dir * off * S.sl, S.digits);
        return { ticket: ++this.ticket + 900, symbol: sym, side, lots, entry, price: entry, pnl: 0, sl: round(entry - dir * S.sl, S.digits), tp: round(entry + dir * 2 * S.sl, S.digits), strategy: st.code, strategyId: sid, openedAt: now - ageMin * 60e3, exitAt: now + exitIn };
      };
      this.positions = [mk('EURUSD', 'BUY', 0.5, 0.38, 'trend', 22, 14000)];
      this.positions.forEach((p) => this._mark(p));
      this._hl = Math.floor(Math.random() * HEADLINES.length);
      this.news = [];
      let t = now - 60e3;
      for (let i = 0; i < 6; i++) { this.news.push(this._mkNews(t)); t -= rnd(2, 9) * 60e3; }
      this._nextNewsAt = now + 6000;
      this.calendar = [
        { id: 'c1', time: now + (42 * 60 + 18) * 1000, title: 'US CPI m/m', currency: 'USD', impact: 'high', forecast: '0.3%', previous: '0.4%' },
        { id: 'c2', time: now + (2 * 3600 + 12 * 60) * 1000, title: 'FOMC Meeting Minutes', currency: 'USD', impact: 'high', forecast: '—', previous: '—' },
        { id: 'c3', time: now + (5 * 3600 + 40 * 60) * 1000, title: 'UK GDP m/m', currency: 'GBP', impact: 'high', forecast: '0.2%', previous: '0.0%' },
        { id: 'c4', time: now + 9 * 3600e3, title: 'ECB Main Refinancing Rate', currency: 'EUR', impact: 'high', forecast: '2.15%', previous: '2.15%' },
      ];
    }

    _seedHistory(now, ss) {
      const out = [];
      const add = (time) => {
        const st = pick(STRATS), sym = pick(st.symbols), S = SYMBOLS[sym];
        const side = Math.random() < 0.5 ? 'BUY' : 'SELL', dir = side === 'BUY' ? 1 : -1;
        const lots = clamp(round((10500 * st.risk) / 100 / (S.sl * S.contract), 2), 0.01, 5);
        const win = Math.random() < 0.57;
        const R = win ? (Math.random() < 0.35 ? 2 : rnd(0.3, 1.6)) : (Math.random() < 0.5 ? -1 : -rnd(0.2, 0.9));
        const entry = round(S.price * (1 + gauss() * 0.006), S.digits);
        const exit = round(entry + dir * R * S.sl, S.digits);
        const pnl = round((exit - entry) * dir * lots * S.contract, 2);
        out.push({ ticket: ++this.ticket, symbol: sym, side, lots, entry, exit, sl: round(entry - dir * S.sl, S.digits), tp: round(entry + dir * 2 * S.sl, S.digits), pnl, r: round(pnl / (S.sl * lots * S.contract), 2), reason: R === 2 ? 'TP' : R === -1 ? 'SL' : 'BOT EXIT', strategy: st.code, strategyId: st.id, openedAt: time - rnd(8, 140) * 60e3, closedAt: time });
      };
      let t = ss - 30 * 86400e3;
      while ((t += rnd(3, 9) * 3600e3) < ss) { const wd = new Date(t).getUTCDay(); if (wd !== 0 && wd !== 6) add(t); }
      const k = Math.min(5, Math.floor((now - ss) / (45 * 60e3)));
      for (let i = 0; i < k; i++) add(ss + ((i + 0.5) * (now - ss - 10 * 60e3)) / k);
      return out.sort((a, b) => b.closedAt - a.closedAt);
    }

    _mkNews(time) {
      const h = HEADLINES[this._hl++ % HEADLINES.length];
      return { id: 'n' + ++this._nid, time, headline: h[0], currency: h[1], impact: h[2], sentiment: h[3] };
    }

    _makeEmpty() {
      this._stop();
      this.positions = []; this.history = []; this.news = []; this.strategies = []; this.calendar = []; this.signals = {};
      this.equityCurve = []; this.balance = 10000; this.dayStart = 10000; this._wasEmpty = true;
    }

    connect() { this._setStatus('connecting'); clearTimeout(this._bootT); this._bootT = setTimeout(() => this._apply(), 900); }
    disconnect() { this._stop(); clearTimeout(this._bootT); this._setStatus('offline'); }
    setScenario(s) { this.scenario = s; clearTimeout(this._bootT); this._apply(); }
    setMode(m) { this.mode = m; if (this.status === 'connected') this.emit('account', this._account()); }

    _apply() {
      switch (this.scenario) {
        case 'loading': this._stop(); this.emit('reset'); this._setStatus('connecting'); break;
        case 'reconnecting': this._stop(); this._setStatus('reconnecting', 2); break;
        case 'offline': this._stop(); this._setStatus('offline'); break;
        case 'empty': this._makeEmpty(); this.emit('reset'); this._setStatus('connected'); this._snapshot(); this._start(); break;
        default: if (this._wasEmpty) this._seed(); this._setStatus('connected'); this._snapshot(); this._start();
      }
    }
    _setStatus(state, attempt) { this.status = state; this.emit('status', { state, attempt: attempt || 0 }); }
    _start() { if (!this._iv) this._iv = setInterval(() => this._tick(), 1000); }
    _stop() { clearInterval(this._iv); this._iv = null; }

    _snapshot() {
      const now = Date.now();
      this.emit('bridge', { terminal: 'Mock feed (simulated)', server: 'Simulated', login: null, tradeAllowed: true, accountType: this.mode });
      this.emit('symbols', Object.keys(SYMBOLS).map((k) => ({ name: k, broker: k, base: k, description: SYMBOLS[k].desc, digits: SYMBOLS[k].digits, contract: SYMBOLS[k].contract, category: SYMBOLS[k].cat, visible: true })));
      this.emit('config', { ...this.config });
      this.emit('account', this._account());
      this.emit('ticks', this._ticks(now));
      this.emit('positions', this._pos());
      this.emit('signals', this.signals);
      this.emit('news_snapshot', this.news.slice());
      this.emit('calendar', this.calendar.slice());
      this.emit('macro', this._macro());
      this.emit('strategies', this._stratView());
      this.emit('performance', this._perf());
      this.emit('history', this.history.slice());
      this.emit('bot', this._botView());
    }

    _ticks(now) { const o = {}; for (const k in this.prices) o[k] = { bid: this.prices[k].bid, ask: this.prices[k].ask, time: now }; return o; }
    _pos() { return this.positions.map((p) => { const { exitAt, ...rest } = p; return rest; }); }

    _tick() {
      this._n++;
      const now = Date.now();
      for (const k in SYMBOLS) {
        const S = SYMBOLS[k], p = this.prices[k], sig = this.signals[k];
        const drift = sig ? ((sig.technical - 50) / 50) * S.vol * 0.12 : 0;
        p.mid += gauss() * S.vol + drift;
        p.bid = round(p.mid - S.spread / 2, S.digits); p.ask = round(p.mid + S.spread / 2, S.digits);
      }
      this.emit('ticks', this._ticks(now));
      if (this.focus && SYMBOLS[this.focus.symbol]) this.emit('bar', { symbol: this.focus.symbol, tf: this.focus.tf, bar: { ...this._tickBar(this.focus.symbol, this.focus.tf) } });
      for (const pos of [...this.positions]) {
        this._mark(pos);
        const buy = pos.side === 'BUY';
        if (pos.sl && (buy ? pos.price <= pos.sl : pos.price >= pos.sl)) this._close(pos, 'SL');
        else if (pos.tp && (buy ? pos.price >= pos.tp : pos.price <= pos.tp)) this._close(pos, 'TP');
        else if (now >= pos.exitAt) this._close(pos, 'BOT EXIT');
      }
      if (this.bot.running && this.positions.length < this.config.maxPositions && Math.random() < 0.07) this._open();
      if (this._n % 2 === 0 && Object.keys(this.signals).length) { this._drift(); this._computeSignals(); this.emit('signals', this.signals); this.emit('bot', this._botView()); }
      if (now >= this._nextNewsAt && this.scenario !== 'empty') {
        const n = this._mkNews(now); this.news.unshift(n); this.news.length = Math.min(this.news.length, 40);
        this._nudge(n); this.emit('news', n); this._nextNewsAt = now + rnd(7000, 13000);
      }
      if (this._n % 4 === 0) { this.equityCurve.push(round(this._equity(), 2)); if (this.equityCurve.length > 160) this.equityCurve.shift(); }
      this.emit('positions', this._pos());
      this.emit('account', this._account());
      if (this._n % 2 === 0) this.emit('performance', this._perf());
    }

    _mark(pos) {
      const S = SYMBOLS[pos.symbol], p = this.prices[pos.symbol], dir = pos.side === 'BUY' ? 1 : -1;
      pos.price = pos.side === 'BUY' ? p.bid : p.ask;
      pos.pnl = round((pos.price - pos.entry) * dir * pos.lots * S.contract, 2);
    }

    _open() {
      const strats = this.strategies.filter((s) => s.enabled); if (!strats.length) return;
      const st = pick(strats), sym = this.bot.symbol;
      if (!this._gate().ok) return;
      if (!SYMBOLS[sym] || this.positions.some((p) => p.symbol === sym && p.strategyId !== 'manual')) return;
      const S = SYMBOLS[sym], p = this.prices[sym], sig = this.signals[sym];
      const side = sig && sig.bias !== 'WAIT' ? sig.bias : Math.random() < 0.5 ? 'BUY' : 'SELL', dir = side === 'BUY' ? 1 : -1;
      const entry = side === 'BUY' ? p.ask : p.bid;
      const lots = clamp(round((this.balance * st.risk) / 100 / (S.sl * S.contract), 2), 0.01, 5);
      const now = Date.now();
      this.positions.push({ ticket: ++this.ticket + 900, symbol: sym, side, lots, entry, price: entry, pnl: 0, sl: round(entry - dir * S.sl, S.digits), tp: round(entry + dir * 2 * S.sl, S.digits), strategy: st.code, strategyId: st.id, openedAt: now, exitAt: now + rnd(22000, 60000) });
    }

    _close(pos, reason, silent) {
      this._mark(pos);
      this.positions = this.positions.filter((p) => p.ticket !== pos.ticket);
      const S = SYMBOLS[pos.symbol];
      const trade = { ticket: pos.ticket, symbol: pos.symbol, side: pos.side, lots: pos.lots, entry: pos.entry, exit: pos.price, sl: pos.sl, tp: pos.tp, pnl: pos.pnl, r: pos.sl ? round(pos.pnl / (Math.abs(pos.entry - pos.sl) * pos.lots * S.contract), 2) : null, reason, strategy: pos.strategy, strategyId: pos.strategyId, openedAt: pos.openedAt, closedAt: Date.now() };
      this.balance = round(this.balance + pos.pnl, 2);
      this.history.unshift(trade); if (this.history.length > 200) this.history.pop();
      this.equityCurve.push(round(this._equity(), 2));
      if (!silent) {
        this.emit('trade_closed', trade);
        this.emit('history', this.history.slice());
        this.emit('strategies', this._stratView());
        this.emit('performance', this._perf());
      }
      return trade;
    }

    _drift() {
      for (const k in this._sigT) {
        const T = this._sigT[k], V = this._sigV[k];
        if (Math.random() < 0.025) { T.t = clamp(T.t + gauss() * 14, 18, 86); T.f = clamp(T.f + gauss() * 8, 20, 82); T.x = Math.floor(Math.random() * 3); }
        V.t = clamp(V.t + (T.t - V.t) * 0.08 + gauss() * 1.1, 2, 98);
        V.f = clamp(V.f + (T.f - V.f) * 0.05 + gauss() * 0.5, 2, 98);
        V.s = clamp(V.s + (T.s - V.s) * 0.06 + gauss() * 0.9, 2, 98);
        T.s += (55 - T.s) * 0.01;
      }
    }

    _nudge(n) {
      for (const k in SYMBOLS) {
        const S = SYMBOLS[k], T = this._sigT[k]; if (!T) continue;
        const w = n.impact === 'high' ? 12 : n.impact === 'med' ? 7 : 3;
        const sg = n.sentiment === 'bull' ? 1 : n.sentiment === 'bear' ? -1 : 0;
        if (S.base === n.currency) T.s = clamp(T.s + sg * w, 10, 92);
        else if (S.quote === n.currency) T.s = clamp(T.s - sg * w * 0.6, 10, 92);
      }
    }

    _computeSignals() {
      const now = Date.now();
      for (const k in this._sigV) {
        const V = this._sigV[k], T = this._sigT[k];
        const t = Math.round(V.t), f = Math.round(V.f), s = Math.round(V.s);
        const comp = 0.5 * t + 0.25 * f + 0.25 * s;
        const bias = comp >= 58 ? 'BUY' : comp <= 42 ? 'SELL' : 'WAIT';
        const confidence = Math.round(clamp(50 + Math.abs(comp - 50) * 2.2, 28, 97));
        this.signals[k] = { symbol: k, timeframe: this.tf, bias, confidence, technical: t, fundamental: f, sentiment: s, reason: this._reason(k, t, f, s, bias, confidence, T.x), updatedAt: now, levels: this._levels(k), ...this._analysis(k, t, f, s) };
      }
    }

    _bars(sym, tf) {
      const key = sym + '|' + tf, S = SYMBOLS[sym], sec = TF_SEC[tf] || 3600;
      if (!S) return [];
      if (!this._cdl) this._cdl = {};
      if (!this._cdl[key]) {
        const N = 320, sig = S.vol * Math.sqrt(sec / 1.6) * 0.55, now = Math.floor(Date.now() / 1000), t0 = now - (now % sec);
        let c = this.prices[sym].mid, drift = 0; const out = [];
        for (let i = 0; i < N; i++) {
          if (i % 40 === 0) drift = gauss() * sig * 0.18;
          const o = c - drift - gauss() * sig, h = Math.max(o, c) + Math.abs(gauss()) * sig * 0.45, l = Math.min(o, c) - Math.abs(gauss()) * sig * 0.45;
          out.push({ time: t0 - i * sec, open: round(o, S.digits), high: round(h, S.digits), low: round(l, S.digits), close: round(c, S.digits) });
          c = o;
        }
        this._cdl[key] = out.reverse();
      }
      return this._cdl[key];
    }
    _tickBar(sym, tf) {
      const bars = this._bars(sym, tf), S = SYMBOLS[sym], sec = TF_SEC[tf] || 3600, px = round(this.prices[sym].mid, S.digits), now = Math.floor(Date.now() / 1000);
      let last = bars[bars.length - 1];
      if (now >= last.time + sec) { last = { time: now - (now % sec), open: last.close, high: Math.max(last.close, px), low: Math.min(last.close, px), close: px }; bars.push(last); if (bars.length > 600) bars.shift(); }
      else { last.close = px; last.high = Math.max(last.high, px); last.low = Math.min(last.low, px); }
      return last;
    }

    _levels(k) {
      const S = SYMBOLS[k], px = this.prices[k].mid, d = S.digits, a = S.sl * 2.6;
      if (!this._lv) this._lv = {};
      if (!this._lv[k]) { const o = px + gauss() * a * 0.3; this._lv[k] = { pdh: o + a * rnd(0.35, 0.6), pdl: o - a * rnd(0.35, 0.6), dayOpen: o + gauss() * a * 0.1, weekOpen: o + gauss() * a * 0.6, asiaHigh: o + a * rnd(0.12, 0.25), asiaLow: o - a * rnd(0.12, 0.25), atrD: a, hi: px, lo: px }; }
      const L = this._lv[k]; L.hi = Math.max(L.hi, px); L.lo = Math.min(L.lo, px);
      const r = (v) => round(v, d);
      return { pdh: r(L.pdh), pdl: r(L.pdl), dayOpen: r(L.dayOpen), weekOpen: r(L.weekOpen), asiaHigh: r(L.asiaHigh), asiaLow: r(L.asiaLow), atrD: r(L.atrD), dayRange: r(L.hi - L.lo + a * 0.35), spreadPts: Math.round(S.spread / Math.pow(10, -d)) };
    }

    _dayStats() {
      const d0 = this._utc0(), today = this.history.filter((t) => t.closedAt >= d0 && t.strategyId !== 'manual');
      let streak = 0; for (const t of today) { if (t.pnl < 0) streak++; else break; }
      const opened = this.positions.filter((p) => p.openedAt >= d0 && p.strategyId !== 'manual').length;
      return { trades: today.length + opened, wins: today.filter((t) => t.pnl > 0).length, losses: today.filter((t) => t.pnl < 0).length, lossStreak: streak };
    }
    _utc0() { const n = new Date(); return Date.UTC(n.getUTCFullYear(), n.getUTCMonth(), n.getUTCDate()); }
    _gate() {
      const c = this.config, ds = this._dayStats(), d0 = this._utc0();
      const pl = this.history.filter((t) => t.closedAt >= d0).reduce((a, t) => a + t.pnl, 0) + this.positions.reduce((a, p) => a + p.pnl, 0);
      const start = this.balance - this.history.filter((t) => t.closedAt >= d0).reduce((a, t) => a + t.pnl, 0);
      if (c.dailyTargetPct && pl >= (start * c.dailyTargetPct) / 100) return { ok: false, reason: `Daily target +${c.dailyTargetPct}% reached. No new entries until 00:00 UTC.` };
      if (c.maxTradesDay && ds.trades >= c.maxTradesDay) return { ok: false, reason: `${ds.trades} of ${c.maxTradesDay} trades used today.` };
      if (c.maxLossStreak && ds.lossStreak >= c.maxLossStreak) return { ok: false, reason: `${ds.lossStreak} losses in a row. Paused for the day to avoid tilt.` };
      if (c.newsBlackoutMin) {
        const S = SYMBOLS[this.bot.symbol] || {}, cc = [S.base, S.quote, S.cat === 'crypto' ? 'USD' : null], now = Date.now();
        const e = this.calendar.find((x) => x.impact === 'high' && cc.includes(x.currency) && Math.abs(x.time - now) <= c.newsBlackoutMin * 60e3);
        if (e) return { ok: false, reason: `News blackout: ${e.currency} ${e.title} within ${c.newsBlackoutMin} min.` };
      }
      return { ok: true, reason: null };
    }
    _botView() { return { ...this.bot, dryRun: this.config.dryRun, gate: this._gate(), day: this._dayStats() }; }

    _macro() {
      if (!this._mac) this._mac = {
        rates: { USD: 4.25, EUR: 2.15, GBP: 4.0, JPY: 0.5, AUD: 3.6, CAD: 2.75, CHF: 0.0, NZD: 3.25 },
        cot: { EUR: { net: 118400, chg: 6200, pct: 78 }, GBP: { net: 21300, chg: -4100, pct: 55 }, JPY: { net: -38200, chg: 9100, pct: 34 }, USD: { net: -4100, chg: -900, pct: 22 }, XAU: { net: 218600, chg: -7200, pct: 92 }, BTC: { net: -1250, chg: 310, pct: 41 } },
        retail: { EURUSD: 38, XAUUSD: 61, GBPUSD: 57, BTCUSD: 66, AUDUSD: 71, NZDUSD: 64, XAGUSD: 58, ETHUSD: 52 },
      };
      const m = this._mac, curs = {};
      ['USD', 'EUR', 'GBP', 'JPY', 'XAU', 'BTC'].forEach((c) => { curs[c] = { rate: m.rates[c] ?? null, surprise: round(Math.sin(c.charCodeAt(0) + c.charCodeAt(1)) * 0.6, 2), news: null, cot: m.cot[c] ? { ...m.cot[c], date: 'simulated' } : null }; });
      const retail = {}; Object.entries(m.retail).forEach(([k, v]) => { retail[k] = { long: v, short: 100 - v }; });
      const src = (name) => ({ ok: true, at: Date.now(), name });
      return { currencies: curs, retail, simulated: true, sources: { calendar: src('Simulated calendar'), cot: src('Simulated COT values'), retail: src('Simulated retail positioning'), news: src('Simulated headlines') } };
    }

    _analysis(k, t, f, s) {
      const S = SYMBOLS[k], px = this.prices[k].mid, d = S.digits, m = this._macro(), a = S.sl / 2;
      const tr = t >= 55 ? 1 : t <= 45 ? -1 : 0, htr = f >= 52 ? 1 : f <= 48 ? -1 : tr, pct = clamp(Math.round(50 - (t - 50) * 0.9 + Math.sin(this._n / 9 + d) * 18), 3, 97);
      const zone = pct < 45 ? 'discount' : pct > 55 ? 'premium' : 'equilibrium', ev = Math.abs(t - 50) > 14 ? 'BOS' : 'CHoCH';
      const ob = tr ? { dir: tr, lo: round(px - tr * a * 1.6 - a * 0.3, d), hi: round(px - tr * a * 1.6 + a * 0.3, d) } : null;
      if (ob && ob.lo > ob.hi) { const x = ob.lo; ob.lo = ob.hi; ob.hi = x; }
      const fvg = tr ? { dir: tr, lo: round(px - tr * a * 0.9 - a * 0.15, d), hi: round(px - tr * a * 0.9 + a * 0.15, d) } : null;
      if (fvg && fvg.lo > fvg.hi) { const x = fvg.lo; fvg.lo = fvg.hi; fvg.hi = x; }
      const smc = { trend: tr, htfTrend: htr, htf: { M1: 'M15', M5: 'H1', M15: 'H4', M30: 'H4', H1: 'D1', H4: 'D1', D1: 'W1', W1: 'W1' }[this.tf] || 'D1', event: tr ? ev : null, eventLevel: round(px - tr * a * 0.5, d), sweep: ev === 'CHoCH' || Math.abs(t - 50) > 20, zone, zonePct: pct, ob, fvg, liqAbove: round(px + a * 3.2, d), liqBelow: round(px - a * 3.4, d) };
      const fmt = (v) => v == null ? '—' : v.toFixed(d), dw = { 1: 'Bullish', '-1': 'Bearish', 0: 'No structure' };
      const base = S.base, quote = S.quote, c = m.currencies, rb = ['XAU', 'BTC', 'ETH', 'XAG'].includes(base) ? 0 : (c[base] || {}).rate, rq = (c[quote] || {}).rate;
      const cotS = (r) => !r ? null : r.pct >= 90 ? -0.5 : r.pct <= 10 ? 0.5 : clamp((r.pct - 50) / 40 + (r.chg > 0 ? 0.25 : -0.25), -1, 1);
      const rl = m.retail[k], F = (group, key, label, value, score, weight, source) => ({ group, key, label, value, score: score == null ? null : round(clamp(score, -1, 1), 3), weight, source });
      const factors = [
        F('technical', 'htf', smc.htf + ' structure', dw[htr], htr * 0.85, 0.3, 'Simulated'),
        F('technical', 'ltf', this.tf + ' structure', dw[tr] + (tr ? ` · ${ev} ${fmt(smc.eventLevel)}${smc.sweep ? ' · swept liquidity' : ''}` : ''), tr * (ev === 'BOS' ? 0.9 : 0.6), 0.25, 'Simulated'),
        F('technical', 'pd', 'Premium / discount', `${zone[0].toUpperCase() + zone.slice(1)} · ${pct}% of range`, (50 - pct) / 50, 0.15, 'Simulated'),
        ob ? F('technical', 'zone', 'OB ' + (tr > 0 ? 'demand' : 'supply'), `${fmt(ob.lo)}-${fmt(ob.hi)}`, tr * 0.3, 0.05, 'Simulated') : null,
        F('technical', 'ema', 'EMA 50 / 200', t >= 50 ? '50 above 200' : '50 below 200', (t - 50) / 30, 0.15, 'Simulated'),
        F('technical', 'rsi', 'RSI 14', String(Math.round(40 + t / 5)), (t - 50) / 50, 0.1, 'Simulated'),
        F('fundamental', 'rate', 'Policy rate differential', rb != null && rq != null ? `${base} ${rb.toFixed(2)}% vs ${quote} ${rq.toFixed(2)}% (${(rb - rq >= 0 ? '+' : '') + (rb - rq).toFixed(2)}pp)` : 'No rate data', rb != null && rq != null ? (rb - rq) / 2 : null, 0.35, 'Simulated'),
        F('fundamental', 'surprise', 'Economic data surprises (14d)', `${base} ${((c[base] || {}).surprise || 0).toFixed(2)} · ${quote} ${((c[quote] || {}).surprise || 0).toFixed(2)}`, ((c[base] || {}).surprise || 0) - ((c[quote] || {}).surprise || 0), 0.35, 'Simulated'),
        F('fundamental', 'cot', 'CFTC speculator positioning', `${base} ${(c[base] || {}).cot ? c[base].cot.pct + 'th pct' : '—'} · ${quote} ${(c[quote] || {}).cot ? c[quote].cot.pct + 'th pct' : '—'}`, (cotS((c[base] || {}).cot) || 0) - (cotS((c[quote] || {}).cot) || 0), 0.2, 'Simulated'),
        F('sentiment', 'news', 'Headline tone (24h)', `${base} ${((s - 50) / 50).toFixed(2)}`, (s - 50) / 50, 0.5, 'Simulated'),
        F('sentiment', 'retail', 'Retail positioning (contrarian)', rl != null ? `${rl}% long · ${100 - rl}% short` : 'No retail data', rl == null ? null : rl >= 45 && rl <= 55 ? 0 : -(rl - 50) / 25, 0.5, 'Simulated'),
      ].filter(Boolean);
      return { smc, factors };
    }

    _reason(sym, t, f, s, bias, conf, x) {
      const S = SYMBOLS[sym], d = Math.max(0, S.digits - 1), px = this.prices[sym].mid;
      const fmt = (v) => v.toLocaleString('en-US', { minimumFractionDigits: d, maximumFractionDigits: d });
      const tf = this.tf || 'H1', trend = t >= 60 ? tf + ' uptrend' : t <= 40 ? tf + ' downtrend' : tf + ' range-bound';
      const news = Math.abs(f - 50) > Math.abs(s - 50)
        ? (f >= 60 ? `supportive ${S.label} macro` : f <= 40 ? `${S.label} macro headwinds` : 'mixed macro')
        : (s >= 60 ? `bullish ${S.label} news` : s <= 40 ? `bearish ${S.label} news` : 'neutral newsflow');
      const ex = t >= 60 ? ['RSI reset', 'higher lows intact', 'MA stack aligned'] : t <= 40 ? ['lower highs intact', 'RSI rolling over', 'MA stack bearish'] : ['ATR compressing', 'RSI flat at 50', 'inside-bar cluster'];
      let act;
      if (bias === 'BUY') act = conf >= 70 ? `Entry armed on pullback to ${fmt(px - S.sl * 0.5)}.` : `Waiting for pullback to ${fmt(px - S.sl * 0.6)}.`;
      else if (bias === 'SELL') act = conf >= 70 ? `Short armed on retest of ${fmt(px + S.sl * 0.5)}.` : `Waiting for retest of ${fmt(px + S.sl * 0.6)}.`;
      else act = `No edge. Standing aside between ${fmt(px - S.sl)} and ${fmt(px + S.sl)}.`;
      return `${trend} + ${news} + ${ex[x % 3]}. ${act}`;
    }

    _equity() { return this.balance + this.positions.reduce((a, p) => a + p.pnl, 0); }
    _account() {
      const floating = this.positions.reduce((a, p) => a + p.pnl, 0);
      const margin = this.positions.reduce((a, p) => { const S = SYMBOLS[p.symbol]; return a + (p.lots * S.contract * p.price) / S.lev; }, 0);
      const equity = this.balance + floating;
      return { balance: round(this.balance, 2), equity: round(equity, 2), margin: round(margin, 2), freeMargin: round(equity - margin, 2), marginLevel: margin ? round((equity / margin) * 100, 1) : null, todayPL: round(this.balance - this.dayStart + floating, 2), currency: 'USD', mode: this.mode };
    }
    _stratView() {
      return this.strategies.map((s) => {
        const h = this.history.filter((t) => t.strategyId === s.id), w = h.filter((t) => t.pnl > 0).length;
        return { ...s, symbols: [...s.symbols], winRate: h.length ? Math.round((w / h.length) * 100) : 0, trades: h.length, tradesToday: h.filter((t) => t.closedAt >= this.sessionStart).length };
      });
    }
    _perf() {
      const h = this.history, wins = h.filter((t) => t.pnl > 0), losses = h.filter((t) => t.pnl <= 0);
      const gw = wins.reduce((a, t) => a + t.pnl, 0), gl = Math.abs(losses.reduce((a, t) => a + t.pnl, 0));
      let peak = -Infinity, dd = 0;
      this.equityCurve.forEach((v) => { peak = Math.max(peak, v); dd = Math.max(dd, (peak - v) / peak); });
      return { equityCurve: this.equityCurve.slice(-120), winRate: h.length ? round((wins.length / h.length) * 100, 1) : 0, wins: wins.length, losses: losses.length, netPL: round(gw - gl, 2), maxDD: round(dd * 100, 2), profitFactor: gl ? round(gw / gl, 2) : null };
    }

    send(cmd) {
      if (this.status !== 'connected') return false;
      const { type, data = {} } = cmd;
      setTimeout(() => this._handle(type, data), rnd(120, 300));
      return true;
    }
    _handle(type, d) {
      if (type === 'strategy.toggle') {
        const s = this.strategies.find((x) => x.id === d.id); if (s) s.enabled = !!d.enabled;
        this.emit('strategies', this._stratView());
        if (s) this.emit('notice', { level: 'info', text: `${s.code} ${s.name} ${s.enabled ? 'armed' : 'disabled'}.` });
      } else if (type === 'strategy.config') {
        const s = this.strategies.find((x) => x.id === d.id);
        if (s) { if (d.risk != null && +d.risk > 0) s.risk = clamp(+d.risk, 0.01, 5); if (d.timeframe) s.timeframe = d.timeframe; }
        this.emit('strategies', this._stratView());
      } else if (type === 'config.set') {
        ['maxPositions', 'dailyLossPct', 'dailyTargetPct', 'maxTradesDay', 'maxLossStreak', 'newsBlackoutMin', 'maxSpreadPts', 'dryRun'].forEach((k) => { if (d[k] != null) this.config[k] = k === 'dryRun' ? !!d[k] : +d[k]; });
        this.emit('config', { ...this.config }); this.emit('bot', this._botView());
        this.emit('notice', { level: 'ok', text: 'Risk settings applied to the simulated bot.' });
      } else if (type === 'subscribe') {
        if (d.timeframe) this.tf = d.timeframe;
        if (d.symbol && SYMBOLS[d.symbol]) { this.focus = { symbol: d.symbol, tf: this.tf }; this.emit('candles', { symbol: d.symbol, tf: this.tf, bars: this._bars(d.symbol, this.tf).slice() }); } this._computeSignals(); this.emit('signals', this.signals);
      } else if (type === 'watchlist.set') {
        this.watchlist = (d.symbols || []).filter((s) => SYMBOLS[s]);
      } else if (type === 'order.open') {
        const S = SYMBOLS[d.symbol]; if (!S) { this.emit('notice', { level: 'error', text: `Unknown symbol ${d.symbol}.` }); return; }
        if (this.config.dryRun) { this.emit('notice', { level: 'info', text: `DRY RUN · manual order not sent: ${d.side} ${d.lots} ${d.symbol}` }); return; }
        const p = this.prices[d.symbol], entry = d.side === 'BUY' ? p.ask : p.bid;
        const pos = { ticket: ++this.ticket + 900, symbol: d.symbol, side: d.side, lots: +d.lots, entry, price: entry, pnl: 0, sl: d.sl || null, tp: d.tp || null, strategy: 'MANUAL', strategyId: 'manual', openedAt: Date.now(), exitAt: Infinity };
        this.positions.push(pos); this.emit('positions', this._pos()); this.emit('account', this._account());
        this.emit('notice', { level: 'ok', text: `Filled ${d.side} ${(+d.lots).toFixed(2)} ${d.symbol} @ ${entry.toFixed(S.digits)} (simulated)` });
      } else if (type === 'position.modify') {
        const p = this.positions.find((x) => x.ticket === d.ticket); if (p) { p.sl = d.sl || null; p.tp = d.tp || null; } this.emit('positions', this._pos());
      } else if (type === 'position.close') {
        const p = this.positions.find((x) => x.ticket === d.ticket); if (p) this._close(p, 'MANUAL');
        this.emit('positions', this._pos()); this.emit('account', this._account());
      } else if (type === 'bot.kill') {
        this.bot = { ...this.bot, running: false, haltedAt: Date.now(), reason: 'Kill switch engaged' };
        let pnl = 0, n = 0;
        [...this.positions].forEach((p) => { pnl += this._close(p, 'KILL', true).pnl; n++; });
        this.emit('bot', this._botView()); this.emit('positions', this._pos()); this.emit('account', this._account());
        this.emit('history', this.history.slice()); this.emit('performance', this._perf()); this.emit('strategies', this._stratView());
        this.emit('kill_report', { closed: n, pnl: round(pnl, 2) });
      } else if (type === 'bot.arm') {
        this.bot = { ...this.bot, running: true, haltedAt: null, reason: null }; this.emit('bot', this._botView());
        this.emit('notice', { level: 'ok', text: `Bot armed on ${this.bot.symbol} (simulated feed).` });
      } else if (type === 'bot.symbol') {
        if (!SYMBOLS[d.symbol]) { this.emit('notice', { level: 'error', text: `${d.symbol} is not available on this feed.` }); this.emit('bot', this._botView()); return; }
        const old = this.bot.symbol, left = this.positions.filter((p) => p.symbol === old && p.strategyId !== 'manual').length;
        this.bot = { ...this.bot, symbol: d.symbol }; this.emit('bot', this._botView());
        this.emit('notice', { level: 'ok', text: `Bot now trades ${d.symbol} only.` + (left && old !== d.symbol ? ` ${left} open ${old} position${left > 1 ? 's' : ''} stay open until SL/TP or you close them.` : '') });
      }
    }
  }

  class WsFeed extends Emitter {
    constructor(o = {}) { super(); this.url = o.url || 'ws://localhost:8000/stream'; this._attempt = 0; this.status = 'offline'; }
    connect() { this._closed = false; this._attempt = 0; this._open(); }
    _open() {
      this.status = this._attempt ? 'reconnecting' : 'connecting';
      this.emit('status', { state: this.status, attempt: this._attempt });
      let ws;
      try { ws = new WebSocket(this.url); } catch (e) { return this._retry(); }
      this.ws = ws;
      ws.onopen = () => { this._attempt = 0; this.emit('link', { open: true }); this.status = 'connected'; this.emit('status', { state: 'connected' }); ws.send(JSON.stringify({ type: 'hello', data: { client: 'market-pulse-ui', v: 2 } })); };
      ws.onmessage = (m) => { let msg; try { msg = JSON.parse(m.data); } catch (e) { return; } if (msg && msg.type) this.emit(msg.type, msg.data); };
      ws.onclose = (e) => {
        this.emit('link', { open: false, code: e && e.code });
        if (e && (e.code === 4001 || e.code === 4003)) { this._closed = true; this.status = 'offline'; this.emit('status', { state: 'offline' }); return; }
        if (!this._closed) this._retry();
      };
      ws.onerror = () => {};
    }
    _retry() {
      this._attempt++; // keep trying (backoff caps at 8 s): the bot keeps running in the bridge even while the dashboard is cut off
      this.status = 'reconnecting'; this.emit('status', { state: 'reconnecting', attempt: this._attempt });
      clearTimeout(this._rt); this._rt = setTimeout(() => this._open(), Math.min(8000, 600 * Math.pow(2, this._attempt)));
    }
    send(cmd) { if (this.ws && this.ws.readyState === 1) { this.ws.send(JSON.stringify(cmd)); return true; } return false; }
    disconnect() { this._closed = true; clearTimeout(this._rt); try { this.ws && this.ws.close(); } catch (e) {} this.status = 'offline'; this.emit('status', { state: 'offline' }); }
    setScenario() {}
    setMode() {}
  }

  window.MarketPulseFeed = {
    SYMBOLS,
    create(o = {}) { return o.source === 'ws' ? new WsFeed(o) : new MockFeed(o); },
  };
})();

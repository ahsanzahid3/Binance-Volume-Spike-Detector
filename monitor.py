#!/usr/bin/env python3
"""
Binance Volume Monitor - Backend
Multi-timeframe (1m, 5m, 15m, 30m) with volume source detection
"""

import asyncio
import json
import sys
import time
from aiohttp import web, ClientSession, WSMsgType

if hasattr(sys.stdout, 'reconfigure'):
    sys.stdout.reconfigure(encoding='utf-8')

# ───────────────────────────────────────────────────────────
#  CONSTANTS
# ───────────────────────────────────────────────────────────
API_BASE         = 'https://fapi.binance.com'
PORT             = 8765
MIN_VOL_24H      = 5_000_000
MIN_30M_BODY     = 0.01
SPIKE_MULT       = 10
BTC_DIR_N        = 5
TRAIL_PCT        = 0.30
FEE_RATE         = 0.04
LEVERAGE         = 20
REFRESH_INTERVAL = 12 * 3_600
MAX_WS_STREAMS   = 180
BATCH_SIZE       = 15
BATCH_DELAY      = 0.35
SPIKE_TTL        = 90
BROADCAST_HZ     = 10

TIMEFRAMES = ['1m', '5m', '15m', '30m']
TF_MS = {'1m': 60000, '5m': 300000, '15m': 900000, '30m': 1800000}
TF_LIMITS = {'1m': 50, '5m': 30, '15m': 20, '30m': 15}

state = {
    'pairs':        [],
    'pd':           {},
    'depth':        {},
    'btc_candles':  [],
    'btc_dir':      'neutral',
    'vpos':         {},
    'closed_log':   [],
    'profit_stats': {},
    'filter_stats': {'total': 0, 'after_vol': 0, 'after_mov': 0},
    'next_refresh': None,
    'status':       'loading',
    'status_text':  'Starting up...',
}

browser_clients  = set()
binance_ws_tasks = []

def set_status(kind: str, text: str):
    state['status'] = kind
    state['status_text'] = text
    print(f'[{kind.upper():8s}] {text}')

async def api_get(sess: ClientSession, path: str, params: dict = None):
    async with sess.get(API_BASE + path, params=params or {}) as r:
        r.raise_for_status()
        return await r.json()

# ───────────────────────────────────────────────────────────
#  PAIR FILTERING
# ───────────────────────────────────────────────────────────
async def filter_pairs() -> list:
    set_status('loading', 'Fetching exchange info...')
    async with ClientSession() as sess:
        info = await api_get(sess, '/fapi/v1/exchangeInfo')
        all_syms = [
            s['symbol'] for s in info['symbols']
            if s['quoteAsset'] == 'USDT' and s['contractType'] == 'PERPETUAL' and s['status'] == 'TRADING'
        ]
        state['filter_stats']['total'] = len(all_syms)

        set_status('loading', f'24h vol filter for {len(all_syms)} pairs...')
        tickers = await api_get(sess, '/fapi/v1/ticker/24hr')
        tick_map = {t['symbol']: t for t in tickers}

        by_vol = [s for s in all_syms if s in tick_map and float(tick_map[s]['quoteVolume']) >= MIN_VOL_24H]
        if 'BTCUSDT' not in by_vol:
            by_vol.insert(0, 'BTCUSDT')
        state['filter_stats']['after_vol'] = len(by_vol)

        for sym in by_vol:
            t = tick_map.get(sym)
            if not t: continue
            pd = state['pd'].setdefault(sym, {})
            pd['change24h'] = float(t['priceChangePercent'])
            pd['volume24h'] = float(t['quoteVolume'])
            pd['price'] = float(t['lastPrice'])
            pd['baselines'] = {}
            pd['candles'] = {}
            pd['spikes'] = {}

        set_status('loading', f'30m movement filter for {len(by_vol)} pairs...')
        passed = []
        for i in range(0, len(by_vol), BATCH_SIZE):
            batch = by_vol[i:i+BATCH_SIZE]
            results = await asyncio.gather(*[_check_30m(sess, s) for s in batch], return_exceptions=True)
            for sym, res in zip(batch, results):
                if isinstance(res, Exception):
                    print(f'  30m err {sym}: {res}')
                    continue
                avg_body, dir30 = res
                pd = state['pd'].setdefault(sym, {})
                pd['avg30mBody'] = avg_body
                pd['avg30mDir'] = dir30
                if sym == 'BTCUSDT' or avg_body >= MIN_30M_BODY:
                    passed.append(sym)
            pct = min(i+BATCH_SIZE, len(by_vol))
            set_status('loading', f'30m: {pct}/{len(by_vol)}')
            if i+BATCH_SIZE < len(by_vol):
                await asyncio.sleep(BATCH_DELAY)
        state['filter_stats']['after_mov'] = len(passed)

        # Fetch baselines for ALL timeframes
        for tf in TIMEFRAMES:
            set_status('loading', f'Fetching {tf} baselines for {len(passed)} pairs...')
            for i in range(0, len(passed), BATCH_SIZE):
                batch = passed[i:i+BATCH_SIZE]
                await asyncio.gather(*[_get_tf_baseline(sess, s, tf) for s in batch], return_exceptions=True)
                if i+BATCH_SIZE < len(passed):
                    await asyncio.sleep(BATCH_DELAY)

        await _seed_btc_candles(sess)
    return passed

async def _check_30m(sess, sym):
    klines = await api_get(sess, '/fapi/v1/klines',
                           {'symbol': sym, 'interval': '30m', 'limit': 50})
    abs_sum = sum(abs(float(k[4])-float(k[1]))/float(k[1]) for k in klines)
    avg_body = abs_sum / len(klines)
    net5 = sum(float(k[4])-float(k[1]) for k in klines[-5:])
    return avg_body, (1 if net5 >= 0 else -1)

async def _get_tf_baseline(sess, sym, tf):
    limit = TF_LIMITS.get(tf, 50)
    klines = await api_get(sess, '/fapi/v1/klines',
                           {'symbol': sym, 'interval': tf, 'limit': limit})
    tv = bv = sv = 0.0
    for k in klines:
        q = float(k[7])
        bq = float(k[10])
        tv += q; bv += bq; sv += (q-bq)
    n = len(klines)
    pd = state['pd'].setdefault(sym, {})
    baselines = pd.setdefault('baselines', {})
    baselines[tf] = {
        'avgVol': tv/n if n else 0,
        'avgBuyVol': bv/n if n else 0,
        'avgSellVol': sv/n if n else 0,
    }
    candles = pd.setdefault('candles', {})
    if tf not in candles:
        candles[tf] = {'openTime': 0, 'vol': 0.0, 'bvol': 0.0, 'svol': 0.0, 'open': 0.0, 'close': 0.0}

async def _seed_btc_candles(sess):
    klines = await api_get(sess, '/fapi/v1/klines',
                           {'symbol': 'BTCUSDT', 'interval': '1m', 'limit': BTC_DIR_N+2})
    closed = klines[:-1][-BTC_DIR_N:]
    state['btc_candles'] = [{'close': float(k[4])} for k in closed]
    _recalc_btc_dir()

def _recalc_btc_dir():
    c = state['btc_candles']
    if len(c) < 2:
        state['btc_dir'] = 'neutral'
        return
    delta = (c[-1]['close'] - c[0]['close']) / c[0]['close']
    state['btc_dir'] = ('bullish' if delta > 0.0005
                        else 'bearish' if delta < -0.0005
                        else 'neutral')

# ───────────────────────────────────────────────────────────
#  TRADE HANDLER - updates all TF candles
# ───────────────────────────────────────────────────────────
def _on_agg_trade(sym: str, data: dict):
    pd = state['pd'].get(sym)
    if not pd: return

    price = float(data['p'])
    usd_vol = price * float(data['q'])
    is_buy = not data['m']
    pd['price'] = price

    ts = int(data['T'])
    candles = pd.setdefault('candles', {})

    for tf in TIMEFRAMES:
        tf_ms = TF_MS[tf]
        candle_ts = (ts // tf_ms) * tf_ms
        candle = candles.get(tf, {})

        if candle.get('openTime') != candle_ts:
            old_close = candle.get('close', price)
            old_open_time = candle.get('openTime', 0)
            if old_open_time > 0 and sym == 'BTCUSDT' and tf == '1m':
                state['btc_candles'].append({'close': old_close})
                if len(state['btc_candles']) > BTC_DIR_N:
                    state['btc_candles'].pop(0)
                _recalc_btc_dir()
            candles[tf] = {
                'openTime': candle_ts, 'vol': 0.0, 'bvol': 0.0, 'svol': 0.0,
                'open': price, 'close': price,
            }
            candle = candles[tf]

        candle['close'] = price
        candle['vol'] += usd_vol
        if is_buy:
            candle['bvol'] += usd_vol
        else:
            candle['svol'] += usd_vol

    _detect_spikes(sym)
    _update_vpos(sym, price)

# ───────────────────────────────────────────────────────────
#  24H TICKER
# ───────────────────────────────────────────────────────────
def _on_ticker(sym: str, data: dict):
    pd = state['pd'].get(sym)
    if not pd: return
    try:
        pd['change24h'] = float(data['P'])
        pd['volume24h'] = float(data['q'])
        pd['price'] = float(data['c'])
    except Exception as e:
        print(f'  ticker parse error {sym}: {e}')

# ───────────────────────────────────────────────────────────
#  DEPTH HANDLER
# ───────────────────────────────────────────────────────────
def _on_depth(sym: str, data: dict):
    pd = state['pd'].get(sym)
    if not pd: return
    try:
        bids = sorted([[float(p), float(q)] for p, q in data.get('b', [])], key=lambda x: -x[0])
        asks = sorted([[float(p), float(q)] for p, q in data.get('a', [])], key=lambda x: x[0])
        if bids or asks:
            state['depth'][sym] = {'bids': bids, 'asks': asks}
    except Exception as e:
        print(f'  depth parse err {sym}: {e}')

# ───────────────────────────────────────────────────────────
#  SPIKE DETECTION - multi-TF
# ───────────────────────────────────────────────────────────
def _detect_spikes(sym: str):
    pd = state['pd'].get(sym)
    if not pd: return

    baselines = pd.get('baselines', {})
    candles = pd.get('candles', {})
    now = time.time()
    spikes_out = pd.setdefault('spikes', {})
    overall_spike_type = None
    overall_spike_mult = 0.0
    triggered_tfs = []

    for tf in TIMEFRAMES:
        bl = baselines.get(tf, {})
        candle = candles.get(tf, {})
        if not bl or not candle:
            spikes_out[tf] = None
            continue

        avg_v = bl.get('avgVol', 0)
        avg_b = bl.get('avgBuyVol', 0)
        avg_s = bl.get('avgSellVol', 0)
        bv = candle.get('bvol', 0)
        sv = candle.get('svol', 0)
        tv = candle.get('vol', 0)

        buy_mult = bv / avg_b if avg_b > 0 else 0
        sell_mult = sv / avg_s if avg_s > 0 else 0
        tot_mult = tv / avg_v if avg_v > 0 else 0

        spike_type = None
        spike_mult = 0.0

        if buy_mult >= SPIKE_MULT and buy_mult >= sell_mult:
            spike_type, spike_mult = 'buy', buy_mult
        elif sell_mult >= SPIKE_MULT:
            spike_type, spike_mult = 'sell', sell_mult
        elif tot_mult >= SPIKE_MULT:
            spike_type = 'buy' if bv >= sv else 'sell'
            spike_mult = tot_mult

        existing = spikes_out.get(tf)

        if spike_type:
            is_new = (not existing or existing.get('type') != spike_type or (now - existing.get('time', 0)) > SPIKE_TTL)

            vol_source = None
            if is_new:
                vol_source = _classify_vol_source(sym, spike_type, candle)

            spikes_out[tf] = {
                'type': spike_type,
                'mult': spike_mult,
                'time': now,
                'fresh': is_new,
                'volSource': vol_source,
            }

            if spike_mult > overall_spike_mult:
                overall_spike_type = spike_type
                overall_spike_mult = spike_mult
            triggered_tfs.append(tf)

            if is_new:
                print(f'[SPIKE] {sym:12s} {tf:3s} {spike_type.upper():4s} {spike_mult:.1f}x source={vol_source}')
        else:
            if existing and (now - existing.get('time', 0)) > SPIKE_TTL:
                spikes_out[tf] = None

    if triggered_tfs:
        pd['_last_spike_tfs'] = triggered_tfs

    if overall_spike_type:
        existing_spike = pd.get('_last_spike_overall')
        is_new = (not existing_spike or existing_spike.get('type') != overall_spike_type
                  or (now - existing_spike.get('time', 0)) > SPIKE_TTL)
        if is_new:
            pd['_last_spike_overall'] = {'type': overall_spike_type, 'mult': overall_spike_mult, 'time': now, 'tfs': triggered_tfs}
            _maybe_open_vpos(sym, overall_spike_type, triggered_tfs)

def _classify_vol_source(sym: str, spike_type: str, candle: dict) -> str:
    depth = state['depth'].get(sym)
    if not depth:
        return 'unknown'

    if spike_type == 'buy':
        asks = depth.get('asks', [])
        if not asks:
            return 'unknown'
        ask_vol = sum(a[1] for a in asks[:3])
        spike_vol = candle.get('bvol', 0)
        if ask_vol > 0 and spike_vol > 0:
            ratio = spike_vol / ask_vol
            if ratio < 5:
                return 'pending_block'
            return 'market_surge'
        return 'unknown'
    else:
        bids = depth.get('bids', [])
        if not bids:
            return 'unknown'
        bid_vol = sum(b[1] for b in bids[:3])
        spike_vol = candle.get('svol', 0)
        if bid_vol > 0 and spike_vol > 0:
            ratio = spike_vol / bid_vol
            if ratio < 5:
                return 'pending_block'
            return 'market_surge'
        return 'unknown'

# ───────────────────────────────────────────────────────────
#  VIRTUAL POSITIONS
# ───────────────────────────────────────────────────────────
def _net_pnl(raw_move: float, price_ratio: float) -> float:
    """Raw move as decimal (positive = profit), returns net PnL% after 4% fee & 20x leverage."""
    gross = raw_move * LEVERAGE * 100
    entry_fee = FEE_RATE * LEVERAGE * 100
    exit_fee = FEE_RATE * LEVERAGE * price_ratio * 100
    return gross - entry_fee - exit_fee


def _maybe_open_vpos(sym: str, spike_type: str, triggered_tfs: list):
    existing = state['vpos'].get(sym)
    if existing and not existing.get('closed'):
        return

    btc_dir = state['btc_dir']
    can_buy = spike_type == 'buy' and (btc_dir in ('bullish', 'neutral'))
    can_sell = spike_type == 'sell' and (btc_dir in ('bearish', 'neutral'))

    if not can_buy and not can_sell:
        return

    direction = 'long' if can_buy else 'short'
    price = state['pd'].get(sym, {}).get('price')
    if not price:
        return

    state['vpos'][sym] = {
        'sym': sym, 'dir': direction,
        'entry': price, 'peak': price, 'current': price,
        'pnl': 0.0, 'openTime': time.time(),
        'closed': False, 'closedPnl': None, 'rawPnl': None,
        'closeReason': None, 'closeTime': None,
        'entryTfs': triggered_tfs[:],
        'entryBtcDir': btc_dir,
        'entrySpikeType': spike_type,
    }
    print(f'[VPOS OPEN]  {sym:12s} {direction.upper():5s} @ {price}  ({", ".join(triggered_tfs)})')

def _update_vpos(sym: str, price: float):
    pos = state['vpos'].get(sym)
    if not pos or pos.get('closed'): return
    pos['current'] = price
    if pos['dir'] == 'long':
        pos['peak'] = max(pos['peak'], price)
        raw_move = (price - pos['entry']) / pos['entry']
        pos['rawPnl'] = raw_move * LEVERAGE * 100
        pos['pnl'] = _net_pnl(raw_move, price / pos['entry'])
        # PnL-based trailing: track peak net PnL
        if 'peak_pnl' not in pos or pos['pnl'] > pos['peak_pnl']:
            pos['peak_pnl'] = pos['pnl']
        # Stop fires when net PnL drops 30 PERCENTAGE POINTS below peak
        if pos['pnl'] <= pos['peak_pnl'] - (TRAIL_PCT * 100):
            _close_vpos(sym, 'Trail Stop')
    else:
        pos['peak'] = min(pos['peak'], price)
        raw_move = (pos['entry'] - price) / pos['entry']
        pos['rawPnl'] = raw_move * LEVERAGE * 100
        pos['pnl'] = _net_pnl(raw_move, price / pos['entry'])
        if 'peak_pnl' not in pos or pos['pnl'] > pos['peak_pnl']:
            pos['peak_pnl'] = pos['pnl']
        if pos['pnl'] <= pos['peak_pnl'] - (TRAIL_PCT * 100):
            _close_vpos(sym, 'Trail Stop')

def _close_vpos(sym: str, reason: str):
    pos = state['vpos'].get(sym)
    if not pos or pos.get('closed'): return
    pos.update({'closed': True, 'closedPnl': pos['pnl'],
                'closeReason': reason, 'closeTime': time.time()})
    state['closed_log'].insert(0, pos)
    if len(state['closed_log']) > 20:
        state['closed_log'].pop()

    was_profitable = 1 if pos['pnl'] > 0 else 0
    for tf in pos.get('entryTfs', TIMEFRAMES):
        stats = state['profit_stats'].setdefault(tf, {'wins': 0, 'losses': 0, 'totalPnl': 0.0, 'trades': 0})
        stats['trades'] += 1
        stats['totalPnl'] += pos['pnl']
        if was_profitable:
            stats['wins'] += 1
        else:
            stats['losses'] += 1

    print(f'[VPOS CLOSE] {sym:12s} {pos["dir"].upper():5s} PnL={pos["closedPnl"]:+.2f}% | Raw={pos.get("rawPnl",0):+.2f}% | {reason}')

# ───────────────────────────────────────────────────────────
#  BINANCE WEBSOCKET
# ───────────────────────────────────────────────────────────
async def connect_binance_depth_ws(symbols: list):
    streams = [f'{s.lower()}@depth20' for s in symbols]
    tasks = []
    for i in range(0, len(streams), MAX_WS_STREAMS):
        tasks.append(asyncio.create_task(_depth_ws_worker(streams[i:i+MAX_WS_STREAMS])))
    return tasks

async def _depth_ws_worker(streams: list):
    url = 'wss://fstream.binance.com/stream?streams=' + '/'.join(streams)
    delay = 2.0
    while True:
        try:
            async with ClientSession() as sess:
                async with sess.ws_connect(url, heartbeat=20) as ws:
                    delay = 2.0
                    async for msg in ws:
                        if msg.type == WSMsgType.TEXT:
                            try:
                                d = json.loads(msg.data)
                                stream = d.get('stream', '')
                                sym = stream.split('@')[0].upper()
                                if '@depth' in stream:
                                    _on_depth(sym, d.get('data', {}))
                            except:
                                pass
                        elif msg.type in (WSMsgType.CLOSED, WSMsgType.ERROR):
                            break
        except asyncio.CancelledError:
            return
        except Exception as e:
            print(f'  depth WS err: {e}')
        await asyncio.sleep(delay)
        delay = min(delay*1.5, 30.0)

async def connect_binance_ws(symbols: list):
    global binance_ws_tasks
    for t in binance_ws_tasks:
        t.cancel()
    binance_ws_tasks = []
    streams = []
    for s in symbols:
        s = s.lower()
        streams.append(f'{s}@trade')
        streams.append(f'{s}@ticker')
    for i in range(0, len(streams), MAX_WS_STREAMS):
        binance_ws_tasks.append(asyncio.create_task(_binance_ws_worker(streams[i:i+MAX_WS_STREAMS])))

async def _binance_ws_worker(streams: list):
    url = 'wss://fstream.binance.com/stream?streams=' + '/'.join(streams)
    delay = 2.0
    while True:
        try:
            async with ClientSession() as sess:
                async with sess.ws_connect(url, heartbeat=20) as ws:
                    set_status('live', f'Live - {len(state["pairs"])} pairs')
                    delay = 2.0
                    async for msg in ws:
                        if msg.type == WSMsgType.TEXT:
                            try:
                                d = json.loads(msg.data)
                                stream = d.get('stream', '')
                                sym = stream.split('@')[0].upper()
                                p = d.get('data', {})
                                if '@trade' in stream:
                                    try: _on_agg_trade(sym, p)
                                    except Exception as e: print(f'  trade err {sym}: {e}')
                                elif '@ticker' in stream:
                                    try: _on_ticker(sym, p)
                                    except: pass
                            except:
                                pass
                        elif msg.type in (WSMsgType.CLOSED, WSMsgType.ERROR):
                            break
        except asyncio.CancelledError:
            return
        except Exception as e:
            set_status('loading', f'WS err - retry in {delay:.0f}s')
            print(f'  WS err: {e}')
        await asyncio.sleep(delay)
        delay = min(delay*1.5, 30.0)

# ───────────────────────────────────────────────────────────
#  BROWSER WS
# ───────────────────────────────────────────────────────────
async def browser_ws_handler(request):
    ws = web.WebSocketResponse(heartbeat=15)
    await ws.prepare(request)
    browser_clients.add(ws)
    try:
        await ws.send_str(json.dumps(_build_state()))
        async for _ in ws: pass
    except:
        pass
    finally:
        browser_clients.discard(ws)
    return ws

def _build_state() -> dict:
    now = time.time()
    pairs_out = []

    for sym in state['pairs']:
        pd = state['pd'].get(sym, {})
        pos = state['vpos'].get(sym)
        candles = pd.get('candles', {})
        baselines = pd.get('baselines', {})
        spikes = pd.get('spikes', {})
        depth = state['depth'].get(sym)

        for tf in list(spikes.keys()):
            s = spikes.get(tf)
            if s and (now - s['time']) > SPIKE_TTL:
                spikes[tf] = None
        os_ = pd.get('_last_spike_overall')
        if os_ and (now - os_.get('time', 0)) > SPIKE_TTL:
            pd['_last_spike_overall'] = None

        tf_data = {}
        for tf in TIMEFRAMES:
            c = candles.get(tf, {})
            bl = baselines.get(tf, {})
            s = spikes.get(tf)
            avg_v = bl.get('avgVol', 0)
            cur_v = c.get('vol', 0)
            ratio = cur_v / avg_v if avg_v > 0 else 0
            tf_data[tf] = {
                'vol': cur_v,
                'avgVol': avg_v,
                'ratio': ratio,
                'bvol': c.get('bvol', 0),
                'svol': c.get('svol', 0),
                'spike': {
                    'type': s['type'], 'mult': round(s['mult'], 1),
                    'volSource': s.get('volSource'),
                } if s else None,
            }

        pos_out = None
        if pos:
            pos_out = {
                'dir': pos['dir'], 'entry': pos['entry'],
                'current': pos['current'], 'peak': pos['peak'],
                'pnl': round(pos['pnl'], 3),
                'peakPnl': round(pos.get('peak_pnl', pos['pnl']), 3),
                'rawPnl': round(pos.get('rawPnl', pos['pnl']), 3),
                'openTime': pos['openTime'],
                'closed': pos['closed'],
                'closedPnl': pos.get('closedPnl'),
                'closeReason': pos.get('closeReason'),
                'closeTime': pos.get('closeTime'),
                'entryTfs': pos.get('entryTfs', []),
                'entryBtcDir': pos.get('entryBtcDir'),
            }

        depth_out = None
        if depth and 'bids' in depth and 'asks' in depth:
            price = pd.get('price', 0)
            if price > 0:
                lo = price * 0.97
                hi = price * 1.03
                depth_out = {
                    'bids': [[p, q] for p, q in depth['bids'] if p >= lo],
                    'asks': [[p, q] for p, q in depth['asks'] if p <= hi],
                    'bidTotal': sum(q for p, q in depth['bids'] if p >= lo),
                    'askTotal': sum(q for p, q in depth['asks'] if p <= hi),
                    'bidBare': depth['bids'],
                    'askBare': depth['asks'],
                }

        pairs_out.append({
            'sym': sym,
            'price': pd.get('price', 0),
            'change24h': round(pd.get('change24h', 0), 3),
            'avg30mBody': pd.get('avg30mBody', 0),
            'avg30mDir': pd.get('avg30mDir', 1),
            'tfData': tf_data,
            'vpos': pos_out,
            'depth': depth_out,
        })

    for pd_ in state['pd'].values():
        spikes = pd_.get('spikes', {})
        for tf in spikes:
            s = spikes.get(tf)
            if s:
                s['fresh'] = False

    closed_out = [
        {'sym': p['sym'], 'dir': p['dir'], 'closedPnl': p.get('closedPnl'),
         'closeReason': p.get('closeReason'), 'openTime': p.get('openTime'),
         'closeTime': p.get('closeTime'), 'entryTfs': p.get('entryTfs', []),
         'rawPnl': p.get('rawPnl'),
         'peakPnl': round(p.get('peak_pnl', p.get('closedPnl', 0)), 3) if 'peak_pnl' in p else None}
        for p in state['closed_log'][:10]
    ]

    prof_stats = {}
    for tf, st in state['profit_stats'].items():
        total = st['trades']
        win_rate = (st['wins'] / total * 100) if total else 0
        prof_stats[tf] = {
            'wins': st['wins'], 'losses': st['losses'],
            'totalPnl': round(st['totalPnl'], 2),
            'winRate': round(win_rate, 1),
            'trades': total,
        }

    return {
        'type': 'state',
        'pairs': pairs_out,
        'btcPrice': state['pd'].get('BTCUSDT', {}).get('price', 0),
        'btcDir': state['btc_dir'],
        'nextRefresh': state['next_refresh'],
        'status': state['status'],
        'statusText': state['status_text'],
        'filterStats': state['filter_stats'],
        'closedPositions': closed_out,
        'profitStats': prof_stats,
    }

# ───────────────────────────────────────────────────────────
#  BROADCAST LOOP
# ───────────────────────────────────────────────────────────
async def broadcast_loop():
    interval = 1.0 / BROADCAST_HZ
    while True:
        if browser_clients:
            msg = json.dumps(_build_state())
            dead = set()
            for ws in list(browser_clients):
                try: await ws.send_str(msg)
                except: dead.add(ws)
            for d in dead:
                browser_clients.discard(d)
        await asyncio.sleep(interval)

# ───────────────────────────────────────────────────────────
#  REFRESH LOOP
# ───────────────────────────────────────────────────────────
async def refresh_loop():
    while True:
        try:
            pairs = await filter_pairs()
            state['pairs'] = pairs
            state['next_refresh'] = time.time() + REFRESH_INTERVAL
            await connect_binance_ws(pairs)
            await connect_binance_depth_ws(pairs)
            set_status('live', f'Live - {len(pairs)} pairs')
        except Exception as e:
            set_status('error', f'Refresh err: {e}')
            print(f'Refresh err: {e}')
        await asyncio.sleep(REFRESH_INTERVAL)

async def index_handler(request):
    try:
        with open('index.html', 'r', encoding='utf-8') as f:
            return web.Response(text=f.read(), content_type='text/html')
    except FileNotFoundError:
        return web.Response(text='index.html not found', status=404)

async def main():
    app = web.Application()
    app.router.add_get('/', index_handler)
    app.router.add_get('/ws', browser_ws_handler)
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, 'localhost', PORT)
    await site.start()
    print('='*50)
    print('  Binance Volume Monitor - Multi-TF')
    print(f'  Open -> http://localhost:{PORT}')
    print('='*50)
    await asyncio.gather(refresh_loop(), broadcast_loop())

if __name__ == '__main__':
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print('\nShutdown.')

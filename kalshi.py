'''
Thin client for Kalshi's public REST API (no auth needed).

Every request goes through one throttled, retrying session. Data settled or
created before the cutoffs in data/cutoffs.json is only served by the
historical endpoints, so the fetch functions take source='live' or
'historical'.

File formats: API records are stored as JSONL (one record per line, so files
can be streamed, appended to and resumed). The small cutoffs dict is JSON.
'''
import json
import os
import random
import re
import threading
from datetime import datetime, timezone
from time import monotonic, sleep

import requests


BASE_URL = 'https://external-api.kalshi.com/trade-api/v2/'
TIMEOUT = 30         # seconds to wait for the server before giving up
RETRIES = 8          # attempts per request when rate limited
MIN_INTERVAL = 0.15  # min seconds between requests (~6 req/s, under basic-tier limit)
MAX_INTERVAL = 2.0   # slowest the adaptive throttle will go
BACKOFF_BASE = 1.0   # first 429 pause in seconds; doubles each retry

DATA_DIR = 'data'
SERIES_PATH = os.path.join(DATA_DIR, 'all_series.jsonl')
EVENTS_PATH = os.path.join(DATA_DIR, 'settled_events.jsonl')
CUTOFFS_PATH = os.path.join(DATA_DIR, 'cutoffs.json')
MARKETS_PATH = os.path.join(DATA_DIR, 'markets.jsonl')
TRADES_PATH = os.path.join(DATA_DIR, 'trades.jsonl')

SOURCES = ('live', 'historical')

# one shared session reuses the TCP/TLS connection across requests
session = requests.Session()
_last_request = 0.0
_interval = MIN_INTERVAL  # current spacing; widens on 429, eases back on success
_pause_until = 0.0        # after a 429 every thread waits until this time
_throttle_lock = threading.Lock()  # keeps the rate limit global across threads


# ---------------------------------------------------------------------------
# requests
# ---------------------------------------------------------------------------

def _throttle():
    '''
    Sleep only as long as needed to keep _interval between requests and to
    respect any global pause set by a 429. Holding the lock while sleeping
    is deliberate: it queues the threads so requests go out one at a time.
    '''
    global _last_request
    with _throttle_lock:
        wait = max(_pause_until, _last_request + _interval) - monotonic()
        if wait > 0:
            sleep(wait)
        _last_request = monotonic()


def _back_off(attempt: int, retry_after) -> float:
    '''
    After a 429: pause all threads and widen the request spacing. Uses the
    server's Retry-After if given, else exponential backoff with jitter.
    Returns the pause length.
    '''
    global _interval, _pause_until
    try:
        wait = float(retry_after)
    except (TypeError, ValueError):
        wait = BACKOFF_BASE * 2 ** attempt * random.uniform(1, 1.5)
    with _throttle_lock:
        _interval = min(_interval * 2, MAX_INTERVAL)
        _pause_until = max(_pause_until, monotonic() + wait)
    return wait


def _ease_up():
    '''After a success, creep the spacing back toward MIN_INTERVAL.'''
    global _interval
    with _throttle_lock:
        _interval = max(MIN_INTERVAL, _interval * 0.98)


def _url(path: str, source: str = 'live') -> str:
    if source not in SOURCES:
        raise ValueError(f'source must be one of {SOURCES}, got {source!r}')
    return BASE_URL + ('historical/' if source == 'historical' else '') + path


def get(path: str, params: dict = None, source: str = 'live') -> dict:
    '''GET one page, retrying on 429; returns parsed JSON.'''
    for attempt in range(RETRIES):
        _throttle()
        response = session.get(_url(path, source), params=params, timeout=TIMEOUT)
        if response.status_code != 429:
            _ease_up()
            break
        wait = _back_off(attempt, response.headers.get('Retry-After'))
        print(f'Rate limited, pausing {wait:.1f}s '
              f'(spacing now {_interval:.2f}s)')
    response.raise_for_status()
    return response.json()


def fetch_pages(path: str, key: str, params: dict = None, source: str = 'live'):
    '''Yield (items, next_cursor) one page at a time.'''
    params = dict(params or {})
    while True:
        data = get(path, params, source)
        cursor = data.get('cursor')
        yield data[key], cursor
        if not cursor:
            return
        params['cursor'] = cursor


def fetch(path: str, key: str, params: dict = None, source: str = 'live') -> list:
    '''Collect every page into one list.'''
    return [item for items, _ in fetch_pages(path, key, params, source)
            for item in items]


# ---------------------------------------------------------------------------
# JSONL files
# ---------------------------------------------------------------------------

def read_jsonl(path: str, keep=None) -> list:
    '''
    Read a JSONL file into a list of dicts. keep(record) -> bool filters
    while streaming, so large files never have to fit in memory whole.
    '''
    records = []
    with open(path, encoding='utf-8') as f:
        for line in f:
            if line.strip():
                record = json.loads(line)
                if keep is None or keep(record):
                    records.append(record)
    return records


def append_jsonl(f, items: list):
    '''Write items to an open file, one JSON object per line, and flush.'''
    f.writelines(json.dumps(item) + '\n' for item in items)
    f.flush()


def _dump_endpoint(path: str, key: str, params: dict, out_path: str,
                   source: str = 'live'):
    '''
    Stream every page of an endpoint to JSONL.

    Each page is written as soon as it arrives and the cursor saved next to
    the file, so if the run dies (rate limit, timeout, etc.) rerunning
    resumes from the last saved page instead of starting over.
    '''
    os.makedirs(os.path.dirname(out_path), exist_ok=True)
    state_path = out_path + '.cursor'
    params = dict(params)

    # resume if a cursor was left by an interrupted run, else start fresh
    if os.path.exists(state_path):
        with open(state_path) as s:
            params['cursor'] = s.read().strip()
        mode = 'a'
        print(f'Resuming {out_path} from saved cursor')
    else:
        mode = 'w'

    n = 0
    with open(out_path, mode, encoding='utf-8') as f:
        for items, cursor in fetch_pages(path, key, params, source):
            append_jsonl(f, items)
            n += len(items)
            # save progress only after the page is safely on disk
            if cursor:
                with open(state_path, 'w') as s:
                    s.write(cursor)

    # finished cleanly: remove cursor so the next run starts fresh
    if os.path.exists(state_path):
        os.remove(state_path)
    print(f'Wrote {n} {key} to {out_path}')


# ---------------------------------------------------------------------------
# bulk dumps
# hierarchy: series -> events (series_ticker) -> markets (event_ticker)
#            -> trades (ticker)
# ---------------------------------------------------------------------------

def save_all_series(out_path: str = SERIES_PATH):
    '''Every series (small enough to pull unfiltered).'''
    _dump_endpoint('series', 'series', {}, out_path)


def save_all_settled_events(out_path: str = EVENTS_PATH):
    '''Every settled event, from the live events endpoint (resumable).'''
    _dump_endpoint('events', 'events', {'limit': 200, 'status': 'settled'},
                   out_path)


def save_cutoffs(out_path: str = CUTOFFS_PATH) -> dict:
    '''
    Fetch, save and return the live/historical cutoff timestamps.

    Keys: market_settled_ts, trades_created_ts, orders_updated_ts,
    market_positions_last_updated_ts
    '''
    os.makedirs(os.path.dirname(out_path), exist_ok=True)
    cutoffs = get('cutoff', source='historical')
    with open(out_path, 'w', encoding='utf-8') as f:
        json.dump(cutoffs, f, indent=2)
    return cutoffs


def load_cutoffs(path: str = CUTOFFS_PATH) -> dict:
    '''Saved cutoffs, fetching them first if they haven't been saved yet.'''
    if not os.path.exists(path):
        return save_cutoffs(path)
    with open(path) as f:
        return json.load(f)


# ---------------------------------------------------------------------------
# per-ticker fetches
# ---------------------------------------------------------------------------

def fetch_event_markets(event_ticker: str, source: str = 'live',
                        mve_filter: str = None) -> list:
    '''
    Every market in one event. The markets endpoints accept only a single
    event_ticker per request, so this is one (paged) call per event.

    mve_filter: None for everything, 'exclude' to skip multivariate combo
    markets, 'only' for just those.
    '''
    params = {'event_ticker': event_ticker, 'limit': 1000}
    if mve_filter:
        params['mve_filter'] = mve_filter
    return fetch('markets', 'markets', params, source)


def fetch_market_trades(ticker: str, source: str = 'live') -> list:
    '''
    Every public trade (filled order) in one market. Kalshi's orders
    endpoints only return your own orders and need auth, so trades are the
    public record of order flow.
    '''
    path = 'trades' if source == 'historical' else 'markets/trades'
    return fetch(path, 'trades', {'ticker': ticker, 'limit': 1000}, source)

CATEGORIES = {'Elections', 'Politics', 'Financials', 'Economics',
              'Mentions', 'Companies'}


def series_tickers_for(categories=CATEGORIES, path: str = SERIES_PATH) -> list:
    '''Tickers of every series whose category is in `categories`.'''
    wanted = {c.lower() for c in categories}
    records = read_jsonl(
        path, keep=lambda r: str(r.get('category', '')).lower() in wanted)
    return [r['ticker'] for r in records]


def save_settled_events_for_series(series_tickers: list,
                                   out_path: str = EVENTS_PATH):
    '''
    Download settled events one series at a time. Finished series are
    logged in a .done file, so rerunning skips them and resumes.
    '''
    os.makedirs(os.path.dirname(out_path), exist_ok=True)
    done_path = out_path + '.done'
    done = set()
    if os.path.exists(done_path):
        with open(done_path) as d:
            done = {line.strip() for line in d}

    todo = [t for t in series_tickers if t not in done]
    print(f'{len(todo)} series to fetch ({len(done)} already done)')

    with open(out_path, 'a', encoding='utf-8') as f, \
            open(done_path, 'a') as d:
        for i, ticker in enumerate(todo, 1):
            events = fetch('events', 'events',
                           {'series_ticker': ticker, 'status': 'settled',
                            'limit': 200})
            append_jsonl(f, events)
            d.write(ticker + '\n')
            d.flush()
            if i % 25 == 0:
                print(f'{i}/{len(todo)} series done')


# ---------------------------------------------------------------------------
# bet-level dataset: markets and trades for the events you choose
# events -> markets (one paged call per event) -> trades (per market)
# Each step is resumable: finished items are logged in a .done file.
# ---------------------------------------------------------------------------

def _parse_ts(value):
    '''
    Unix seconds/millis, numeric string or ISO string -> aware UTC datetime,
    or None if it can't be read. (Cutoff formats aren't documented, so be lenient.)
    '''
    if value in (None, ''):
        return None
    try:
        num = float(value)
        if num > 1e11:  # milliseconds
            num /= 1000
        return datetime.fromtimestamp(num, tz=timezone.utc)
    except (TypeError, ValueError):
        pass
    text = re.sub(r'(\.\d{6})\d+', r'\1', str(value).replace('Z', '+00:00'))
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError:
        return None
    return parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)


def _read_done(path: str) -> set:
    if not os.path.exists(path):
        return set()
    with open(path) as d:
        return {line.strip() for line in d if line.strip()}


def _is_404(error: requests.HTTPError) -> bool:
    return error.response is not None and error.response.status_code == 404


def select_event_tickers(categories=CATEGORIES, path: str = EVENTS_PATH,
                         max_events: int = None) -> list:
    '''
    Unique event tickers in the given categories (events carry their own
    category). max_events caps the list, handy for a small test run.
    '''
    wanted = {c.lower() for c in categories}
    seen, tickers = set(), []
    for r in read_jsonl(
            path, keep=lambda r: str(r.get('category', '')).lower() in wanted):
        ticker = r['event_ticker']
        if ticker not in seen:
            seen.add(ticker)
            tickers.append(ticker)
    return tickers[:max_events] if max_events else tickers


def save_markets_for_events(event_tickers: list, out_path: str = MARKETS_PATH):
    '''
    Download every market of each event. Tries the live endpoint first and
    falls back to historical when live has nothing (older settled markets).
    Rerunning skips events already logged in the .done file.
    '''
    os.makedirs(os.path.dirname(out_path), exist_ok=True)
    done_path = out_path + '.done'
    done = _read_done(done_path)
    todo = [t for t in event_tickers if t not in done]
    print(f'{len(todo)} events to fetch markets for ({len(done)} already done)')

    def markets_from(source, ticker):
        try:
            return fetch_event_markets(ticker, source)
        except requests.HTTPError as e:
            if _is_404(e):
                return []
            raise

    with open(out_path, 'a', encoding='utf-8') as f, \
            open(done_path, 'a') as d:
        for i, ticker in enumerate(todo, 1):
            source = 'live'
            markets = markets_from('live', ticker)
            if not markets:
                source = 'historical'
                markets = markets_from('historical', ticker)
            for m in markets:
                m['_source'] = source
            append_jsonl(f, markets)
            d.write(ticker + '\n')
            d.flush()
            if i % 50 == 0:
                print(f'{i}/{len(todo)} events done')


def select_markets(path: str = MARKETS_PATH, event_tickers=None,
                   opened_since=None) -> list:
    '''
    Markets worth pulling trades for: binary, a clear yes/no result, not
    disputed or amended, and not a multivariate combo.

    event_tickers: optional set, restrict to those events.
    opened_since: optional date/datetime/ISO string (UTC); keep only markets
    whose open_time (when they went live) is on or after it.
    '''
    since = _parse_ts(opened_since) if opened_since else None
    if opened_since and since is None:
        raise ValueError(f'could not read opened_since={opened_since!r}')

    def ok(m):
        if since is not None:
            opened = _parse_ts(m.get('open_time'))
            if opened is None or opened < since:
                return False
        return (m.get('market_type') == 'binary'
                and m.get('result') in ('yes', 'no')
                and m.get('status') not in ('disputed', 'amended')
                and not m.get('mve_collection_ticker')
                and (event_tickers is None
                     or m.get('event_ticker') in event_tickers))

    seen, markets = set(), []
    for m in read_jsonl(path, keep=ok):
        if m['ticker'] not in seen:
            seen.add(m['ticker'])
            markets.append(m)
    return markets


def trade_sources(market: dict, cutoffs: dict) -> list:
    '''
    Which endpoints can hold this market's trades. Trades created before the
    trades_created_ts cutoff are historical-only, later ones are live-only,
    so a market spanning the cutoff needs both. If the cutoff can't be read,
    ask both (trades are deduplicated by trade_id later).
    '''
    cutoff = _parse_ts((cutoffs or {}).get('trades_created_ts'))
    if cutoff is None:
        return ['historical', 'live']
    opened = _parse_ts(market.get('open_time'))
    closed = _parse_ts(market.get('close_time'))
    sources = []
    if opened is None or opened < cutoff:
        sources.append('historical')
    if closed is None or closed >= cutoff:
        sources.append('live')
    return sources


def save_trades_for_markets(markets: list, out_path: str = TRADES_PATH):
    '''
    Stream every public trade of each market to JSONL, page by page.
    Finished markets are logged in a .done file so rerunning resumes.
    If a run dies mid-market that market is refetched, which can write
    duplicate rows; features.py drops duplicates by trade_id.
    '''
    os.makedirs(os.path.dirname(out_path), exist_ok=True)
    done_path = out_path + '.done'
    done = _read_done(done_path)
    todo = [m for m in markets if m['ticker'] not in done]
    print(f'{len(todo)} markets to fetch trades for ({len(done)} already done)')

    cutoffs = load_cutoffs()
    n_trades = 0

    with open(out_path, 'a', encoding='utf-8') as f, \
            open(done_path, 'a') as d:
        for i, market in enumerate(todo, 1):
            ticker = market['ticker']
            for source in trade_sources(market, cutoffs):
                path = 'trades' if source == 'historical' else 'markets/trades'
                params = {'ticker': ticker, 'limit': 1000}
                try:
                    for items, _ in fetch_pages(path, 'trades', params, source):
                        append_jsonl(f, items)
                        n_trades += len(items)
                except requests.HTTPError as e:
                    if not _is_404(e):
                        raise
            d.write(ticker + '\n')
            d.flush()
            if i % 25 == 0:
                print(f'{i}/{len(todo)} markets done ({n_trades} trades)')

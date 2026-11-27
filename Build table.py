'''
Download the data for the chosen events (resumable), then build the
bet-level table.

Run:  python build_table.py
Start small (set MAX_EVENTS) to check the pipeline, then set it to None.
'''
import random

import kalshi
import features

CATEGORIES = kalshi.CATEGORIES   # or a subset, e.g. {'Mentions', 'Companies'} kalshi.CATEGORIES for all
MAX_EVENTS = 500               # None = every event; a number = random sample
START_DATE = '2025-01-01'        # keep markets that went live on/after this (UTC)

events = kalshi.select_event_tickers(CATEGORIES)
if MAX_EVENTS:
    random.Random(0).shuffle(events)   # fixed seed: same sample every run
    events = events[:MAX_EVENTS]
print(len(events), 'events selected')

kalshi.save_markets_for_events(events)

markets = kalshi.select_markets(event_tickers=set(events),
                                opened_since=START_DATE)
print(len(markets), f'binary markets with a clear result that went live '
      f'on/after {START_DATE}')

kalshi.save_trades_for_markets(markets)

table = features.build_from_files(went_live_since=START_DATE)
print(len(table), 'bets,', table['ticker'].nunique(), 'markets')

table.to_csv('bets_time_2025.csv', index=False)
try:
    table.to_parquet('bets.parquet', index=False)
except ImportError:
    print('pip install pyarrow to also save bets.parquet')

print('\nModel inputs :', features.CORE_FEATURES)
print('After-bet    :', features.AFTERMATH_FEATURES)
print('Evaluation   :', features.OUTCOME_COLUMNS)

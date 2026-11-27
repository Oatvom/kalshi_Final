import json
import pandas as pd
import kalshi

kalshi.save_all_series()
tickers = kalshi.series_tickers_for()
print(len(tickers), 'series in your categories')

kalshi.save_settled_events_for_series(tickers)

with open(kalshi.EVENTS_PATH, encoding='utf-8') as f:
    records = [json.loads(line) for line in f if line.strip()]

events_df = pd.json_normalize(records)
print(len(events_df), 'events')
events_df.to_csv('events.csv', index=False)
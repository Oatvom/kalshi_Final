Here's the whole path, from the first API call to the saved CSV.

The big picture

kalshi.py is a toolbox; nothing in it runs on its own. main.py and build_table.py are the scripts you run, and they call kalshi.py's functions to download data and features.py's functions to build the table. Everything downloaded goes into the data/ folder as JSONL files (one JSON record per line), so files can be appended to a page at a time and resumed after a crash.

series → events → markets → trades → fills → bets
 main.py ──────┘   └──────── build_table.py ────────┘
Stage 0: the plumbing in kalshi.py

Every request goes through get(). It waits so requests stay spaced out (_throttle). On a rate limit (429) it pauses and slows down; on network errors it retries, in the patched version. Kalshi returns long lists in pages, so fetch_pages() keeps following the cursor until there are no more pages.

Each download step records what it finished in a .done file, such as markets.jsonl.done listing finished event tickers. On a rerun it skips anything already listed, which is why Ctrl+C and rerunning is safe.

Stage 1: main.py gets the events
save_all_series() downloads every series (e.g. "Fed rate decision," "Trump mentions") to data/all_series.jsonl.
series_tickers_for() keeps series whose category is one of your six, which gave about 8,446.
save_settled_events_for_series() asks for each series' settled events, one series at a time, and saves them to data/settled_events.jsonl. An event is one question instance, like "Fed decision, March 2025."

This stage is done: 72,848 events.

Stage 2: build_table.py picks events

select_event_tickers(CATEGORIES) reads settled_events.jsonl, keeps events in your categories, and returns their unique tickers. If MAX_EVENTS is a number, the list is shuffled with a fixed seed and cut to that many.

Stage 3: download markets

save_markets_for_events() loops over the chosen events. An event contains one or more markets, the actual yes/no contracts, such as "Fed cuts 25 bp?" and "Fed holds?". For each event it:

asks the live markets endpoint first,
falls back to the historical endpoint if that comes back empty, since older settled markets live only there,
saves every market to data/markets.jsonl, tagged with _source.

This is the slow ~0.65 s/event step.

Stage 4: filter markets

select_markets() reads markets.jsonl and keeps a market only if it:

went live (open_time) on or after START_DATE,
is binary, not scalar,
has a result of yes or no,
isn't disputed or amended,
isn't a combo (no mve_collection_ticker),
belongs to one of the selected events.

Duplicates by ticker are removed.

Stage 5: download trades

save_trades_for_markets() first loads the cutoffs (load_cutoffs(), saved to data/cutoffs.json). Trades older than trades_created_ts exist only in the historical trades endpoint, and newer ones only in the live one.

For each market, trade_sources() compares its open and close times to that cutoff to decide which endpoint(s) to ask. A market spanning the cutoff needs both. Every trade is paged through and appended to data/trades.jsonl. If a run dies mid-market, that market is refetched and some trades get written twice; features.py removes those later.

Stage 6: features.py turns trades into the table

build_from_files() calls load_frames(), which reads trades, markets and events into pandas DataFrames. It loads all of trades.jsonl, not just this run's sample, which is the memory problem from item 2 of your notes. Then build_order_table() runs these steps.

Clean the fills (_prepare_fills). Each trade is one fill. This step:

drops duplicate trade_ids,
works out the taker's side (taker_outcome_side, falling back to the deprecated taker_side),
converts contracts and prices to numbers, filling a missing no price as 1 − yes price,
drops invalid rows,
computes price_paid (yes price if they bought yes, else no price) and cost = contracts × price paid,
rounds the time down to the second.

Group fills into bets (_group_into_bets). One big order sweeping the book shows up as several fills, so fills with the same market, side and second become one bet. For example, 100 contracts at $0.40 and 50 at $0.42 in the same second become one bet: 150 contracts, $61 cost, average price paid about $0.407. The step also records n_fills, the earliest time, and whether any fill was a block trade.

Attach market and event info. Each bet gets its market's open and close times, result, volume and subtitle, plus its event's series, category and title. Then the went_live_since filter drops whole markets that opened before START_DATE.

Add context from other bets in the same market (_add_market_context). Bets are sorted by market and time, and for each bet the step computes:

Price before the bet: the volume-weighted price over the previous 30 minutes, or the previous bet's price if nothing traded in that window.
Spacing: minutes since the last bet.
Size relative to the market: size vs. the market's median bet, and running total volume.
Activity: number of bets in the hour before and the hour after, plus net yes-minus-no flow in the hour before.
Later price moves: how far the price moved 30 minutes and 24 hours later, signed so positive means toward the side the bet took.

Derive the final columns:

Timing: hours since the market opened, hours until close, % of lifetime elapsed, hour of day and day of week in Eastern time, plus their sin/cos versions.
Price: prob_before_bet, and price_impact (how far this bet's price was from the prior price, toward its side).
Size: log contracts, log cost, size as a share of volume so far, final market volume.
Outcome (evaluation only): won, profit_per_contract, and surprise = won − price paid.

Finally it keeps only the named column groups and sorts by bet time.

Stage 7: back in build_table.py

The script prints how many bets and markets the table has, saves bets_time_2025.csv and bets.parquet (if pyarrow is installed), and prints which columns are model inputs, which are after-bet features, and which are outcomes to keep out of the model.

Files at a glance
File	Written by	Holds
data/all_series.jsonl	main.py	every series
data/settled_events.jsonl (+ .done)	main.py	settled events in your categories
data/markets.jsonl (+ .done)	build_table.py, stage 3	every market of the chosen events
data/cutoffs.json	build_table.py, stage 5	live/historical cutoff times
data/trades.jsonl (+ .done)	build_table.py, stage 5	every trade of the filtered markets
bets_time_2025.csv, bets.parquet	build_table.py, stage 7	the final one-row-per-bet table

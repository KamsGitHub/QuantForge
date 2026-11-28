# Data Sources

QuantForge never fabricates market data or fills gaps with synthetic values. Missing
values become `null` and are quarantined with a reason. Synthetic data is used only
in tests (all values in `tests/helpers.py` are synthetic) and, in later milestones,
in clearly labelled benchmarks.

## Yahoo Finance (`--provider yahoo`) — prototyping only

* **Access**: unofficial `yfinance` client (version pinned in `uv.lock`). No API key.
* **Licensing**: Yahoo's terms allow personal use only. Don't redistribute downloaded data and don't commit it (`data/` is git-ignored).
* **Timeframes**: daily only (`1d`). Yahoo's intraday history is too short to be useful (about 7 days for 1-minute bars).
* **Adjustment** (verified 2026-11-27 with `auto_adjust=False`): Open/High/Low/Close **and Volume** are *retroactively split-adjusted*. AAPL closed at about $499 on 2020-08-28 before its 4:1 split, but Yahoo returns 124.81. `Adj Close` is additionally dividend-adjusted. Stored as `price_adjustment = "split_adjusted"`.
  * Consequence: after every future split, a re-download rewrites all earlier prices. Bronze keeps each download; silver holds the latest. Point-in-time reconstruction must read bronze.
* **`Adj Close` is not stable between requests** (verified 2026-11-28): two full downloads 15 minutes apart differed in `adj_close` for 70,776 of 110,203 bars, only for dividend-paying symbols, with a maximum relative difference of 2.3×10⁻⁶. OHLCV and corporate-action fields were identical. Silver's content-hash change detection counts this jitter as revisions (silver updated 70,775 rows on the re-run). Planned fix in M2: derive dividend adjustment factors from `close` and `dividend` instead of consuming Yahoo's `Adj Close`.
* **Corporate actions**: `Dividends` (cash amount per share on the ex-date) → `dividend`; `Stock Splits` (ratio, where Yahoo uses 0.0 for "no split") → `split_ratio` (`null` when 0). The raw values stay in `raw_payload`.
* **Survivorship**: delisted symbols are not available (verified: `LEH` → `not_found`). Any universe built from Yahoo is survivor-only.
* **Calendars**: indexes may trade on days the equity market is closed. Verified: `^VIX` has bars on 2026-05-25 (Memorial Day), 2026-09-07 (Labor Day), and 2026-11-26 (Thanksgiving) with zero volume. These are valid vendor rows, not errors. Feature joins must align them to an equity trading calendar (Milestone 2).
* **Index volume**: `^VIX` volume is 0, and `^GSPC` volume is a vendor aggregate. Don't use either for volume features.

## Alpaca Market Data v2 (`--provider alpaca`)

* **Status**: implemented and unit-tested against an in-process HTTP mock. **Not yet verified against the live API** (requires `QF_ALPACA_API_KEY_ID` / `QF_ALPACA_API_SECRET_KEY`).
* **Endpoint**: `GET /v2/stocks/{symbol}/bars`, paginated with `page_token`, sorted ascending, page size 10,000.
* **Adjustment**: requests `adjustment=raw` (as traded). Stored as `price_adjustment = "raw"`, so corporate-action adjustment happens explicitly downstream.
* **Feed**: `iex` (free) contains **IEX volume only**, a small fraction of consolidated volume. It is not comparable to Yahoo/SIP volume, and volume features must not mix feeds. `sip` requires a paid plan.
* **Window**: `[start, end)` is converted from New York midnights to UTC, respecting DST (tested).
* **Rate limits**: requests are paced by `QF_PROVIDER_MIN_REQUEST_INTERVAL_S` (default 0.5 s). HTTP 429 is retried after `Retry-After`, and 401/403 abort the run.

## Planned

| Source | Milestone | Notes |
|--------|-----------|-------|
| FRED / ALFRED | M2 | Rates, Treasury yields, CPI, GDP. ALFRED vintages give publication-date-correct values (no revision look-ahead). Requires a free API key. |
| SEC EDGAR | M6 | Fundamentals from XBRL company facts; use the filing date, not the period end, for point-in-time joins. |
| Survivorship-free universe | open | Needs historical index constituents and delisted price history, which no free source used so far provides. Results are labelled survivor-only until then. |

## Ingestion behaviour

* One landing run per CLI invocation; run id `YYYYMMDDTHHMMSSZ-<random>`.
* Per-symbol outcome in `_manifest.json`: `ok`, `empty` (no bars in the window), `not_found`, or `failed` (after retries). Exit code 2 when any symbol failed or was not found.
* Retries: exponential backoff (1, 2, 4, 8 s, capped at 60) for transient errors and rate limits only. "Symbol not found" is never retried. An authentication error aborts the whole run without writing `_SUCCESS`.

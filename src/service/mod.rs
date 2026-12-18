pub mod alert;
pub mod alpaca_sign_in;
pub mod annotation;
pub mod archive;
pub mod cache;
pub(crate) mod chart_series;
pub mod custom;
pub mod depth;
pub mod discovery;
pub mod editor_theme;
pub mod fundamentals;
pub mod fx;
pub(crate) mod ibkr_history;
pub mod image;
pub mod keychain;
pub mod liquidation;
pub mod live;
pub mod llm;
pub mod net;
pub mod notify;
pub mod portfolio;
pub mod provider_message;
pub mod snapshot;
pub mod sound;
pub mod stream;
pub mod system;
pub mod taker_flow;
pub mod tradingview;
pub mod update;
pub mod watchlist_quotes;
pub mod webhook;
pub(in crate::service) mod wiring;
pub mod work_queue;

use degenview_market::candles::normalize;
use degenview_market::error::{ErrorKind, ProviderError};
use degenview_market::ports::credentials::AlpacaAuth;
use degenview_market::venue::Venue;
use degenview_market::venue::candles::{CandleRequest, Span};
use degenview_market::venue::exchange::ExchangeVenue;
use degenview_market::venue::options::OptionChain;
use degenview_market::venue::search::{SearchResult, StockListing};
use degenview_market_core::exchange::Exchange;
use degenview_market_core::market::cmc::LatestReading;
use degenview_market_core::market::oanda::OandaCredentials;
use degenview_market_core::{DataSource, Kline, Listing, PmSeries, Timeframe, VenueSymbol};

/// Read only what the market connection has already received. Never open a socket on a frame.
pub(crate) fn ibkr_quote(symbol: &str) -> Option<net::ibkr::TickQuote> {
    wiring::ibkr::market().prices(symbol).map(|(tick, _)| tick)
}

pub(crate) fn ibkr_quote_interval() -> Option<std::time::Duration> {
    let cfg = net::ibkr::IbkrConfig::cached()?;
    (cfg.streaming && matches!(cfg.market_data_type, 1 | 3))
        .then(|| std::time::Duration::from_millis(cfg.stream_poll_ms))
}

pub(crate) fn ibkr_trade(symbol: &str) -> Option<(i64, f64)> {
    let cfg = net::ibkr::IbkrConfig::cached()?;
    if !cfg.streaming || cfg.history.what_to_show.wire_name() != "TRADES" {
        return None;
    }
    wiring::ibkr::market().prices(symbol)?.1
}

/// Once a trade crosses a bucket boundary, ask history for the new candle
/// promptly, while respecting the configured duplicate request window.
pub(crate) fn ibkr_rollover(
    symbol: &VenueSymbol,
    tf: Timeframe,
    last: &Kline,
) -> Option<std::time::Duration> {
    let (ms, _) = ibkr_trade(symbol.as_str())?;
    let grid = symbol.grid();
    if grid.is_open(ms) && grid.bucket_start_ms(tf, ms) > last.open_time {
        return Some(std::time::Duration::from_secs(
            net::ibkr::IbkrConfig::cached()?.duplicate_secs,
        ));
    }
    None
}

pub fn ibkr_auto_backfill() -> bool {
    net::ibkr::IbkrConfig::cached().is_some_and(|cfg| cfg.cache.auto_backfill)
}

pub fn ibkr_refresh_interval() -> Option<std::time::Duration> {
    net::ibkr::IbkrConfig::cached_refresh()
}

/// Configures or clears the loopback IB Gateway endpoint used for `DataSource::Ibkr` market data.
pub fn set_ibkr_market_endpoint(endpoint: Option<net::ibkr::IbkrEndpoint>) {
    wiring::ibkr::set_market_endpoint(endpoint);
}

/// The venue behind `source`.
pub fn for_source(source: DataSource) -> &'static dyn Venue {
    wiring::venues().venue(source)
}

/// [`CandleSource::request_reach`] of `source`; None too for a venue that serves the newest
/// candles only.
///
/// [`CandleSource::request_reach`]: degenview_market::venue::candles::CandleSource::request_reach
pub fn request_reach(source: DataSource) -> Option<usize> {
    match for_source(source).candles() {
        degenview_market::venue::candles::Candles::Ranged(candles) => candles.request_reach(),
        degenview_market::venue::candles::Candles::Newest(_) => None,
    }
}

/// The venue of `exchange`, with its order book, liquidations and trades.
pub fn for_exchange(exchange: Exchange) -> &'static dyn ExchangeVenue {
    wiring::venues().exchange(exchange)
}

/// Every venue, in the order the pickers list them.
pub fn venues() -> impl Iterator<Item = &'static dyn Venue> {
    wiring::venues().all()
}

/// The listings whose forming candle a chart takes from a socket.
pub fn candle_stream_listings() -> impl Iterator<Item = Listing> {
    venues()
        .filter_map(Venue::candle_stream)
        .flat_map(|stream| stream.listings().iter().copied())
}

/// Whether candles older than the ones held can be had for `source` at `timeframe`, which
/// scrolling back past what a refresh brings needs: its venue serves older pages, and its history
/// goes on past one page of the candles it makes `timeframe` from.
pub fn pages_back(source: DataSource, timeframe: Timeframe) -> bool {
    for_source(source).candles().serves_ranges() && source.history_outlasts_a_page(timeframe)
}

/// Whether a chart of `listing` takes its forming candle from a socket: its venue streams candles
/// and follows that market.
pub fn streams_candles(listing: Listing) -> bool {
    for_source(listing.source)
        .candle_stream()
        .is_some_and(|stream| stream.listings().contains(&listing))
}

/// Whether `source`'s trades come from one connection shared by everything that wants them
/// (`live::trades`): a chart of one of its stocks extends its forming candle from them. A chart's
/// own candle stream, where it has one, wins.
pub fn streams_trades(source: DataSource) -> bool {
    for_source(source)
        .quote_stream()
        .is_some_and(|stream| stream.named_only())
}

/// Whether the host of `source`'s provider keeps a schedule of its own for requests (one every few
/// seconds), so its charts are asked for less often.
pub fn is_paced(source: DataSource) -> bool {
    for_source(source)
        .info()
        .pace
        .is_some_and(degenview_market::ports::http::Pace::spaces_requests)
}

/// Settings ▸ Alpaca ▸ Test Connection, with the keys typed on the page.
pub fn alpaca_test_connection(key_id: &str, secret_key: &str) -> Result<(), ProviderError> {
    wiring::venues()
        .alpaca
        .test_connection(&AlpacaAuth::keys(key_id, secret_key))
}

/// Settings ▸ Alpaca ▸ Test Connection, with the token Alpaca's sign-in gave.
pub fn alpaca_test_sign_in(access_token: &str) -> Result<(), ProviderError> {
    wiring::venues()
        .alpaca
        .test_connection(&AlpacaAuth::token(access_token))
}

/// Settings ▸ Oanda ▸ Test Connection, with the login typed on the page.
pub fn oanda_test_connection(login: &OandaCredentials) -> Result<(), ProviderError> {
    wiring::venues().oanda.test_connection(login)
}

/// Settings ▸ CoinMarketCap ▸ Test Connection, with the key saved (or in the environment).
pub fn cmc_test_connection() -> Result<(), ProviderError> {
    wiring::venues().cmc.test_connection()
}

/// Settings ▸ Tiingo ▸ Test Connection, with the saved token.
pub fn tiingo_test_connection() -> Result<(), ProviderError> {
    wiring::venues().tiingo.test_connection()
}

/// Where the candles kept for good are stored: `candle-archive.sqlite` in the data directory.
pub fn candle_archive_path() -> Option<std::path::PathBuf> {
    Some(crate::paths::data_dir()?.join(wiring::archive::FILE_NAME))
}

/// The last reading fetched for a CoinMarketCap "Latest" chart, if any. Cheap enough to ask at
/// every frame: it reads what a fetch kept.
pub fn cmc_latest_reading(symbol: &str) -> Option<LatestReading> {
    wiring::venues().cmc.latest_reading(symbol)
}

/// CoinMarketCap's Fear & Greed Index now, with its daily history (oldest first) when asked for.
/// Blocks. Shares the venue's hour-long response cache with the chart.
pub fn cmc_fear_greed(with_history: bool) -> Result<LatestReading, ProviderError> {
    wiring::venues().cmc.fear_greed(with_history)
}

/// The names the venues that publish them call the assets they list, from their day-long market
/// lists. Blocks.
pub fn listed_asset_names() -> std::sync::Arc<discovery::names::Listed> {
    discovery::names::listed(
        venues()
            .filter_map(Venue::asset_names)
            .flat_map(|names| names.fetch_asset_names()),
    )
}

/// The month every watchlist sidebar draws. One for the app, so tabs and windows showing the same
/// markets share their reads.
pub fn month_trends() -> &'static discovery::trend::TrendLoader {
    static MONTH: std::sync::LazyLock<discovery::trend::TrendLoader> =
        std::sync::LazyLock::new(|| {
            discovery::trend::TrendLoader::new(discovery::trend::MONTH_DAYS, glance_klines)
        });
    &MONTH
}

/// The candles `request` names from the provider behind its symbol's source, oldest first. A
/// source folds finer candles for a length it lacks and answers `ErrorKind::Unsupported` when it
/// cannot reach it, never a nearby one. A source whose API takes no time range
/// (`Candles::Newest`) answers `ErrorKind::NoTimeRange` to any span but the newest.
pub fn fetch_candles(request: &CandleRequest<'_>) -> Result<Vec<Kline>, ProviderError> {
    let source = request.symbol.source();
    let venue = for_source(source);
    // The user's own series are built whole from checked values, and may reach back before 1970,
    // which in a provider's answer is only ever a time left out.
    let fetch = |request: &CandleRequest<'_>| {
        let candles = venue.candles().fetch(request)?;
        Ok(if source.restates_history(request.symbol.as_str()) {
            candles
        } else {
            normalize(candles)
        })
    };
    if source == DataSource::Ibkr {
        return ibkr_history::fetch(request, false, fetch);
    }
    let Span::Latest(limit) = request.span else {
        return fetch(request);
    };
    let symbol = request.symbol;
    let timeframe = request.timeframe;
    let tail = |limit: u32| fetch(&CandleRequest::latest(symbol, timeframe, limit as usize));
    // What may be rewritten is never held: a formula made with the user's data, as the data
    // itself.
    let policy = cache::policy(symbol.listing(), timeframe)
        .filter(|_| !source.restates_history(symbol.as_str()));
    match policy {
        Some(policy) => cache::fetch(symbol, timeframe, limit as u32, policy, tail),
        None => tail(limit as u32),
    }
}

fn chart_page(request: &CandleRequest<'_>) -> Result<Vec<Kline>, ProviderError> {
    if request.symbol.source() == DataSource::Ibkr
        && let degenview_market::venue::candles::Candles::Ranged(source) =
            for_source(DataSource::Ibkr).candles()
    {
        return ibkr_history::fetch(request, true, |req| source.fetch_page(req));
    }
    fetch_candles(request)
}

/// The newest `limit` candles of the market `symbol` names on `source`: [`fetch_candles`] for a
/// caller that holds the market as text.
pub fn fetch_klines(
    source: DataSource,
    symbol: &str,
    timeframe: Timeframe,
    limit: u32,
) -> Result<Vec<Kline>, ProviderError> {
    fetch_candles(&CandleRequest::latest(
        &VenueSymbol::new(source, symbol),
        timeframe,
        limit as usize,
    ))
}

/// The newest candles of a market for a glance (a watchlist row's sparkline, the symbol picker's
/// preview, the new tab's trends): what a venue that keeps its downloads has kept, without asking
/// it, so resting on a market never spends a rationed plan (Tiingo's); any other venue's as
/// [`fetch_klines`] answers.
pub fn glance_klines(
    source: DataSource,
    symbol: &str,
    timeframe: Timeframe,
    limit: u32,
) -> Result<Vec<Kline>, ProviderError> {
    if source == DataSource::Ibkr {
        let bars =
            ibkr_history::preview(&VenueSymbol::new(source, symbol), timeframe, limit as usize);
        return if bars.is_empty() {
            Err(ProviderError::new(source, ErrorKind::NoData))
        } else {
            Ok(bars)
        };
    }
    let Some(kept) = for_source(source).kept() else {
        return fetch_klines(source, symbol, timeframe, limit);
    };
    kept.kept_candles(&CandleRequest::latest(
        &VenueSymbol::new(source, symbol),
        timeframe,
        limit as usize,
    ))
    .map(normalize)
}

/// A chart's candles and, for a streamed source that folds its candles, the base candles the
/// newest of them is made of.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct LiveCandles {
    pub candles: Vec<Kline>,
    /// The base candles of the newest candle's bucket, which a live feed's klines of the same
    /// length merge with bar by bar. Empty when the candles are native, the source has no feed or
    /// the request for them failed.
    pub bars: Vec<Kline>,
}

impl From<Vec<Kline>> for LiveCandles {
    fn from(candles: Vec<Kline>) -> Self {
        Self {
            candles,
            bars: Vec::new(),
        }
    }
}

/// [`fetch_candles`]' newest `limit` for a chart, and for a source that streams its candles and folds `timeframe` from finer
/// ones, one more small request for those candles of the newest bucket (one bucket's
/// worth, after the folded answer). A failed second request leaves `bars` empty: the candles are
/// still good.
pub fn fetch_klines_live(
    symbol: &VenueSymbol,
    timeframe: Timeframe,
    limit: u32,
) -> Result<LiveCandles, ProviderError> {
    chart_series::fetch(symbol, timeframe, limit, || {
        let candles = chart_page(&CandleRequest::latest(symbol, timeframe, limit as usize))?;
        let bars = symbol
            .plan(timeframe)
            .filter(|plan| !plan.is_native() && streams_candles(symbol.listing()))
            .and_then(|plan| {
                let base = fetch_candles(&CandleRequest::latest(
                    symbol,
                    plan.base(),
                    plan.per_target(),
                ))
                .ok()?;
                Some(plan.newest_bucket(&base))
            })
            .unwrap_or_default();
        Ok(LiveCandles { candles, bars })
    })
}

/// How many choices of an event are fetched at once.
const CHOICE_FETCH_PARALLELISM: usize = 6;

/// Price history for each of `choices`, in order. A choice that fails to load comes back empty:
/// the chart draws whatever arrived.
pub fn fetch_choices(
    source: DataSource,
    choices: &[PmSeries],
    timeframe: Timeframe,
    limit: u32,
) -> Vec<(String, Vec<Kline>)> {
    let mut histories = Vec::with_capacity(choices.len());
    for batch in choices.chunks(CHOICE_FETCH_PARALLELISM) {
        std::thread::scope(|scope| {
            let handles: Vec<_> = batch
                .iter()
                .map(|choice| {
                    scope.spawn(|| {
                        fetch_klines(source, &choice.token_id, timeframe, limit).unwrap_or_default()
                    })
                })
                .collect();
            for (choice, handle) in batch.iter().zip(handles) {
                histories.push((choice.token_id.clone(), handle.join().unwrap_or_default()));
            }
        });
    }
    histories
}

/// Search one provider: its hits best first, as many as it keeps. The venue lists its markets and
/// says what it looked for; which comes first is the app's to say (`discovery::rank`).
pub fn search(source: DataSource, query: &str) -> Result<Vec<SearchResult>, ProviderError> {
    let hits = discovery::rank::settle(for_source(source).search().search_tickers(query)?);
    discovery::names::remember_stock_companies(&hits);
    Ok(hits)
}

/// The markets `source` knows to match `query` without asking it, best first: what to list beside
/// the failure of a [`search`].
pub fn known_matches(source: DataSource, query: &str) -> Vec<SearchResult> {
    discovery::rank::settle(for_source(source).search().known_tickers(query))
}

/// What a stock source lists a stock as, company and exchange, for a chart's header. Alpaca's
/// reads the asset list searches use, so it may download it; Yahoo's is a search and Vietcap's
/// and the Moscow Exchange's read the list their search uses. Never from a frame.
pub fn stock_listing(
    source: DataSource,
    ticker: &str,
) -> Result<Option<StockListing>, ProviderError> {
    match source {
        DataSource::Alpaca => wiring::venues().alpaca.stock_listing(ticker),
        DataSource::Yahoo => wiring::venues().yahoo.stock_listing(ticker),
        DataSource::Vci => wiring::venues().vci.stock_listing(ticker),
        DataSource::Moex => wiring::venues().moex.stock_listing(ticker),
        // No other source lists stocks: nothing is listed under its tickers.
        _ => Ok(None),
    }
}

/// `source`'s options on `underlying` that expire on `expiry` (a day since 1970-01-01), or on the
/// nearest date there is one. Never from a frame.
pub fn option_chain(
    source: DataSource,
    underlying: &str,
    expiry: Option<i64>,
) -> Result<OptionChain, ProviderError> {
    match for_source(source).option_chains() {
        Some(chains) => chains.fetch_option_chain(underlying, expiry),
        None => Err(ProviderError::new(source, ErrorKind::UnknownSymbol)),
    }
}

/// Whether a provider can say which markets are busiest right now (Kalshi cannot).
pub fn supports_trending(source: DataSource) -> bool {
    for_source(source).trending().is_some()
}

/// The provider's busiest markets, or an empty list when it cannot say.
pub fn trending(source: DataSource, limit: usize) -> Result<Vec<SearchResult>, ProviderError> {
    for_source(source)
        .trending()
        .map_or(Ok(Vec::new()), |venue| venue.fetch_trending(limit))
}

#[cfg(test)]
mod tests;

use monte_config::{ConfigError, KuruVenueConfig, RuntimeConfig, VenueConfig};
use monte_core::{InstrumentId, InternalOrderId, VenueOrderId};
use monte_engine::{
    EventLoopConfigError, MarketDataPacket, MarketDataUpdatePayload, SourceExchange,
    TradeOrderUpdate,
};
use monte_execution::{
    CancelOrderIdentifier, ExecutionVenue, FillLiquidity, LiveOrder, OrderEvent, OrderStatus,
};
use monte_post_trade::{AsyncPostTradeSink, PostTradeLogWriter, PostTradeSink};
use monte_signals::SignalRegistry;
use monte_strategy::{
    OrderSizeRules, RuntimeBuildOptions, StrategyEngine, StrategyEngineBuildError,
    StrategyEngineOrderEventCycle, StrategyRunner, StrategyRunnerError,
    cancel_identifier_for_exchange,
};
use monte_venues::kuru::{KuruExecutionLimits, KuruMarket};
pub mod binance;
pub mod bot;
pub mod bybit;
pub mod coinbase;
pub mod crystal;
pub mod hellotrade;
pub mod hyperliquid;
pub mod kraken;
pub mod lighter;
pub mod markout_mark;
pub mod okx;
mod onchain;
pub mod order_rules;
pub mod output_access;
pub mod perpl;
pub mod secrets_env;
pub mod strategy_simulation;
pub mod venue_position;
pub mod wallet_lock;
pub mod wallet_telemetry;
pub mod worker_venue;

use std::collections::BTreeMap;
use std::fmt;
use std::fs::File;
use std::io::{self, BufWriter};
use std::path::{Path, PathBuf};

pub use monte_core::build_info::ExtensionBuildInfo;

/// Short git commit hash (with `-dirty` when `crates/` or workspace manifests
/// have uncommitted changes, or `unknown` outside a git checkout) of the
/// `monte` repository at build time.
pub const MONTE_GIT_COMMIT: &str = env!("MONTE_GIT_COMMIT");

pub type RuntimeFilePostTradeSink =
    PostTradeLogWriter<BufWriter<File>, BufWriter<File>, BufWriter<File>>;
pub type RuntimePostTradeSink = AsyncPostTradeSink<RuntimeFilePostTradeSink>;
pub const DEFAULT_POST_TRADE_QUEUE_CAPACITY: usize = 65_536;

#[derive(Debug)]
pub enum RuntimeBuildError {
    Config(ConfigError),
    EventLoop(EventLoopConfigError),
    Strategy(StrategyEngineBuildError),
    Io(io::Error),
    MissingField(&'static str),
    InvalidField {
        field: &'static str,
        message: String,
    },
    UnsupportedVenue(String),
    /// A venue's startup checks or connection failed.
    Venue(String),
}

pub fn process_kuru_market_data_order_fills<V, S>(
    runner: &mut StrategyRunner<V, S>,
    packet: &MarketDataPacket,
) -> Result<Vec<StrategyEngineOrderEventCycle>, StrategyRunnerError<S::Error>>
where
    V: ExecutionVenue,
    S: PostTradeSink,
{
    if !has_kuru_trade_order(packet) {
        return Ok(Vec::new());
    }
    let events = kuru_market_data_order_fill_events(
        packet,
        runner.engine.order_manager.orders().values().collect(),
    );
    if events.is_empty() {
        return Ok(Vec::new());
    }
    runner.on_order_events(events)
}

/// Whether `packet` carries a KURU2 trade against a resting order, the only
/// update fill matching reads. The order manager keeps every order it has
/// seen, so collecting them costs more the longer a strategy runs; most
/// packets are other venues' and skip it.
fn has_kuru_trade_order(packet: &MarketDataPacket) -> bool {
    packet.updates().iter().any(|update| {
        matches!(
            update.payload,
            MarketDataUpdatePayload::TradeOrder(TradeOrderUpdate::Kuru2(_))
        )
    })
}

/// Whether `packet` carries a KURU2 maker fill of `account_id`, the only
/// update [`kuru2_unmatched_own_fills`] can return.
pub fn has_kuru2_fill_of(packet: &MarketDataPacket, account_id: u64) -> bool {
    packet.updates().iter().any(|update| {
        matches!(
            &update.payload,
            MarketDataUpdatePayload::TradeOrder(TradeOrderUpdate::Kuru2(trade))
                if trade.maker_account_id == account_id
        )
    })
}

fn kuru_market_data_order_fill_events(
    packet: &MarketDataPacket,
    orders: Vec<&LiveOrder>,
) -> Vec<OrderEvent> {
    packet
        .updates()
        .iter()
        .filter_map(|update| match &update.payload {
            MarketDataUpdatePayload::TradeOrder(TradeOrderUpdate::Kuru2(trade)) => {
                kuru2_market_data_order_fill(update, trade, &orders)
            }
            _ => None,
        })
        .collect()
}

/// The transaction a market data trade happened in, when the stream names it.
fn trade_transaction_hash(update: &monte_feed::OrderBookUpdate) -> Option<String> {
    update
        .book_update
        .blockchain_attrs
        .as_ref()
        .and_then(|attrs| attrs.transaction_hash.clone())
}

/// A KURU2 maker fill against one of our resting orders. Order ids are
/// unique within a market, and the fill id is the market's trade id, which a
/// receipt names the same way.
fn kuru2_market_data_order_fill(
    update: &monte_engine::MarketDataUpdate,
    trade: &monte_engine::Kuru2TradeOrderUpdate,
    orders: &[&LiveOrder],
) -> Option<OrderEvent> {
    let fill = Kuru2PassiveFill::new(trade);
    let order = kuru2_fill_order(update, &fill.venue_order_id, orders)?;
    Some(fill.filled(order.internal_order_id.clone()))
}

/// The order a KURU2 maker fill is against, found by the venue order id its
/// receipt gave it (unique within a market). Usually it is open; it can also
/// be one we already saw canceled or expired, when the trade happened a block
/// before the cancel or expiry and its market data arrived after the receipt.
/// That fill still happened, so it applies to the ended order.
fn kuru2_fill_order<'a>(
    update: &monte_engine::MarketDataUpdate,
    venue_order_id: &VenueOrderId,
    orders: &[&'a LiveOrder],
) -> Option<&'a LiveOrder> {
    let named = || {
        orders.iter().copied().filter(|order| {
            &order.instrument == update.instrument()
                && order.venue_order_id.as_ref() == Some(venue_order_id)
        })
    };
    named()
        .find(|order| order.is_open())
        .or_else(|| {
            named().find(|order| {
                matches!(order.status, OrderStatus::Canceled | OrderStatus::Expired)
            })
        })
}

/// A KURU2 maker fill from market data, before it is matched to an order.
#[derive(Clone, Debug, PartialEq)]
pub struct Kuru2PassiveFill {
    pub venue_order_id: VenueOrderId,
    pub timestamp: u64,
    pub fill_id: String,
    pub side: monte_core::Side,
    pub price: f64,
    pub quantity: f64,
    pub fee_quote: f64,
    pub transaction_hash: Option<String>,
    /// The fill took the order's whole remaining size.
    pub left_book: bool,
}

impl Kuru2PassiveFill {
    fn new(trade: &monte_engine::Kuru2TradeOrderUpdate) -> Self {
        Self {
            venue_order_id: VenueOrderId::from(trade.order_id.to_string()),
            timestamp: trade.trade_update.timestamp,
            fill_id: monte_venues::kuru::v2::fill_id(trade.trade_id),
            side: trade.maker_side,
            price: trade.price,
            quantity: trade.filled_size,
            fee_quote: trade.maker_fee_quote,
            transaction_hash: trade_transaction_hash(&trade.order_book_update),
            left_book: trade.remaining_size_raw == 0,
        }
    }

    pub fn filled(&self, internal_order_id: InternalOrderId) -> OrderEvent {
        OrderEvent::Filled {
            timestamp: self.timestamp,
            internal_order_id,
            fill_id: self.fill_id.clone(),
            liquidity: FillLiquidity::Passive,
            side: self.side,
            price: self.price,
            quantity: self.quantity,
            fee_quote: self.fee_quote,
            transaction_hash: self.transaction_hash.clone(),
            left_book: self.left_book,
        }
    }
}

/// KURU2 maker fills of `account_id` in `packet` that match no open order.
///
/// Market data can carry a fill before the receipt that tells us the order's
/// id: an order placed and filled in the same block. These are ours, so the
/// caller holds them until the order's acceptance names it, rather than
/// dropping them as fills of someone else's order. A fill of an order we
/// already know, open, canceled, or expired, is not one of these.
pub fn kuru2_unmatched_own_fills(
    packet: &MarketDataPacket,
    orders: &[&LiveOrder],
    account_id: u64,
) -> Vec<Kuru2PassiveFill> {
    packet
        .updates()
        .iter()
        .filter_map(|update| match &update.payload {
            MarketDataUpdatePayload::TradeOrder(TradeOrderUpdate::Kuru2(trade))
                if trade.maker_account_id == account_id =>
            {
                let fill = Kuru2PassiveFill::new(trade);
                kuru2_fill_order(update, &fill.venue_order_id, orders)
                    .is_none()
                    .then_some(fill)
            }
            _ => None,
        })
        .collect()
}

impl fmt::Display for RuntimeBuildError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Config(error) => error.fmt(f),
            Self::EventLoop(error) => error.fmt(f),
            Self::Strategy(error) => write!(f, "{error:?}"),
            Self::Io(error) => error.fmt(f),
            Self::MissingField(field) => write!(f, "missing runtime config field {field}"),
            Self::InvalidField { field, message } => {
                write!(f, "invalid runtime config field {field}: {message}")
            }
            Self::UnsupportedVenue(venue_type) => write!(f, "unsupported venue type {venue_type}"),
            Self::Venue(message) => write!(f, "venue setup failed: {message}"),
        }
    }
}

impl std::error::Error for RuntimeBuildError {}

impl From<ConfigError> for RuntimeBuildError {
    fn from(error: ConfigError) -> Self {
        Self::Config(error)
    }
}

impl From<EventLoopConfigError> for RuntimeBuildError {
    fn from(error: EventLoopConfigError) -> Self {
        Self::EventLoop(error)
    }
}

impl From<StrategyEngineBuildError> for RuntimeBuildError {
    fn from(error: StrategyEngineBuildError) -> Self {
        Self::Strategy(error)
    }
}

impl From<io::Error> for RuntimeBuildError {
    fn from(error: io::Error) -> Self {
        Self::Io(error)
    }
}

pub fn build_runtime_options_with_prod_strategy_id(
    config: &RuntimeConfig,
    prod_strategy_id: u64,
) -> Result<RuntimeBuildOptions, RuntimeBuildError> {
    let strategy_id = config
        .strategy_id
        .clone()
        .ok_or(RuntimeBuildError::MissingField("strategy_id"))?;
    // Every traded instrument has its venue's tick; the default only covers
    // an instrument no venue trades, which validation refuses for actors.
    let default_tick_size = config
        .venues
        .first()
        .and_then(VenueConfig::tick_size)
        .ok_or(RuntimeBuildError::MissingField("venue.tick_size"))?;
    // A live venue's book shows our own orders along with everyone else's.
    let mut options = RuntimeBuildOptions::new(default_tick_size)
        .with_strategy_id(strategy_id)
        .with_prod_strategy_id(prod_strategy_id)
        .with_feeds_show_own_orders(true);
    for venue in &config.venues {
        let instrument = venue
            .instrument()
            .cloned()
            .ok_or(RuntimeBuildError::MissingField("venue.instrument"))?;
        let tick_size = venue
            .tick_size()
            .ok_or(RuntimeBuildError::MissingField("venue.tick_size"))?;
        options = options
            .with_cancel_identifier_for_instrument(
                instrument.clone(),
                cancel_identifier_for_venue(venue),
            )
            .with_tick_size(instrument, tick_size);
    }
    Ok(options)
}

fn cancel_identifier_for_venue(venue: &VenueConfig) -> CancelOrderIdentifier {
    cancel_identifier_for_exchange(&match venue {
        VenueConfig::Kuru2(_) => SourceExchange::Kuru2,
        VenueConfig::Perpl(_) => SourceExchange::Perpl,
        VenueConfig::Crystal(_) => SourceExchange::Crystal,
        VenueConfig::HelloTrade(_) => SourceExchange::HelloTrade,
        VenueConfig::Hyperliquid(_) => SourceExchange::Hyperliquid,
        VenueConfig::Kraken(_) => SourceExchange::Kraken,
        VenueConfig::Lighter(_) => SourceExchange::Lighter,
        VenueConfig::Okx(_) => SourceExchange::Okx,
        VenueConfig::Binance(_) => SourceExchange::Binance,
        VenueConfig::Bybit(_) => SourceExchange::Bybit,
        VenueConfig::Coinbase(_) => SourceExchange::Coinbase,
    })
}

pub fn build_kuru_market(venue_config: &VenueConfig) -> Result<KuruMarket, RuntimeBuildError> {
    let venue = ensure_kuru_venue(venue_config)?;
    let instrument = venue
        .instrument
        .clone()
        .ok_or(RuntimeBuildError::MissingField("venue.instrument"))?;
    // KURU2 trades on chain only, so it needs no exchange symbol; name the
    // market after its instrument.
    let symbol = venue.symbol.clone().unwrap_or_else(|| {
        instrument
            .as_str()
            .split_once('.')
            .map_or(instrument.as_str(), |(_, symbol)| symbol)
            .to_owned()
    });
    Ok(KuruMarket::with_symbol(
        instrument,
        venue
            .market_address
            .clone()
            .ok_or(RuntimeBuildError::MissingField("venue.market_address"))?,
        symbol,
    ))
}

/// The AccountCore account a KURU2 venue trades, if configured; otherwise the
/// signer's own root account is used.
pub fn kuru2_account_id(venue: &VenueConfig) -> Result<Option<u64>, RuntimeBuildError> {
    let VenueConfig::Kuru2(venue) = venue else {
        return Err(RuntimeBuildError::UnsupportedVenue(
            venue.venue_type().to_owned(),
        ));
    };
    venue
        .params
        .get("account_id")
        .map(|value| {
            value
                .as_u64()
                .ok_or_else(|| RuntimeBuildError::InvalidField {
                    field: "account_id",
                    message: "must be a positive integer".to_owned(),
                })
        })
        .transpose()
}

pub fn build_kuru_execution_limits(
    venue: &VenueConfig,
) -> Result<KuruExecutionLimits, RuntimeBuildError> {
    let venue = ensure_kuru_venue(venue)?;
    Ok(KuruExecutionLimits {
        max_base_quantity: optional_venue_positive_numeric_param(venue, "max_order_quantity")?,
        max_quote_notional: optional_venue_positive_numeric_param(
            venue,
            "max_order_quote_notional",
        )?,
    })
}

fn optional_venue_positive_numeric_param(
    venue: &KuruVenueConfig,
    field: &'static str,
) -> Result<Option<f64>, RuntimeBuildError> {
    let Some(value) = venue.params.get(field) else {
        return Ok(None);
    };
    let Some(value) = value.as_f64() else {
        return Err(RuntimeBuildError::InvalidField {
            field,
            message: "must be a number".to_owned(),
        });
    };
    if !value.is_finite() {
        return Err(RuntimeBuildError::InvalidField {
            field,
            message: "must be finite".to_owned(),
        });
    }
    if value <= 0.0 {
        return Err(RuntimeBuildError::InvalidField {
            field,
            message: "must be positive".to_owned(),
        });
    }
    Ok(Some(value))
}

pub fn build_strategy_engine_with_prod_strategy_id(
    config: &RuntimeConfig,
    signal_registry: &SignalRegistry,
    prod_strategy_id: u64,
) -> Result<StrategyEngine, RuntimeBuildError> {
    build_strategy_engine_starting_at(
        config,
        signal_registry,
        prod_strategy_id,
        BTreeMap::new(),
        BTreeMap::new(),
    )
}

/// The strategy engine, starting at `starting_positions` (unlisted
/// instruments start flat), with each venue's `order_rules` for its
/// instrument (unlisted instruments have none). Live, both come from the
/// venues at startup; see [`venue_position`] and [`order_rules`]. Its
/// signals include each traded instrument's markout mark; see
/// [`markout_mark`].
pub fn build_strategy_engine_starting_at(
    config: &RuntimeConfig,
    signal_registry: &SignalRegistry,
    prod_strategy_id: u64,
    starting_positions: BTreeMap<InstrumentId, f64>,
    order_rules: BTreeMap<InstrumentId, OrderSizeRules>,
) -> Result<StrategyEngine, RuntimeBuildError> {
    config.validate()?;
    let mut options = build_runtime_options_with_prod_strategy_id(config, prod_strategy_id)?;
    options.starting_positions = starting_positions;
    for (instrument, rules) in order_rules {
        options = options.with_order_rules(instrument, rules);
    }
    Ok(StrategyEngine::from_config(
        &markout_mark::with_markout_mark_signals(&config.strategy)?,
        &options,
        signal_registry,
    )?)
}

/// Where a strategy process writes its files when `--output-dir` is not
/// given: `<root>/<strategy name>`.
pub const DEFAULT_OUTPUT_ROOT: &str = "/data/post_trade";

/// One run's output files. They share a directory and are each named
/// `<session_id>-<kind>`, so a run's files sit together and a restart never
/// writes into the last run's.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RunOutput {
    pub dir: PathBuf,
    pub session_id: String,
}

impl RunOutput {
    pub fn new(dir: impl Into<PathBuf>, session_id: impl Into<String>) -> Self {
        Self {
            dir: dir.into(),
            session_id: session_id.into(),
        }
    }

    fn file(&self, kind: &str) -> PathBuf {
        self.dir.join(format!("{}-{kind}", self.session_id))
    }

    pub fn post_trade_jsonl(&self) -> PathBuf {
        self.file("post_trade.jsonl")
    }

    pub fn actions_csv(&self) -> PathBuf {
        self.file("actions.csv")
    }

    pub fn responses_csv(&self) -> PathBuf {
        self.file("responses.csv")
    }

    pub fn strategy_log(&self) -> PathBuf {
        self.file("strategy_log.jsonl")
    }
}

/// Opens a run's post-trade output: its JSONL log and its actions and
/// responses CSVs.
pub fn open_post_trade_sink(
    config: &RuntimeConfig,
    output: &RunOutput,
) -> Result<RuntimePostTradeSink, RuntimeBuildError> {
    let queue_capacity = config
        .post_trade
        .as_ref()
        .and_then(|post_trade| post_trade.async_queue_capacity)
        .unwrap_or(DEFAULT_POST_TRADE_QUEUE_CAPACITY);
    let (jsonl, actions, responses) = (
        output.post_trade_jsonl(),
        output.actions_csv(),
        output.responses_csv(),
    );
    let sink =
        open_async_post_trade_log_sink_with_capacity(&jsonl, &actions, &responses, queue_capacity)?;
    output_access::grant_group_read_or_report([
        output.dir.as_path(),
        jsonl.as_path(),
        actions.as_path(),
        responses.as_path(),
    ]);
    Ok(sink)
}

pub fn open_async_post_trade_log_sink_with_capacity(
    jsonl_path: &Path,
    actions_path: &Path,
    responses_path: &Path,
    queue_capacity: usize,
) -> Result<RuntimePostTradeSink, RuntimeBuildError> {
    Ok(AsyncPostTradeSink::try_new(
        open_post_trade_log_sink(jsonl_path, actions_path, responses_path)?,
        queue_capacity,
    )?)
}

pub fn open_post_trade_log_sink(
    jsonl_path: &Path,
    actions_path: &Path,
    responses_path: &Path,
) -> Result<RuntimeFilePostTradeSink, RuntimeBuildError> {
    Ok(PostTradeLogWriter::open(
        jsonl_path,
        actions_path,
        responses_path,
    )?)
}

fn ensure_kuru_venue(venue: &VenueConfig) -> Result<&KuruVenueConfig, RuntimeBuildError> {
    match venue {
        VenueConfig::Kuru2(config) => Ok(config),
        other => Err(RuntimeBuildError::UnsupportedVenue(
            other.venue_type().to_owned(),
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use monte_core::{Side, VenueOrderId};
    use monte_engine::{BookSnapshot, MarketDataUpdate};
    use monte_feed::{BlockchainAttrs, BookUpdate, FeedBookLevel, OrderBookUpdate, TradeUpdate};
    use monte_post_trade::InMemoryPostTradeSink;
    use monte_venues::kuru::{
        KuruCancelOrderRequest, KuruClientError, KuruIocOrderRequest, KuruLimitOrderRequest,
        KuruOrderEvent,
    };
    use monte_venues::kuru::{KuruExecutionClient, KuruExecutionVenue};
    use std::collections::VecDeque;

    #[derive(Clone, Debug, PartialEq)]
    enum KuruCall {
        SubmitLimit(KuruLimitOrderRequest),
        SubmitIoc(KuruIocOrderRequest),
        Cancel(KuruCancelOrderRequest),
    }

    #[derive(Default)]
    struct FakeKuruClient {
        calls: Vec<KuruCall>,
        events: VecDeque<KuruOrderEvent>,
    }

    impl KuruExecutionClient for FakeKuruClient {
        fn submit_limit(&mut self, request: KuruLimitOrderRequest) -> Result<(), KuruClientError> {
            self.calls.push(KuruCall::SubmitLimit(request));
            Ok(())
        }

        fn submit_ioc(&mut self, request: KuruIocOrderRequest) -> Result<(), KuruClientError> {
            self.calls.push(KuruCall::SubmitIoc(request));
            Ok(())
        }

        fn cancel_order(&mut self, request: KuruCancelOrderRequest) -> Result<(), KuruClientError> {
            self.calls.push(KuruCall::Cancel(request));
            Ok(())
        }

        fn poll_events(&mut self) -> Vec<KuruOrderEvent> {
            self.events.drain(..).collect()
        }
    }

    /// A KURU2.MONUSDC runner quoting both sides of a seeded book, fed market
    /// data the way live trading feeds it: our fills in a packet, then the
    /// packet.
    struct Bot {
        runner: StrategyRunner<KuruExecutionVenue<FakeKuruClient>, InMemoryPostTradeSink>,
    }

    impl Bot {
        fn quoting() -> Self {
            let config = valid_config();
            let engine = build_strategy_engine_with_prod_strategy_id(
                &config,
                &SignalRegistry::with_builtins(),
                0,
            )
            .unwrap();
            let market = build_kuru_market(&config.venues[0]).unwrap();
            let venue = KuruExecutionVenue::new(FakeKuruClient::default(), market);
            let mut bot = Self {
                runner: StrategyRunner::new(engine, venue, InMemoryPostTradeSink::new()),
            };
            bot.on_market_data_packet(MarketDataPacket::book_snapshot(BookSnapshot::new(
                1_711_000_000_000_000_000,
                InstrumentId::from("KURU2.MONUSDC"),
                vec![FeedBookLevel::aggregate(99.0, 10.0)],
                vec![FeedBookLevel::aggregate(101.0, 11.0)],
            )))
            .unwrap();
            assert!(matches!(
                bot.runner.venue.client().calls[..],
                [KuruCall::SubmitLimit(_), KuruCall::SubmitLimit(_)]
            ));
            bot
        }

        fn poll_venue(&mut self) -> Result<(), StrategyRunnerError<std::convert::Infallible>> {
            self.runner.poll_venue().map(|_| ())
        }

        fn on_market_data_packet(
            &mut self,
            packet: MarketDataPacket,
        ) -> Result<(), StrategyRunnerError<std::convert::Infallible>> {
            process_kuru_market_data_order_fills(&mut self.runner, &packet)?;
            self.runner.on_market_data_packet(packet)?;
            Ok(())
        }
    }

    #[test]
    fn builds_runtime_options_from_runtime_config() {
        let config = valid_config();

        let options = build_runtime_options_with_prod_strategy_id(&config, 0).unwrap();

        assert_eq!(options.strategy_id.as_str(), "Strategy:test");
        assert_eq!(options.prod_strategy_id, 0);
        assert_eq!(options.default_tick_size, 0.01);
        let instrument = InstrumentId::from("KURU2.MONUSDC");
        assert_eq!(
            options.cancel_identifier_for(&instrument),
            CancelOrderIdentifier::VenueOrderId
        );
        assert_eq!(options.tick_sizes.get(&instrument).copied(), Some(0.01));
    }

    #[test]
    fn builds_kuru_market_from_venue_config() {
        let config = valid_config();

        let market = build_kuru_market(&config.venues[0]).unwrap();

        assert_eq!(market.instrument.as_str(), "KURU2.MONUSDC");
        assert_eq!(market.market_address, "0xmarket");
        assert_eq!(market.symbol, "MONUSDC");
    }

    #[test]
    fn kuru_execution_limits_come_from_the_venue_config() {
        let mut config = valid_config();
        let VenueConfig::Kuru2(venue) = &mut config.venues[0] else {
            unreachable!("the fixture is a Kuru venue")
        };
        venue
            .params
            .insert("max_order_quantity".to_owned(), serde_json::json!(0.05));
        venue.params.insert(
            "max_order_quote_notional".to_owned(),
            serde_json::json!(250.0),
        );

        assert_eq!(
            build_kuru_execution_limits(&config.venues[0]).unwrap(),
            KuruExecutionLimits {
                max_base_quantity: Some(0.05),
                max_quote_notional: Some(250.0),
            }
        );
    }

    #[cfg(unix)]
    #[test]
    fn a_runs_post_trade_files_are_group_readable_under_a_private_umask() {
        use std::os::unix::fs::PermissionsExt;

        let config = valid_config();
        let dir = std::env::current_dir()
            .unwrap()
            .join("target")
            .join("test-output")
            .join(format!("post-trade-group-read-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let output = RunOutput::new(&dir, "run_a");
        let files = [
            output.post_trade_jsonl(),
            output.actions_csv(),
            output.responses_csv(),
        ];
        // What a unit's `UMask=0077` leaves: owner-only directory and files.
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o700)).unwrap();
        for file in &files {
            std::fs::write(file, b"").unwrap();
            std::fs::set_permissions(file, std::fs::Permissions::from_mode(0o600)).unwrap();
        }

        drop(open_post_trade_sink(&config, &output).unwrap());

        let mode = |path: &Path| std::fs::metadata(path).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode(&dir), 0o750);
        for file in &files {
            assert_eq!(mode(file), 0o640, "{}", file.display());
        }
    }

    #[test]
    fn opens_a_runs_post_trade_files_in_its_output_dir() {
        let config = valid_config();
        let dir = std::env::current_dir()
            .unwrap()
            .join("target")
            .join("test-output")
            .join(format!("post-trade-sink-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);

        drop(open_post_trade_sink(&config, &RunOutput::new(&dir, "run_a")).unwrap());
        drop(open_post_trade_sink(&config, &RunOutput::new(&dir, "run_b")).unwrap());

        let mut names = std::fs::read_dir(&dir)
            .unwrap()
            .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
            .collect::<Vec<_>>();
        names.sort();
        assert_eq!(
            names,
            [
                "run_a-actions.csv",
                "run_a-post_trade.jsonl",
                "run_a-responses.csv",
                "run_b-actions.csv",
                "run_b-post_trade.jsonl",
                "run_b-responses.csv",
            ]
        );
    }

    #[test]
    fn kuru2_market_data_trade_order_is_a_passive_fill_with_its_maker_fee() {
        let mut bot = Bot::quoting();
        let buy_internal_order_id = match &bot.runner.venue.client().calls[0] {
            KuruCall::SubmitLimit(request) => request.internal_order_id.clone(),
            call => panic!("expected first call to submit a limit order, got {call:?}"),
        };
        bot.runner
            .venue
            .client_mut()
            .events
            .push_back(KuruOrderEvent::Accepted {
                timestamp: 1_711_000_000_000_000_000,
                internal_order_id: buy_internal_order_id.clone(),
                venue_order_id: VenueOrderId::from("396558"),
                transaction_hash: Some("0xsubmit".to_owned()),
            });
        bot.poll_venue().unwrap();

        let timestamp = 1_711_000_000_100_000_000;
        // A fill of another order at the same price is not ours.
        let fill_leaving = |order_id: u64, trade_id: u64, remaining_size_raw: u128| {
            MarketDataUpdate::kuru2_trade_order(
                "KURU2.MONUSDC",
                monte_engine::Kuru2TradeOrderUpdate {
                    order_book_update: OrderBookUpdate::new(
                        BookUpdate::new(timestamp, Side::Buy, 99.0, 1000.0, 999.998)
                            .with_blockchain_attrs(
                                BlockchainAttrs::new(54_467_392, 3, trade_id)
                                    .with_transaction_hash("0xtrade"),
                            ),
                        order_id.to_string(),
                        999.998,
                    ),
                    trade_update: TradeUpdate::new(timestamp, Side::Sell, 99.0, 0.002),
                    trade_id,
                    order_id,
                    maker_account_id: 4,
                    taker_account_id: 9,
                    maker_side: Side::Buy,
                    taker_side: Side::Sell,
                    price_raw: 990_000,
                    price: 99.0,
                    filled_size_raw: 20_000_000,
                    filled_size: 0.002,
                    remaining_size_raw,
                    remaining_size: remaining_size_raw as f64 / 1e10,
                    notional: 0.198,
                    maker_fee_pps: 1_000,
                    maker_fee_quote: 0.000019,
                },
            )
        };
        let fill = |order_id, trade_id| fill_leaving(order_id, trade_id, 9_999_980_000_000);
        bot.on_market_data_packet(MarketDataPacket::new(vec![fill(1, 7), fill(396_558, 8)]))
            .unwrap();

        let order = bot
            .runner
            .engine
            .order_manager
            .live_order(&buy_internal_order_id)
            .unwrap();
        assert_eq!(order.filled_quantity, 0.002);
        let fills = kuru_market_data_order_fill_events(
            &MarketDataPacket::single(fill(396_558, 8)),
            vec![order],
        );
        assert!(matches!(
            &fills[..],
            [OrderEvent::Filled {
                fill_id,
                fee_quote,
                liquidity: FillLiquidity::Passive,
                transaction_hash: Some(transaction_hash),
                left_book: false,
                ..
            }] if fill_id == "kuru2:8"
                && *fee_quote == 0.000019
                && transaction_hash == "0xtrade"
        ));
        // A fill that leaves nothing of the order says it left the book.
        let fills = kuru_market_data_order_fill_events(
            &MarketDataPacket::single(fill_leaving(396_558, 9, 0)),
            vec![order],
        );
        assert!(matches!(
            &fills[..],
            [OrderEvent::Filled {
                left_book: true,
                ..
            }]
        ));

        // Only a packet with a trade against a resting order is matched to
        // orders; a held fill needs one of this account's.
        let trade = MarketDataPacket::single(fill(396_558, 10));
        assert!(has_kuru_trade_order(&trade));
        assert!(has_kuru2_fill_of(&trade, 4));
        assert!(!has_kuru2_fill_of(&trade, 9));
        let book = MarketDataPacket::single(MarketDataUpdate::book_update(
            "KURU.MONUSDC",
            BookUpdate::new(timestamp, Side::Buy, 99.0, 1000.0, 999.998),
        ));
        assert!(!has_kuru_trade_order(&book));
        assert!(!has_kuru2_fill_of(&book, 4));
    }

    /// A trade a block before our cancel can reach us after the cancel's
    /// receipt: the order is already canceled when market data reports the
    /// fill. It still counts toward position, and it is not held as a fill
    /// of an order we have yet to hear about.
    #[test]
    fn kuru2_fill_of_an_order_already_canceled_still_counts() {
        let mut bot = Bot::quoting();
        let buy = match &bot.runner.venue.client().calls[0] {
            KuruCall::SubmitLimit(request) => request.internal_order_id.clone(),
            call => panic!("expected first call to submit a limit order, got {call:?}"),
        };
        bot.runner
            .venue
            .client_mut()
            .events
            .push_back(KuruOrderEvent::Accepted {
                timestamp: 1,
                internal_order_id: buy.clone(),
                venue_order_id: VenueOrderId::from("700"),
                transaction_hash: None,
            });
        bot.poll_venue().unwrap();
        bot.runner.engine.request_shutdown_cancels(2).unwrap();
        bot.runner
            .venue
            .client_mut()
            .events
            .push_back(KuruOrderEvent::CancelAccepted {
                timestamp: 3,
                internal_order_id: buy.clone(),
                transaction_hash: Some("0xcancel".to_owned()),
            });
        bot.poll_venue().unwrap();
        let order = bot.runner.engine.order_manager.live_order(&buy).unwrap();
        assert_eq!(order.status, OrderStatus::Canceled);
        let instrument = InstrumentId::from("KURU2.MONUSDC");
        assert_eq!(
            bot.runner
                .engine
                .strategy
                .position_for_instrument(&instrument),
            0.0
        );

        // The trade was in the block before the cancel: 0.002 filled, 999.998 left.
        let trade = MarketDataUpdate::kuru2_trade_order(
            "KURU2.MONUSDC",
            monte_engine::Kuru2TradeOrderUpdate {
                order_book_update: OrderBookUpdate::new(
                    BookUpdate::new(4, Side::Buy, 99.0, 1000.0, 999.998).with_blockchain_attrs(
                        BlockchainAttrs::new(1_000, 4, 2).with_transaction_hash("0xtrade"),
                    ),
                    "700".to_owned(),
                    999.998,
                ),
                trade_update: TradeUpdate::new(4, Side::Sell, 99.0, 0.002),
                trade_id: 70,
                order_id: 700,
                maker_account_id: 42,
                taker_account_id: 9,
                maker_side: Side::Buy,
                taker_side: Side::Sell,
                price_raw: 990_000,
                price: 99.0,
                filled_size_raw: 20_000_000,
                filled_size: 0.002,
                remaining_size_raw: 9_999_980_000_000,
                remaining_size: 999.998,
                notional: 0.198,
                maker_fee_pps: 1_000,
                maker_fee_quote: 0.000019,
            },
        );
        let packet = MarketDataPacket::single(trade);
        let orders: Vec<&LiveOrder> = bot.runner.engine.order_manager.orders().values().collect();
        assert!(kuru2_unmatched_own_fills(&packet, &orders, 42).is_empty());
        bot.on_market_data_packet(packet).unwrap();

        let order = bot.runner.engine.order_manager.live_order(&buy).unwrap();
        assert_eq!(order.status, OrderStatus::Canceled);
        assert_eq!(order.filled_quantity, 0.002);
        assert_eq!(
            bot.runner
                .engine
                .strategy
                .position_for_instrument(&instrument),
            0.002
        );
    }

    /// A trade a block before an expiry (such as an own IOC removing a resting
    /// order without a cancel leg) can reach us after the receipt that marked
    /// the order expired. It still counts toward position, and it is not held
    /// as a fill of an order we have yet to hear about.
    #[test]
    fn kuru2_fill_of_an_order_already_expired_still_counts() {
        let mut bot = Bot::quoting();
        let buy = match &bot.runner.venue.client().calls[0] {
            KuruCall::SubmitLimit(request) => request.internal_order_id.clone(),
            call => panic!("expected first call to submit a limit order, got {call:?}"),
        };
        bot.runner
            .venue
            .client_mut()
            .events
            .push_back(KuruOrderEvent::Accepted {
                timestamp: 1,
                internal_order_id: buy.clone(),
                venue_order_id: VenueOrderId::from("701"),
                transaction_hash: None,
            });
        bot.poll_venue().unwrap();
        bot.runner
            .venue
            .client_mut()
            .events
            .push_back(KuruOrderEvent::Expired {
                timestamp: 3,
                internal_order_id: buy.clone(),
                transaction_hash: Some("0xexpire".to_owned()),
            });
        bot.poll_venue().unwrap();
        let order = bot.runner.engine.order_manager.live_order(&buy).unwrap();
        assert_eq!(order.status, OrderStatus::Expired);
        let instrument = InstrumentId::from("KURU2.MONUSDC");
        assert_eq!(
            bot.runner
                .engine
                .strategy
                .position_for_instrument(&instrument),
            0.0
        );

        let trade_update = |timestamp, trade_id, filled_size, filled_size_raw, remaining_size_raw| {
            let remaining_size = remaining_size_raw as f64 / 1e10;
            MarketDataUpdate::kuru2_trade_order(
                "KURU2.MONUSDC",
                monte_engine::Kuru2TradeOrderUpdate {
                    order_book_update: OrderBookUpdate::new(
                        BookUpdate::new(timestamp, Side::Buy, 99.0, 1000.0, remaining_size)
                            .with_blockchain_attrs(
                                BlockchainAttrs::new(1_000, 4, trade_id)
                                    .with_transaction_hash("0xtrade"),
                            ),
                        "701".to_owned(),
                        remaining_size,
                    ),
                    trade_update: TradeUpdate::new(timestamp, Side::Sell, 99.0, filled_size),
                    trade_id,
                    order_id: 701,
                    maker_account_id: 42,
                    taker_account_id: 9,
                    maker_side: Side::Buy,
                    taker_side: Side::Sell,
                    price_raw: 990_000,
                    price: 99.0,
                    filled_size_raw,
                    filled_size,
                    remaining_size_raw,
                    remaining_size,
                    notional: 99.0 * filled_size,
                    maker_fee_pps: 1_000,
                    maker_fee_quote: 0.000019,
                },
            )
        };

        // Partial fill from an earlier block, followed by a fill that emptied the order.
        let partial = MarketDataPacket::single(trade_update(
            4,
            71,
            0.002,
            20_000_000,
            9_999_980_000_000,
        ));
        let orders: Vec<&LiveOrder> = bot.runner.engine.order_manager.orders().values().collect();
        assert!(kuru2_unmatched_own_fills(&partial, &orders, 42).is_empty());
        bot.on_market_data_packet(partial).unwrap();

        let emptying = MarketDataPacket::single(trade_update(5, 72, 0.003, 30_000_000, 0));
        let orders: Vec<&LiveOrder> = bot.runner.engine.order_manager.orders().values().collect();
        assert!(kuru2_unmatched_own_fills(&emptying, &orders, 42).is_empty());
        bot.on_market_data_packet(emptying).unwrap();

        let order = bot.runner.engine.order_manager.live_order(&buy).unwrap();
        assert_eq!(order.status, OrderStatus::Expired);
        assert!((order.filled_quantity - 0.005).abs() < 1e-12);
        assert!(
            (bot.runner
                .engine
                .strategy
                .position_for_instrument(&instrument)
                - 0.005)
                .abs()
                < 1e-12
        );
    }

    /// Market data can report a fill of ours before the receipt that gives the
    /// order its id. Only those are returned: not fills of orders we already
    /// know, nor fills of other accounts.
    #[test]
    fn kuru2_unmatched_own_fills_are_ours_and_not_yet_matched() {
        let mut bot = Bot::quoting();
        let known = match &bot.runner.venue.client().calls[0] {
            KuruCall::SubmitLimit(request) => request.internal_order_id.clone(),
            call => panic!("expected first call to submit a limit order, got {call:?}"),
        };
        bot.runner
            .venue
            .client_mut()
            .events
            .push_back(KuruOrderEvent::Accepted {
                timestamp: 1,
                internal_order_id: known,
                venue_order_id: VenueOrderId::from("100"),
                transaction_hash: None,
            });
        bot.poll_venue().unwrap();

        let fill = |order_id: u64, trade_id: u64, maker_account_id: u64, remaining: u128| {
            MarketDataUpdate::kuru2_trade_order(
                "KURU2.MONUSDC",
                monte_engine::Kuru2TradeOrderUpdate {
                    order_book_update: OrderBookUpdate::new(
                        BookUpdate::new(5, Side::Buy, 99.0, 1.0, 0.0).with_blockchain_attrs(
                            BlockchainAttrs::new(1, 3, trade_id).with_transaction_hash("0xtrade"),
                        ),
                        order_id.to_string(),
                        0.0,
                    ),
                    trade_update: TradeUpdate::new(5, Side::Sell, 99.0, 0.002),
                    trade_id,
                    order_id,
                    maker_account_id,
                    taker_account_id: 9,
                    maker_side: Side::Buy,
                    taker_side: Side::Sell,
                    price_raw: 990_000,
                    price: 99.0,
                    filled_size_raw: 20_000_000,
                    filled_size: 0.002,
                    remaining_size_raw: remaining,
                    remaining_size: remaining as f64 / 1e10,
                    notional: 0.198,
                    maker_fee_pps: 1_000,
                    maker_fee_quote: 0.000019,
                },
            )
        };
        let packet = MarketDataPacket::new(vec![
            fill(100, 1, 54, 0),
            fill(200, 2, 54, 0),
            fill(300, 3, 7, 0),
            fill(400, 4, 54, 5),
        ]);
        let orders: Vec<&LiveOrder> = bot.runner.engine.order_manager.orders().values().collect();
        let unmatched = kuru2_unmatched_own_fills(&packet, &orders, 54);

        assert_eq!(
            unmatched,
            vec![
                Kuru2PassiveFill {
                    venue_order_id: VenueOrderId::from("200"),
                    timestamp: 5,
                    fill_id: "kuru2:2".to_owned(),
                    side: Side::Buy,
                    price: 99.0,
                    quantity: 0.002,
                    fee_quote: 0.000019,
                    transaction_hash: Some("0xtrade".to_owned()),
                    left_book: true,
                },
                Kuru2PassiveFill {
                    venue_order_id: VenueOrderId::from("400"),
                    timestamp: 5,
                    fill_id: "kuru2:4".to_owned(),
                    side: Side::Buy,
                    price: 99.0,
                    quantity: 0.002,
                    fee_quote: 0.000019,
                    transaction_hash: Some("0xtrade".to_owned()),
                    left_book: false,
                },
            ]
        );
    }

    fn valid_config() -> RuntimeConfig {
        RuntimeConfig::from_json(
            r#"
            {
              "strategy_id": "Strategy:test",
              "venue": {
                "type": "Kuru2",
                "instrument": "KURU2.MONUSDC",
                "tick_size": 0.01,
                "market_address": "0xmarket",
                "order_entry": "direct"
              },
              "strategy": {
                "actors": [
                  {
                    "id": "Quoter:q1",
                    "type": "Quoter",
                    "valuation": "LinearCombination:fair",
                    "instrument": "KURU2.MONUSDC",
                    "quantity": 1000,
                    "iterations_widen": 50,
                    "iterations_max": 100,
                    "baseline_edge_bps": 2,
                    "prop_skew_entry": 0.5,
                    "prop_skew_exit": 0.25,
                    "prop_maintain": 0.3
                  }
                ],
                "signals": [
                  {
                    "id": "Midpoint:spot",
                    "type": "Midpoint",
                    "instrument": "KURU2.MONUSDC"
                  },
                  {
                    "id": "LinearCombination:fair",
                    "type": "LinearCombination",
                    "weights": [1.0],
                    "signals": ["Midpoint:spot"]
                  }
                ],
                "feeds": [
                  {
                    "instrument": "KURU2.MONUSDC"
                  }
                ],
                "pnl_mark_signal": "LinearCombination:fair",
                "pnl_monitor_params": {
                  "drawdown_reduce": 500,
                  "drawdown_shutdown": 1500
                },
                "max_short_position": 500000
              }
            }
            "#,
        )
        .unwrap()
    }
}

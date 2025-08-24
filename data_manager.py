#!/usr/bin/env python3
"""
data_manager.py
Ultimate Multi-Exchange Intelligence System - Data Management

This module handles all data management operations including:
- Data aggregation from multiple exchanges
- Data normalization and cleaning
- Real-time data processing
- Historical data management
- Data quality assurance
- Data caching and optimization
"""

import asyncio
import time
import logging
from typing import Dict, List, Any, Optional, Set, Tuple, Deque
from datetime import datetime, timedelta
from dataclasses import dataclass, field, asdict
from collections import defaultdict, deque
import threading
import warnings
from enum import Enum
import json

warnings.filterwarnings('ignore')

# Import local modules
from config import get_config
from models import (
    CandlestickData, TickData, OrderBookData, ExecutedTrade,
    OrderBlock, TechnicalIndicators, ConfluenceZone,
    TradingSignal, create_timestamp, serialize_model, deserialize_model,
    ExchangeType
)
from database import DatabaseInterface, get_database
from utils import (
    LRUCache, PerformanceMonitor, timer, retry,
    calculate_moving_average, calculate_exponential_moving_average,
    calculate_standard_deviation, normalize_value, clamp_value
)

# Setup logging
logger = logging.getLogger(__name__)

# ---------------------------
# Data Aggregation Models
# ---------------------------

@dataclass
class DataQualityMetrics:
    """Data quality metrics for monitoring."""
    total_messages: int = 0
    valid_messages: int = 0
    invalid_messages: int = 0
    average_latency: float = 0.0
    max_latency: float = 0.0
    min_latency: float = float('inf')
    last_updated: float = field(default_factory=time.time)
    consecutive_errors: int = 0
    recovery_count: int = 0

    def get_quality_score(self) -> float:
        """Calculate data quality score (0-100)."""
        if self.total_messages == 0:
            return 0.0
        
        validity_score = (self.valid_messages / self.total_messages) * 60
        latency_score = max(0, 40 - (self.average_latency * 10))  # Lower latency = better score
        error_penalty = min(30, self.consecutive_errors * 5)  # Penalty for consecutive errors
        
        return clamp_value(validity_score + latency_score - error_penalty, 0, 100)

    def record_error(self):
        """Record an error occurrence."""
        self.invalid_messages += 1
        self.consecutive_errors += 1
        self.total_messages += 1

    def record_success(self):
        """Record a successful operation."""
        self.valid_messages += 1
        if self.consecutive_errors > 0:
            self.recovery_count += 1
        self.consecutive_errors = 0
        self.total_messages += 1


@dataclass
class SymbolDataState:
    """Current data state for a symbol."""
    symbol: str
    exchange: str
    last_price: Optional[float] = None
    last_volume: Optional[float] = None
    price_change_24h: Optional[float] = None
    volume_change_24h: Optional[float] = None
    best_bid: Optional[float] = None
    best_ask: Optional[float] = None
    spread: Optional[float] = None
    orderbook_depth: Optional[float] = None
    last_updated: float = field(default_factory=time.time)
    vwap_1h: Optional[float] = None
    volatility_24h: Optional[float] = None

    def update_from_tick(self, tick: TickData):
        """Update state from tick data."""
        self.last_price = tick.price
        self.last_volume = tick.volume
        self.last_updated = time.time()

    def update_from_orderbook(self, orderbook: OrderBookData):
        """Update state from orderbook data."""
        if orderbook.bids:
            self.best_bid = orderbook.bids[0].price
        if orderbook.asks:
            self.best_ask = orderbook.asks[0].price
        if self.best_bid and self.best_ask:
            self.spread = self.best_ask - self.best_bid
        self.last_updated = time.time()


class DataPriority(Enum):
    """Priority levels for data processing."""
    HIGH = 1    # Real-time trading signals
    MEDIUM = 2  # Order book updates, recent trades
    LOW = 3     # Historical data, analytics


# ---------------------------
# Data Manager Class
# ---------------------------

class DataManager:
    """Main data management class."""

    def __init__(self):
        self.config = get_config()
        self.db = get_database()
        
        # Data storage
        self.symbol_states: Dict[str, Dict[str, SymbolDataState]] = defaultdict(dict)  # symbol -> exchange -> state
        self.data_quality: Dict[str, Dict[str, DataQualityMetrics]] = defaultdict(lambda: defaultdict(DataQualityMetrics))
        self.recent_ticks: Dict[str, Dict[str, Deque[TickData]]] = defaultdict(lambda: defaultdict(lambda: deque(maxlen=1000)))
        self.recent_candles: Dict[str, Dict[str, Dict[str, List[CandlestickData]]]] = defaultdict(
            lambda: defaultdict(lambda: defaultdict(list))
        )
        
        # Caching
        self.cache = LRUCache(max_size=10000)
        self.performance_monitor = PerformanceMonitor()
        
        # Processing queues with priorities
        self.high_priority_queue = asyncio.Queue()
        self.medium_priority_queue = asyncio.Queue()
        self.low_priority_queue = asyncio.Queue()
        
        # Background tasks
        self.background_tasks: List[asyncio.Task] = []
        
        # Status
        self.running = False
        self.initialized = False
        self._lock = threading.RLock()

    async def initialize(self):
        """Initialize data manager."""
        if self.initialized:
            return
            
        logger.info("Initializing Data Manager...")
        try:
            # Initialize symbol states for all enabled symbols and exchanges
            for exchange in self.config.get_enabled_exchanges():
                for symbol in self.config.get_enabled_symbols(exchange):
                    with self._lock:
                        if exchange not in self.symbol_states[symbol]:
                            self.symbol_states[symbol][exchange] = SymbolDataState(
                                symbol=symbol, exchange=exchange
                            )
                        self.data_quality[symbol][exchange] = DataQualityMetrics()

            # Start background tasks
            self.running = True
            self.background_tasks.extend([
                asyncio.create_task(self._process_high_priority_queue()),
                asyncio.create_task(self._process_medium_priority_queue()),
                asyncio.create_task(self._process_low_priority_queue()),
                asyncio.create_task(self._monitor_data_quality()),
                asyncio.create_task(self._cleanup_old_data()),
                asyncio.create_task(self._calculate_advanced_metrics())
            ])

            self.initialized = True
            logger.info("Data Manager initialized successfully")
            
        except Exception as e:
            logger.error(f"Failed to initialize Data Manager: {e}")
            raise

    async def add_market_data(self, data: Any, data_type: str, exchange: str, priority: DataPriority = DataPriority.MEDIUM):
        """Add market data to appropriate processing queue."""
        try:
            item = {
                'data': data,
                'type': data_type,
                'exchange': exchange,
                'timestamp': time.time(),
                'received_at': time.time()
            }
            
            if priority == DataPriority.HIGH:
                await self.high_priority_queue.put(item)
            elif priority == DataPriority.MEDIUM:
                await self.medium_priority_queue.put(item)
            else:
                await self.low_priority_queue.put(item)
                
            # Update quality metrics
            metrics = self.data_quality[data.symbol][exchange]
            metrics.record_success()
            
        except Exception as e:
            logger.error(f"Error adding market data to queue: {e}")
            if hasattr(data, 'symbol'):
                metrics = self.data_quality[data.symbol][exchange]
                metrics.record_error()

    async def _process_high_priority_queue(self):
        """Process high priority data from the queue."""
        while self.running:
            try:
                item = await self.high_priority_queue.get()
                start_time = time.time()
                
                await self._process_data_item(item)
                
                processing_time = time.time() - start_time
                self.performance_monitor.record_metric('high_priority_processing_time', processing_time)
                self.performance_monitor.record_metric('high_priority_queue_size', self.high_priority_queue.qsize())
                
                self.high_priority_queue.task_done()
                
            except Exception as e:
                logger.error(f"Error processing high priority queue item: {e}")
                await asyncio.sleep(0.1)  # Short sleep to prevent busy waiting on errors

    async def _process_medium_priority_queue(self):
        """Process medium priority data from the queue."""
        while self.running:
            try:
                if not self.high_priority_queue.empty():
                    await asyncio.sleep(0.01)  # Yield to high priority tasks
                    continue
                    
                item = await asyncio.wait_for(self.medium_priority_queue.get(), timeout=0.1)
                start_time = time.time()
                
                await self._process_data_item(item)
                
                processing_time = time.time() - start_time
                self.performance_monitor.record_metric('medium_priority_processing_time', processing_time)
                self.performance_monitor.record_metric('medium_priority_queue_size', self.medium_priority_queue.qsize())
                
                self.medium_priority_queue.task_done()
                
            except asyncio.TimeoutError:
                continue
            except Exception as e:
                logger.error(f"Error processing medium priority queue item: {e}")
                await asyncio.sleep(0.5)

    async def _process_low_priority_queue(self):
        """Process low priority data from the queue."""
        while self.running:
            try:
                if not self.high_priority_queue.empty() or not self.medium_priority_queue.empty():
                    await asyncio.sleep(0.1)  # Yield to higher priority tasks
                    continue
                    
                item = await asyncio.wait_for(self.low_priority_queue.get(), timeout=1.0)
                start_time = time.time()
                
                await self._process_data_item(item)
                
                processing_time = time.time() - start_time
                self.performance_monitor.record_metric('low_priority_processing_time', processing_time)
                self.performance_monitor.record_metric('low_priority_queue_size', self.low_priority_queue.qsize())
                
                self.low_priority_queue.task_done()
                
            except asyncio.TimeoutError:
                continue
            except Exception as e:
                logger.error(f"Error processing low priority queue item: {e}")
                await asyncio.sleep(1)

    async def _process_data_item(self, item: Dict[str, Any]):
        """Process individual data item."""
        try:
            data = item['data']
            data_type = item['type']
            exchange = item['exchange']
            
            if data_type == 'tick':
                await self._process_tick_data(data, exchange)
            elif data_type == 'orderbook':
                await self._process_orderbook_data(data, exchange)
            elif data_type == 'candle':
                await self._process_candle_data(data, exchange)
            elif data_type == 'trade':
                await self._process_trade_data(data, exchange)
            elif data_type == 'signal':
                await self._process_signal_data(data, exchange)
                
            # Update latency metrics
            processing_latency = time.time() - item['received_at']
            network_latency = item['received_at'] - item['timestamp']
            
            metrics = self.data_quality[data.symbol][exchange]
            metrics.average_latency = (metrics.average_latency * 0.9) + (processing_latency * 0.1)
            metrics.max_latency = max(metrics.max_latency, processing_latency)
            metrics.min_latency = min(metrics.min_latency, processing_latency)
            
            # Record network latency separately
            self.performance_monitor.record_metric(f'network_latency_{exchange}', network_latency)
            
        except Exception as e:
            logger.error(f"Error processing data item: {e}")
            if hasattr(data, 'symbol'):
                metrics = self.data_quality[data.symbol][exchange]
                metrics.record_error()

    async def _process_tick_data(self, tick: TickData, exchange: str):
        """Process tick/trade data."""
        try:
            # Update symbol state
            if tick.symbol in self.symbol_states and exchange in self.symbol_states[tick.symbol]:
                self.symbol_states[tick.symbol][exchange].update_from_tick(tick)
                
            # Store in recent ticks
            self.recent_ticks[tick.symbol][exchange].append(tick)
            
            # Cache latest price
            cache_key = f"price:{tick.symbol}:{exchange}"
            self.cache.put(cache_key, {
                'price': tick.price,
                'volume': tick.volume,
                'timestamp': tick.timestamp.value
            }, ttl=10)
            
            # Save to database if enabled
            if self.config.database.enabled:
                await asyncio.get_event_loop().run_in_executor(
                    None,
                    lambda: self.db.trade_dao.insert_trade(
                        ExecutedTrade(
                            exchange=exchange,
                            exchange_type=ExchangeType.CENTRALIZED,
                            symbol=tick.symbol,
                            price=tick.price,
                            volume=tick.volume,
                            side=tick.side,
                            timestamp=tick.timestamp,
                            trade_id=tick.trade_id
                        )
                    )
                )
                
            logger.debug(f"Processed tick: {exchange}:{tick.symbol} @ {tick.price}")
            
        except Exception as e:
            logger.error(f"Error processing tick data: {e}")
            raise

    async def _process_orderbook_data(self, orderbook: OrderBookData, exchange: str):
        """Process orderbook data."""
        try:
            # Update symbol state
            if orderbook.symbol in self.symbol_states and exchange in self.symbol_states[orderbook.symbol]:
                self.symbol_states[orderbook.symbol][exchange].update_from_orderbook(orderbook)
                
            # Calculate orderbook metrics
            depth = self._calculate_orderbook_depth(orderbook)
            imbalance = self._calculate_orderbook_imbalance(orderbook)
            mid_price = self._calculate_mid_price(orderbook)
            
            # Cache orderbook data
            cache_key = f"orderbook:{orderbook.symbol}:{exchange}"
            self.cache.put(cache_key, {
                'bids': [(level.price, level.volume) for level in orderbook.bids[:20]],
                'asks': [(level.price, level.volume) for level in orderbook.asks[:20]],
                'depth': depth,
                'imbalance': imbalance,
                'mid_price': mid_price,
                'timestamp': orderbook.timestamp.value
            }, ttl=5)
            
            logger.debug(f"Processed orderbook: {exchange}:{orderbook.symbol}")
            
        except Exception as e:
            logger.error(f"Error processing orderbook data: {e}")
            raise

    async def _process_candle_data(self, candle: CandlestickData, exchange: str):
        """Process candlestick data."""
        try:
            # Store in recent candles
            symbol_candles = self.recent_candles[candle.symbol][exchange]
            timeframe_candles = symbol_candles[candle.timeframe]
            
            # Remove old candles if needed
            if len(timeframe_candles) >= 1000:
                timeframe_candles = timeframe_candles[-500:]
                
            timeframe_candles.append(candle)
            symbol_candles[candle.timeframe] = timeframe_candles
            
            # Calculate basic indicators
            await self._calculate_basic_indicators(candle.symbol, candle.timeframe, exchange)
            
            # Save to database if enabled
            if self.config.database.enabled:
                await asyncio.get_event_loop().run_in_executor(
                    None,
                    lambda: self.db.candlestick_dao.insert_candlestick(candle)
                )
                
            logger.debug(f"Processed candle: {exchange}:{candle.symbol}:{candle.timeframe}")
            
        except Exception as e:
            logger.error(f"Error processing candle data: {e}")
            raise

    async def _process_trade_data(self, trade: ExecutedTrade, exchange: str):
        """Process executed trade data."""
        try:
            # Detect large orders and institutional trading
            trade_value = trade.volume * trade.price
            is_large = trade_value > self.config.trading.large_order_threshold
            is_institutional = trade_value > self.config.trading.institutional_order_threshold
            
            trade.is_large_order = is_large
            trade.is_institutional = is_institutional
            
            # Calculate market impact
            market_impact = await self._calculate_market_impact(trade, exchange)
            trade.market_impact = market_impact
            
            # Save to database if enabled
            if self.config.database.enabled:
                await asyncio.get_event_loop().run_in_executor(
                    None,
                    lambda: self.db.trade_dao.insert_trade(trade)
                )
                
            logger.debug(f"Processed trade: {exchange}:{trade.symbol} {trade.side} {trade.volume} @ {trade.price}")
            
        except Exception as e:
            logger.error(f"Error processing trade data: {e}")
            raise

    async def _process_signal_data(self, signal: TradingSignal, exchange: str):
        """Process trading signal data."""
        try:
            # Cache signal
            cache_key = f"signal:{signal.symbol}:{exchange}:{signal.strategy_name}"
            self.cache.put(cache_key, serialize_model(signal), ttl=300)
            
            # Save to database if enabled
            if self.config.database.enabled:
                await asyncio.get_event_loop().run_in_executor(
                    None,
                    lambda: self.db.signal_dao.insert_signal(signal)
                )
                
            logger.info(f"Processed signal: {exchange}:{signal.symbol} {signal.signal_type} from {signal.strategy_name}")
            
        except Exception as e:
            logger.error(f"Error processing signal data: {e}")
            raise

    def _calculate_orderbook_depth(self, orderbook: OrderBookData, levels: int = 10) -> float:
        """Calculate orderbook depth for given number of levels."""
        try:
            bid_volume = sum(level.volume for level in orderbook.bids[:levels])
            ask_volume = sum(level.volume for level in orderbook.asks[:levels])
            return (bid_volume + ask_volume) / 2
        except Exception:
            return 0.0

    def _calculate_orderbook_imbalance(self, orderbook: OrderBookData, levels: int = 5) -> float:
        """Calculate orderbook imbalance."""
        try:
            bid_volume = sum(level.volume for level in orderbook.bids[:levels])
            ask_volume = sum(level.volume for level in orderbook.asks[:levels])
            
            if bid_volume + ask_volume == 0:
                return 0.0
                
            return (bid_volume - ask_volume) / (bid_volume + ask_volume)
        except Exception:
            return 0.0

    def _calculate_mid_price(self, orderbook: OrderBookData) -> Optional[float]:
        """Calculate mid price from orderbook."""
        try:
            if not orderbook.bids or not orderbook.asks:
                return None
                
            best_bid = orderbook.bids[0].price
            best_ask = orderbook.asks[0].price
            return (best_bid + best_ask) / 2
        except Exception:
            return None

    async def _calculate_market_impact(self, trade: ExecutedTrade, exchange: str) -> float:
        """Calculate market impact of a trade."""
        try:
            # Get current orderbook
            cache_key = f"orderbook:{trade.symbol}:{exchange}"
            orderbook_data = self.cache.get(cache_key)
            
            if not orderbook_data:
                return 0.0
                
            # Simple impact calculation based on orderbook depth
            available_liquidity = sum(volume for _, volume in orderbook_data['bids'][:5])
            
            if available_liquidity == 0:
                return 0.0
                
            impact = min(1.0, trade.volume / available_liquidity)
            return impact
            
        except Exception:
            return 0.0

    async def _calculate_basic_indicators(self, symbol: str, timeframe: str, exchange: str):
        """Calculate basic technical indicators."""
        try:
            candles = self.recent_candles[symbol][exchange][timeframe]
            
            if len(candles) < 20:
                return
                
            # Extract closing prices
            closes = [candle.close for candle in candles]
            
            # Calculate simple moving averages
            sma_20 = calculate_moving_average(closes, 20)[-1] if len(closes) >= 20 else None
            sma_50 = calculate_moving_average(closes, 50)[-1] if len(closes) >= 50 else None
            ema_20 = calculate_exponential_moving_average(closes, 20)[-1] if len(closes) >= 20 else None
            
            # Calculate RSI
            rsi = self._calculate_rsi(closes, 14)
            
            # Calculate volatility
            volatility = self._calculate_volatility(closes, 20)
            
            # Store indicators
            indicators = TechnicalIndicators(
                symbol=symbol,
                timeframe=timeframe,
                exchange=exchange,
                timestamp=create_timestamp(),
                sma_20=sma_20,
                sma_50=sma_50,
                ema_20=ema_20,
                rsi=rsi,
                volatility=volatility
            )
            
            # Cache indicators
            cache_key = f"indicators:{symbol}:{timeframe}:{exchange}"
            self.cache.put(cache_key, serialize_model(indicators), ttl=60)
            
        except Exception as e:
            logger.error(f"Error calculating indicators for {symbol}:{timeframe}: {e}")

    async def _calculate_advanced_metrics(self):
        """Calculate advanced metrics in background."""
        while self.running:
            try:
                # Calculate VWAP for each symbol and exchange
                for symbol, exchange_data in self.recent_ticks.items():
                    for exchange, ticks in exchange_data.items():
                        if ticks:
                            vwap = self._calculate_vwap(list(ticks)[-100:])  # Last 100 ticks
                            if vwap and symbol in self.symbol_states and exchange in self.symbol_states[symbol]:
                                self.symbol_states[symbol][exchange].vwap_1h = vwap
                
                # Calculate correlation between major symbols
                await self._calculate_correlations()
                
                await asyncio.sleep(300)  # Run every 5 minutes
                
            except Exception as e:
                logger.error(f"Error calculating advanced metrics: {e}")
                await asyncio.sleep(60)

    def _calculate_vwap(self, ticks: List[TickData]) -> Optional[float]:
        """Calculate Volume Weighted Average Price."""
        try:
            total_value = sum(tick.price * tick.volume for tick in ticks)
            total_volume = sum(tick.volume for tick in ticks)
            
            if total_volume == 0:
                return None
                
            return total_value / total_volume
        except Exception:
            return None

    async def _calculate_correlations(self):
        """Calculate correlation between major symbols."""
        try:
            major_symbols = ['BTC/USDT', 'ETH/USDT', 'BNB/USDT', 'XRP/USDT', 'ADA/USDT']
            price_data = {}
            
            # Collect recent prices
            for symbol in major_symbols:
                if symbol in self.symbol_states:
                    # Get the most recent price from any exchange
                    for exchange, state in self.symbol_states[symbol].items():
                        if state.last_price:
                            if symbol not in price_data:
                                price_data[symbol] = []
                            price_data[symbol].append(state.last_price)
                            break
            
            # Calculate correlations (simplified)
            if len(price_data) >= 2:
                # This would be implemented with proper correlation calculation
                # For now, we just log that we're tracking this
                logger.debug("Tracking correlations between major symbols")
                
        except Exception as e:
            logger.error(f"Error calculating correlations: {e}")

    def _calculate_rsi(self, prices: List[float], period: int = 14) -> Optional[float]:
        """Calculate RSI indicator."""
        try:
            if len(prices) < period + 1:
                return None
                
            gains = []
            losses = []
            
            for i in range(1, len(prices)):
                change = prices[i] - prices[i-1]
                if change > 0:
                    gains.append(change)
                    losses.append(0)
                else:
                    gains.append(0)
                    losses.append(abs(change))
                    
            avg_gain = sum(gains[-period:]) / period
            avg_loss = sum(losses[-period:]) / period
            
            if avg_loss == 0:
                return 100.0
                
            rs = avg_gain / avg_loss
            rsi = 100 - (100 / (1 + rs))
            return rsi
            
        except Exception:
            return None

    def _calculate_volatility(self, prices: List[float], period: int = 20) -> Optional[float]:
        """Calculate volatility as standard deviation of returns."""
        try:
            if len(prices) < period + 1:
                return None
                
            returns = []
            for i in range(1, len(prices)):
                returns.append((prices[i] - prices[i-1]) / prices[i-1])
                
            if not returns:
                return None
                
            return calculate_standard_deviation(returns[-period:])
            
        except Exception:
            return None

    async def _monitor_data_quality(self):
        """Monitor data quality and log metrics."""
        while self.running:
            try:
                for symbol, exchange_metrics in self.data_quality.items():
                    for exchange, metrics in exchange_metrics.items():
                        quality_score = metrics.get_quality_score()
                        
                        if quality_score < 70:
                            logger.warning(
                                f"Low data quality for {exchange}:{symbol}: "
                                f"{quality_score:.1f}/100, "
                                f"errors: {metrics.consecutive_errors}"
                            )
                        
                        # Log metrics every 5 minutes
                        if time.time() - metrics.last_updated > 300:
                            logger.info(
                                f"Data quality {exchange}:{symbol}: "
                                f"Score={quality_score:.1f}, "
                                f"Valid={metrics.valid_messages}/{metrics.total_messages}, "
                                f"Latency={metrics.average_latency:.3f}s"
                            )
                            metrics.last_updated = time.time()
                
                await asyncio.sleep(60)
                
            except Exception as e:
                logger.error(f"Error in data quality monitoring: {e}")
                await asyncio.sleep(30)

    async def _cleanup_old_data(self):
        """Cleanup old data from memory."""
        while self.running:
            try:
                current_time = time.time()
                
                # Cleanup old ticks (older than 1 hour)
                for symbol, exchange_ticks in self.recent_ticks.items():
                    for exchange, ticks in exchange_ticks.items():
                        self.recent_ticks[symbol][exchange] = deque(
                            [t for t in ticks if current_time - t.timestamp.value < 3600],
                            maxlen=1000
                        )
                
                # Cleanup old candles (keep only last 500 per timeframe)
                for symbol, exchange_candles in self.recent_candles.items():
                    for exchange, timeframes in exchange_candles.items():
                        for timeframe, candles in timeframes.items():
                            if len(candles) > 500:
                                self.recent_candles[symbol][exchange][timeframe] = candles[-500:]
                
                # Cleanup cache
                self.cache.cleanup_expired()
                
                await asyncio.sleep(300)  # Run every 5 minutes
                
            except Exception as e:
                logger.error(f"Error in data cleanup: {e}")
                await asyncio.sleep(60)

    def get_symbol_state(self, symbol: str, exchange: str) -> Optional[SymbolDataState]:
        """Get current state for a symbol on a specific exchange."""
        return self.symbol_states.get(symbol, {}).get(exchange)

    def get_consolidated_symbol_state(self, symbol: str) -> Optional[SymbolDataState]:
        """Get consolidated state across all exchanges for a symbol."""
        exchange_states = self.symbol_states.get(symbol, {})
        if not exchange_states:
            return None
            
        # Create a consolidated state
        consolidated = SymbolDataState(symbol=symbol, exchange="consolidated")
        
        # Calculate weighted average price based on volume
        total_volume = 0
        price_sum = 0
        
        for exchange, state in exchange_states.items():
            if state.last_price and state.last_volume:
                price_sum += state.last_price * state.last_volume
                total_volume += state.last_volume
                
        if total_volume > 0:
            consolidated.last_price = price_sum / total_volume
            
        return consolidated

    def get_recent_ticks(self, symbol: str, exchange: str, limit: int = 100) -> List[TickData]:
        """Get recent ticks for a symbol on a specific exchange."""
        ticks = list(self.recent_ticks.get(symbol, {}).get(exchange, deque()))
        return ticks[-limit:] if ticks else []

    def get_recent_candles(self, symbol: str, exchange: str, timeframe: str, limit: int = 100) -> List[CandlestickData]:
        """Get recent candles for a symbol, exchange and timeframe."""
        candles = self.recent_candles.get(symbol, {}).get(exchange, {}).get(timeframe, [])
        return candles[-limit:] if candles else []

    def get_data_quality(self, symbol: str, exchange: str) -> Optional[DataQualityMetrics]:
        """Get data quality metrics for a symbol on a specific exchange."""
        return self.data_quality.get(symbol, {}).get(exchange)

    async def get_historical_data(
        self, 
        symbol: str, 
        timeframe: str, 
        exchange: str,
        start_time: Optional[float] = None, 
        end_time: Optional[float] = None, 
        limit: int = 500
    ) -> List[CandlestickData]:
        """Get historical data from database."""
        try:
            if not self.config.database.enabled:
                return []
                
            # Try to get from cache first
            cache_key = f"history:{symbol}:{timeframe}:{exchange}:{start_time}:{end_time}:{limit}"
            cached_data = self.cache.get(cache_key)
            
            if cached_data:
                return cached_data
                
            # Get from database
            candles = await asyncio.get_event_loop().run_in_executor(
                None,
                lambda: self.db.candlestick_dao.get_candlesticks(
                    exchange, symbol, timeframe, start_time, end_time, limit
                )
            )
            
            # Convert to CandlestickData objects
            result = []
            for candle_data in candles:
                candle = CandlestickData(
                    symbol=symbol,
                    exchange=exchange,
                    timeframe=timeframe,
                    open=candle_data['open_price'],
                    high=candle_data['high_price'],
                    low=candle_data['low_price'],
                    close=candle_data['close_price'],
                    volume=candle_data['volume'],
                    timestamp=create_timestamp(candle_data['timestamp'])
                )
                result.append(candle)
                
            # Cache for 5 minutes
            self.cache.put(cache_key, result, ttl=300)
            return result
            
        except Exception as e:
            logger.error(f"Error getting historical data for {exchange}:{symbol}:{timeframe}: {e}")
            return []

    def get_performance_metrics(self) -> Dict[str, Any]:
        """Get performance metrics."""
        return self.performance_monitor.get_metrics()

    async def shutdown(self):
        """Shutdown data manager."""
        logger.info("Shutting down Data Manager...")
        self.running = False
        
        # Cancel background tasks
        for task in self.background_tasks:
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass
                
        # Clear all data
        with self._lock:
            self.symbol_states.clear()
            self.data_quality.clear()
            self.recent_ticks.clear()
            self.recent_candles.clear()
            self.cache.clear()
            
        logger.info("Data Manager shut down successfully")


# ---------------------------
# Global Data Manager
# ---------------------------

# Global data manager instance
_data_manager = None

async def get_data_manager() -> DataManager:
    """Get the global data manager instance."""
    global _data_manager
    if _data_manager is None:
        _data_manager = DataManager()
        await _data_manager.initialize()
    return _data_manager

async def shutdown_data_manager():
    """Shutdown the global data manager."""
    global _data_manager
    if _data_manager:
        await _data_manager.shutdown()
        _data_manager = None


# Example usage
if __name__ == "__main__":
    async def example_usage():
        """Example usage of the data manager."""
        try:
            # Get data manager
            manager = await get_data_manager()

            # Get symbol state
            btc_state = manager.get_symbol_state('BTC/USDT', 'binance')
            if btc_state:
                print(f"BTC/USDT State: Price={btc_state.last_price}, Volume={btc_state.last_volume}")

            # Get consolidated state
            consolidated_btc = manager.get_consolidated_symbol_state('BTC/USDT')
            if consolidated_btc:
                print(f"Consolidated BTC/USDT Price: {consolidated_btc.last_price}")

            # Get data quality
            btc_quality = manager.get_data_quality('BTC/USDT', 'binance')
            if btc_quality:
                print(f"BTC/USDT Quality: {btc_quality.get_quality_score():.1f}/100")

            # Get performance metrics
            metrics = manager.get_performance_metrics()
            print(f"Performance metrics: {json.dumps(metrics, indent=2, default=str)}")

            # Keep running for a while
            await asyncio.sleep(5)
            
        except Exception as e:
            logger.error(f"Example usage error: {e}")
        finally:
            await shutdown_data_manager()

    # Run example
    asyncio.run(example_usage())
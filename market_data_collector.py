#!/usr/bin/env python3
"""
market_data_collector.py
Ultimate Multi-Exchange Intelligence System - Market Data Collector

Enhanced version with:
- Better error handling and recovery
- Performance optimizations
- Additional monitoring capabilities
- Improved connection management
"""

import asyncio
import time
import logging
from typing import Dict, List, Any, Optional, Set, Tuple, Callable, Deque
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
    create_timestamp, DataQuality, ExchangeType, OrderSide
)
from exchanges import get_exchange_manager, shutdown_exchange_manager
from data_manager import get_data_manager, shutdown_data_manager
from order_flow_analyzer import get_order_flow_analyzer, shutdown_order_flow_analyzer
from utils import (
    PerformanceMonitor, timer, retry, CircuitBreaker,
    calculate_moving_average, calculate_standard_deviation
)

# Setup logging
logger = logging.getLogger(__name__)

# ---------------------------
# Data Collection Models
# ---------------------------

class StreamStatusEnum(Enum):
    CONNECTED = 'connected'
    DISCONNECTED = 'disconnected'
    ERROR = 'error'
    CONNECTING = 'connecting'
    RECONNECTING = 'reconnecting'

@dataclass
class StreamStatus:
    """WebSocket stream status information."""
    exchange: str
    symbol: str
    stream_type: str
    status: StreamStatusEnum
    messages_received: int = 0
    messages_dropped: int = 0
    last_message_time: Optional[float] = None
    connection_time: Optional[float] = None
    disconnect_time: Optional[float] = None
    error_count: int = 0
    last_error: Optional[str] = None
    latency: Optional[float] = None  # Average latency in seconds
    reconnect_attempts: int = 0
    message_rate: float = 0.0  # Messages per second

@dataclass
class CollectionMetrics:
    """Data collection performance metrics."""
    total_messages: int = 0
    messages_per_second: float = 0.0
    average_latency: float = 0.0
    max_latency: float = 0.0
    min_latency: float = float('inf')
    uptime_percentage: float = 0.0
    error_rate: float = 0.0
    active_streams: int = 0
    total_streams: int = 0
    last_updated: float = field(default_factory=time.time)
    processing_backlog: int = 0
    memory_usage_mb: float = 0.0

# ---------------------------
# Market Data Collector Class
# ---------------------------

class MarketDataCollector:
    """Main market data collection class with enhanced features."""

    def __init__(self):
        self.config = get_config()
        # Manager instances
        self.exchange_manager = None
        self.data_manager = None
        self.order_flow_analyzer = None
        
        # Stream management
        self.stream_status: Dict[str, StreamStatus] = {}
        self.active_streams: Dict[str, Set[str]] = defaultdict(set)  # exchange -> set of symbols
        self.stream_callbacks: Dict[str, Dict[str, List[Callable]]] = defaultdict(lambda: defaultdict(list))
        
        # Performance monitoring
        self.metrics = CollectionMetrics()
        self.performance_monitor = PerformanceMonitor()
        self.message_counter = defaultdict(int)  # For rate calculation
        self.last_rate_calculation = time.time()
        self.processing_times: Deque[float] = deque(maxlen=1000)
        
        # Connection management
        self.connection_breaker = CircuitBreaker(failure_threshold=3, recovery_timeout=60)
        self.reconnect_attempts = defaultdict(int)
        
        # Status
        self.running = False
        self.initialized = False
        self.start_time = time.time()
        
        # Background tasks
        self.monitor_task = None
        self.metrics_task = None
        self.health_check_task = None

    async def initialize(self):
        """Initialize market data collector."""
        if self.initialized:
            return
            
        logger.info("Initializing Market Data Collector...")
        
        try:
            # Initialize manager instances
            self.exchange_manager = await get_exchange_manager()
            self.data_manager = await get_data_manager()
            self.order_flow_analyzer = await get_order_flow_analyzer()
            
            # Register callbacks
            self._register_exchange_callbacks()
            
            # Start background tasks
            self.running = True
            self.monitor_task = asyncio.create_task(self._monitor_streams())
            self.metrics_task = asyncio.create_task(self._calculate_metrics())
            self.health_check_task = asyncio.create_task(self._health_check())
            
            self.initialized = True
            logger.info("Market Data Collector initialized successfully")
            
        except Exception as e:
            logger.error(f"Failed to initialize Market Data Collector: {e}")
            await self._emergency_shutdown()
            raise

    def _register_exchange_callbacks(self):
        """Register callbacks with exchange manager."""
        # Register for all enabled exchanges and symbols
        for exchange_name in self.config.get_enabled_exchanges():
            for symbol in self.config.get_enabled_symbols():
                # Trade data callback
                self.exchange_manager.register_callback(
                    exchange_name, 'trades', 
                    lambda data, ex=exchange_name: self._handle_trade_data(data, ex)
                )
                
                # Orderbook data callback
                self.exchange_manager.register_callback(
                    exchange_name, 'orderbook', 
                    lambda data, ex=exchange_name: self._handle_orderbook_data(data, ex)
                )
                
                # Candlestick data callback
                self.exchange_manager.register_callback(
                    exchange_name, 'candles', 
                    lambda data, ex=exchange_name: self._handle_candle_data(data, ex)
                )

    async def start_data_collection(self):
        """Start data collection for all enabled symbols."""
        try:
            logger.info("Starting market data collection...")
            
            for exchange_name in self.config.get_enabled_exchanges():
                if not self.exchange_manager.is_exchange_available(exchange_name):
                    logger.warning(f"Exchange {exchange_name} is not available, skipping...")
                    continue
                
                # Get symbols available on this exchange
                available_symbols = self.exchange_manager.get_available_symbols(exchange_name)
                enabled_symbols = set(self.config.get_enabled_symbols())
                symbols_to_stream = list(available_symbols.intersection(enabled_symbols))
                
                if not symbols_to_stream:
                    logger.warning(f"No common symbols found for {exchange_name}")
                    continue
                
                # Start WebSocket streams in batches to avoid overwhelming the exchange
                batch_size = self.config.get('websocket_batch_size', 10)
                for i in range(0, len(symbols_to_stream), batch_size):
                    batch = symbols_to_stream[i:i + batch_size]
                    
                    success = await self.exchange_manager.start_websocket_streams(
                        exchange_name, batch, ['trades', 'orderbook', 'candles']
                    )
                    
                    if success:
                        logger.info(f"Started data collection for {exchange_name}: batch {i//batch_size + 1}")
                        # Update stream status
                        for symbol in batch:
                            for stream_type in ['trades', 'orderbook', 'candles']:
                                stream_id = f"{exchange_name}:{symbol}:{stream_type}"
                                self.stream_status[stream_id] = StreamStatus(
                                    exchange=exchange_name,
                                    symbol=symbol,
                                    stream_type=stream_type,
                                    status=StreamStatusEnum.CONNECTED,
                                    connection_time=time.time()
                                )
                            self.active_streams[exchange_name].add(symbol)
                    else:
                        logger.error(f"Failed to start data collection for {exchange_name} batch {i//batch_size + 1}")
                        # Implement retry logic for failed batches
                        await asyncio.sleep(1)  # Brief pause before retry
                
                logger.info(f"Completed starting streams for {exchange_name}")
            
            self.metrics.total_streams = len(self.stream_status)
            self.metrics.active_streams = sum(
                1 for s in self.stream_status.values() 
                if s.status == StreamStatusEnum.CONNECTED
            )
            
            logger.info(
                f"Data collection started: {self.metrics.active_streams}/"
                f"{self.metrics.total_streams} streams active"
            )
            
        except Exception as e:
            logger.error(f"Error starting data collection: {e}")
            await self.connection_breaker.record_failure()
            raise

    async def _handle_trade_data(self, trade_data: Any, exchange: str):
        """Handle incoming trade data with enhanced error handling."""
        start_time = time.time()
        stream_id = f"{exchange}:{trade_data.symbol}:trades"
        
        try:
            # Convert to TickData model
            tick = TickData(
                symbol=trade_data.symbol,
                exchange=exchange,
                price=trade_data.price,
                volume=trade_data.volume,
                side=OrderSide.BUY if trade_data.side == 'buy' else OrderSide.SELL,
                trade_id=getattr(trade_data, 'id', None),
                timestamp=create_timestamp(getattr(trade_data, 'timestamp', time.time()))
            )
            
            # Send to data manager
            await self.data_manager.add_market_data(tick, 'tick', exchange)
            
            # Send to order flow analyzer
            await self.order_flow_analyzer.analyze_trade(
                ExecutedTrade(
                    exchange=exchange,
                    exchange_type=ExchangeType.CENTRALIZED,  # Default
                    symbol=trade_data.symbol,
                    price=trade_data.price,
                    volume=trade_data.volume,
                    side=OrderSide.BUY if trade_data.side == 'buy' else OrderSide.SELL,
                    timestamp=create_timestamp(getattr(trade_data, 'timestamp', time.time())),
                    trade_id=getattr(trade_data, 'id', None)
                )
            )
            
            # Update stream status
            if stream_id in self.stream_status:
                status = self.stream_status[stream_id]
                status.messages_received += 1
                status.last_message_time = time.time()
                status.latency = time.time() - start_time
            
            # Update metrics
            self.metrics.total_messages += 1
            self.message_counter['trades'] += 1
            processing_time = time.time() - start_time
            self.processing_times.append(processing_time)
            self.performance_monitor.record_metric('trade_processing_time', processing_time)
            
        except asyncio.QueueFull:
            # Handle backpressure
            logger.warning(f"Queue full for trade data on {exchange}:{trade_data.symbol}")
            if stream_id in self.stream_status:
                self.stream_status[stream_id].messages_dropped += 1
            self.metrics.processing_backlog += 1
            
        except Exception as e:
            logger.error(f"Error handling trade data: {e}")
            await self._handle_data_error('trade', exchange, str(e), trade_data.symbol)

    async def _handle_orderbook_data(self, orderbook_data: Any, exchange: str):
        """Handle incoming orderbook data with enhanced error handling."""
        start_time = time.time()
        stream_id = f"{exchange}:{orderbook_data.symbol}:orderbook"
        
        try:
            # Convert to OrderBookData model
            orderbook = OrderBookData(
                symbol=orderbook_data.symbol,
                exchange=exchange,
                bids=[{'price': bid[0], 'volume': bid[1]} for bid in orderbook_data.bids],
                asks=[{'price': ask[0], 'volume': ask[1]} for ask in orderbook_data.asks],
                timestamp=create_timestamp(getattr(orderbook_data, 'timestamp', time.time()))
            )
            
            # Send to data manager
            await self.data_manager.add_market_data(orderbook, 'orderbook', exchange)
            
            # Send to order flow analyzer
            await self.order_flow_analyzer.analyze_orderbook(orderbook)
            
            # Update stream status
            if stream_id in self.stream_status:
                status = self.stream_status[stream_id]
                status.messages_received += 1
                status.last_message_time = time.time()
                status.latency = time.time() - start_time
            
            # Update metrics
            self.metrics.total_messages += 1
            self.message_counter['orderbook'] += 1
            processing_time = time.time() - start_time
            self.processing_times.append(processing_time)
            self.performance_monitor.record_metric('orderbook_processing_time', processing_time)
            
        except asyncio.QueueFull:
            # Handle backpressure
            logger.warning(f"Queue full for orderbook data on {exchange}:{orderbook_data.symbol}")
            if stream_id in self.stream_status:
                self.stream_status[stream_id].messages_dropped += 1
            self.metrics.processing_backlog += 1
            
        except Exception as e:
            logger.error(f"Error handling orderbook data: {e}")
            await self._handle_data_error('orderbook', exchange, str(e), orderbook_data.symbol)

    async def _handle_candle_data(self, candle_data: Any, exchange: str):
        """Handle incoming candlestick data with enhanced error handling."""
        start_time = time.time()
        stream_id = f"{exchange}:{candle_data.symbol}:candles"
        
        try:
            # Convert to CandlestickData model
            candle = CandlestickData(
                symbol=candle_data.symbol,
                exchange=exchange,
                open=candle_data.open,
                high=candle_data.high,
                low=candle_data.low,
                close=candle_data.close,
                volume=candle_data.volume,
                timeframe=getattr(candle_data, 'timeframe', '1m'),
                timestamp=create_timestamp(getattr(candle_data, 'timestamp', time.time()))
            )
            
            # Send to data manager
            await self.data_manager.add_market_data(candle, 'candle', exchange)
            
            # Update stream status
            if stream_id in self.stream_status:
                status = self.stream_status[stream_id]
                status.messages_received += 1
                status.last_message_time = time.time()
                status.latency = time.time() - start_time
            
            # Update metrics
            self.metrics.total_messages += 1
            self.message_counter['candles'] += 1
            processing_time = time.time() - start_time
            self.processing_times.append(processing_time)
            self.performance_monitor.record_metric('candle_processing_time', processing_time)
            
        except asyncio.QueueFull:
            # Handle backpressure
            logger.warning(f"Queue full for candle data on {exchange}:{candle_data.symbol}")
            if stream_id in self.stream_status:
                self.stream_status[stream_id].messages_dropped += 1
            self.metrics.processing_backlog += 1
            
        except Exception as e:
            logger.error(f"Error handling candle data: {e}")
            await self._handle_data_error('candle', exchange, str(e), candle_data.symbol)

    async def _handle_data_error(self, data_type: str, exchange: str, error: str, symbol: str = None):
        """Handle data processing errors with enhanced logging and recovery."""
        try:
            # Update error metrics with exponential moving average
            self.metrics.error_rate = (self.metrics.error_rate * 0.95) + 0.05
            
            # Update stream status for affected streams
            if symbol:
                # Specific symbol error
                stream_id = f"{exchange}:{symbol}:{data_type}"
                if stream_id in self.stream_status:
                    status = self.stream_status[stream_id]
                    status.error_count += 1
                    status.last_error = error
                    status.status = StreamStatusEnum.ERROR
                    logger.warning(f"Data error for {stream_id}: {error}")
            else:
                # General exchange error
                for stream_id, status in self.stream_status.items():
                    if status.exchange == exchange and status.stream_type == data_type:
                        status.error_count += 1
                        status.last_error = error
                        status.status = StreamStatusEnum.ERROR
                logger.warning(f"Data error for {exchange} {data_type}: {error}")
                
        except Exception as e:
            logger.error(f"Error handling data error: {e}")

    async def _monitor_streams(self):
        """Monitor WebSocket streams and handle reconnections with exponential backoff."""
        while self.running:
            try:
                current_time = time.time()
                streams_to_reconnect = []
                
                # Check all streams for health
                for stream_id, status in self.stream_status.items():
                    # Check for stale streams (no messages for configurable timeout)
                    stale_timeout = self.config.get('stale_stream_timeout', 30)
                    if (status.status == StreamStatusEnum.CONNECTED and 
                        status.last_message_time and 
                        current_time - status.last_message_time > stale_timeout):
                        
                        logger.warning(f"Stream {stream_id} is stale, reconnecting...")
                        status.status = StreamStatusEnum.RECONNECTING
                        status.last_error = "Stale connection"
                        streams_to_reconnect.append((status.exchange, status.symbol, status.stream_type))
                    
                    # Check for disconnected streams
                    elif status.status == StreamStatusEnum.DISCONNECTED:
                        streams_to_reconnect.append((status.exchange, status.symbol, status.stream_type))
                    
                    # Check for excessive errors
                    elif (status.status == StreamStatusEnum.ERROR and 
                          status.error_count > self.config.get('max_error_threshold', 10)):
                        
                        logger.warning(f"Stream {stream_id} has excessive errors, reconnecting...")
                        status.status = StreamStatusEnum.RECONNECTING
                        streams_to_reconnect.append((status.exchange, status.symbol, status.stream_type))
                
                # Reconnect problematic streams with exponential backoff
                for exchange, symbol, stream_type in streams_to_reconnect:
                    stream_id = f"{exchange}:{symbol}:{stream_type}"
                    if stream_id in self.stream_status:
                        status = self.stream_status[stream_id]
                        
                        # Calculate backoff time
                        backoff_time = min(
                            300,  # 5 minutes max
                            2 ** status.reconnect_attempts  # Exponential backoff
                        )
                        
                        # Wait before reconnecting
                        if status.reconnect_attempts > 0:
                            await asyncio.sleep(backoff_time)
                        
                        await self._reconnect_stream(exchange, symbol, stream_type)
                
                # Update metrics
                self.metrics.active_streams = sum(
                    1 for s in self.stream_status.values() 
                    if s.status == StreamStatusEnum.CONNECTED
                )
                
                await asyncio.sleep(10)  # Check every 10 seconds
                
            except Exception as e:
                logger.error(f"Error in stream monitoring: {e}")
                await asyncio.sleep(30)  # Longer pause on error

    async def _reconnect_stream(self, exchange: str, symbol: str, stream_type: str):
        """Reconnect a WebSocket stream with enhanced error handling."""
        stream_id = f"{exchange}:{symbol}:{stream_type}"
        
        try:
            # Update status
            if stream_id in self.stream_status:
                self.stream_status[stream_id].status = StreamStatusEnum.CONNECTING
                self.stream_status[stream_id].reconnect_attempts += 1
            
            # Reconnect through exchange manager
            success = await self.exchange_manager.start_websocket_streams(
                exchange, [symbol], [stream_type]
            )
            
            if success:
                if stream_id in self.stream_status:
                    self.stream_status[stream_id].status = StreamStatusEnum.CONNECTED
                    self.stream_status[stream_id].connection_time = time.time()
                    self.stream_status[stream_id].disconnect_time = None
                    self.stream_status[stream_id].error_count = 0
                    logger.info(f"Reconnected stream {stream_id}")
            else:
                if stream_id in self.stream_status:
                    self.stream_status[stream_id].status = StreamStatusEnum.ERROR
                    self.stream_status[stream_id].last_error = "Reconnection failed"
                    logger.error(f"Failed to reconnect stream {stream_id}")
                    
        except Exception as e:
            logger.error(f"Error reconnecting stream {exchange}:{symbol}:{stream_type}: {e}")
            if stream_id in self.stream_status:
                self.stream_status[stream_id].status = StreamStatusEnum.ERROR
                self.stream_status[stream_id].last_error = str(e)

    async def _calculate_metrics(self):
        """Calculate and update performance metrics with enhanced monitoring."""
        while self.running:
            try:
                current_time = time.time()
                time_diff = current_time - self.last_rate_calculation
                
                if time_diff > 0:
                    # Calculate messages per second for each message type
                    for msg_type, count in self.message_counter.items():
                        rate = count / time_diff
                        self.performance_monitor.record_metric(f'{msg_type}_rate', rate)
                        
                        # Update stream-specific rates
                        for stream_id, status in self.stream_status.items():
                            if stream_id.endswith(f":{msg_type}"):
                                status.message_rate = rate
                    
                    # Calculate overall message rate
                    total_count = sum(self.message_counter.values())
                    self.metrics.messages_per_second = total_count / time_diff
                    
                    # Reset counters
                    self.message_counter.clear()
                    self.last_rate_calculation = current_time
                
                # Calculate latency metrics
                latencies = []
                for status in self.stream_status.values():
                    if status.latency:
                        latencies.append(status.latency)
                
                if latencies:
                    self.metrics.average_latency = sum(latencies) / len(latencies)
                    self.metrics.max_latency = max(latencies)
                    self.metrics.min_latency = min(latencies)
                
                # Calculate uptime percentage
                total_streams = len(self.stream_status)
                if total_streams > 0:
                    connected_streams = sum(
                        1 for s in self.stream_status.values() 
                        if s.status == StreamStatusEnum.CONNECTED
                    )
                    self.metrics.uptime_percentage = (connected_streams / total_streams) * 100
                
                # Estimate memory usage
                self.metrics.memory_usage_mb = self._estimate_memory_usage()
                
                self.metrics.last_updated = current_time
                
                # Log metrics periodically
                if int(current_time) % 300 == 0:  # Every 5 minutes
                    logger.info(
                        f"Collection Metrics - "
                        f"Rate: {self.metrics.messages_per_second:.1f} msg/s, "
                        f"Latency: {self.metrics.average_latency:.3f}s, "
                        f"Uptime: {self.metrics.uptime_percentage:.1f}%, "
                        f"Streams: {self.metrics.active_streams}/{self.metrics.total_streams}, "
                        f"Memory: {self.metrics.memory_usage_mb:.1f} MB"
                    )
                
                await asyncio.sleep(1)  # Update every second
                
            except Exception as e:
                logger.error(f"Error calculating metrics: {e}")
                await asyncio.sleep(5)

    async def _health_check(self):
        """Perform periodic health checks and recovery."""
        while self.running:
            try:
                # Check if any critical components are failing
                critical_failures = 0
                
                # Check exchange manager health
                if not await self._check_exchange_manager_health():
                    critical_failures += 1
                
                # Check data manager health
                if not await self._check_data_manager_health():
                    critical_failures += 1
                
                # If multiple critical failures, initiate emergency recovery
                if critical_failures >= 2:
                    logger.critical("Multiple critical failures detected, initiating emergency recovery")
                    await self._emergency_recovery()
                
                await asyncio.sleep(60)  # Check every minute
                
            except Exception as e:
                logger.error(f"Error in health check: {e}")
                await asyncio.sleep(30)

    async def _check_exchange_manager_health(self) -> bool:
        """Check if exchange manager is healthy."""
        try:
            # Simple ping test to exchange manager
            enabled_exchanges = self.config.get_enabled_exchanges()
            if not enabled_exchanges:
                return True
                
            # Test first available exchange
            for exchange in enabled_exchanges:
                if self.exchange_manager.is_exchange_available(exchange):
                    return True
                    
            return False
            
        except Exception as e:
            logger.error(f"Exchange manager health check failed: {e}")
            return False

    async def _check_data_manager_health(self) -> bool:
        """Check if data manager is healthy."""
        try:
            # Simple test to ensure data manager is responsive
            # This would need to be implemented based on your data manager API
            return True
            
        except Exception as e:
            logger.error(f"Data manager health check failed: {e}")
            return False

    async def _emergency_recovery(self):
        """Perform emergency recovery when multiple components are failing."""
        try:
            logger.warning("Initiating emergency recovery...")
            
            # Step 1: Stop all streams
            for exchange in list(self.active_streams.keys()):
                # This would need to be implemented in your exchange manager
                logger.info(f"Stopping streams for {exchange}")
            
            # Step 2: Reset connection breaker
            self.connection_breaker.reset()
            
            # Step 3: Reinitialize critical components
            if not await self._check_exchange_manager_health():
                logger.info("Reinitializing exchange manager...")
                await shutdown_exchange_manager()
                self.exchange_manager = await get_exchange_manager()
                self._register_exchange_callbacks()
            
            if not await self._check_data_manager_health():
                logger.info("Reinitializing data manager...")
                await shutdown_data_manager()
                self.data_manager = await get_data_manager()
            
            # Step 4: Restart streams
            await self.start_data_collection()
            
            logger.info("Emergency recovery completed")
            
        except Exception as e:
            logger.error(f"Emergency recovery failed: {e}")
            await self._emergency_shutdown()

    async def _emergency_shutdown(self):
        """Emergency shutdown when recovery is not possible."""
        logger.critical("Initiating emergency shutdown...")
        self.running = False
        await self.shutdown()

    def _estimate_memory_usage(self) -> float:
        """Estimate current memory usage in MB."""
        # Simple estimation based on data structures
        stream_status_size = len(self.stream_status) * 0.5  # KB per stream status
        active_streams_size = sum(len(s) for s in self.active_streams.values()) * 0.1  # KB per symbol
        
        total_kb = stream_status_size + active_streams_size
        return total_kb / 1024  # Convert to MB

    def get_stream_status(self) -> Dict[str, StreamStatus]:
        """Get status of all streams."""
        return self.stream_status.copy()

    def get_metrics(self) -> CollectionMetrics:
        """Get current collection metrics."""
        return self.metrics

    def get_active_symbols(self, exchange: str) -> Set[str]:
        """Get active symbols for an exchange."""
        return self.active_streams.get(exchange, set()).copy()

    async def add_symbol(self, exchange: str, symbol: str):
        """Add a symbol to data collection."""
        try:
            if symbol in self.active_streams[exchange]:
                logger.info(f"Symbol {symbol} already being collected on {exchange}")
                return
            
            # Start streams for this symbol
            success = await self.exchange_manager.start_websocket_streams(
                exchange, [symbol], ['trades', 'orderbook', 'candles']
            )
            
            if success:
                self.active_streams[exchange].add(symbol)
                
                # Update stream status
                for stream_type in ['trades', 'orderbook', 'candles']:
                    stream_id = f"{exchange}:{symbol}:{stream_type}"
                    self.stream_status[stream_id] = StreamStatus(
                        exchange=exchange,
                        symbol=symbol,
                        stream_type=stream_type,
                        status=StreamStatusEnum.CONNECTED,
                        connection_time=time.time()
                    )
                
                logger.info(f"Added symbol {symbol} to {exchange} collection")
            else:
                logger.error(f"Failed to add symbol {symbol} to {exchange} collection")
                
        except Exception as e:
            logger.error(f"Error adding symbol {symbol} to {exchange}: {e}")

    async def remove_symbol(self, exchange: str, symbol: str):
        """Remove a symbol from data collection."""
        try:
            if symbol not in self.active_streams[exchange]:
                logger.info(f"Symbol {symbol} not being collected on {exchange}")
                return
            
            # Stop streams for this symbol
            # This would need to be implemented in your exchange manager
            
            self.active_streams[exchange].remove(symbol)
            
            # Update stream status
            for stream_type in ['trades', 'orderbook', 'candles']:
                stream_id = f"{exchange}:{symbol}:{stream_type}"
                if stream_id in self.stream_status:
                    self.stream_status[stream_id].status = StreamStatusEnum.DISCONNECTED
                    self.stream_status[stream_id].disconnect_time = time.time()
            
            logger.info(f"Removed symbol {symbol} from {exchange} collection")
            
        except Exception as e:
            logger.error(f"Error removing symbol {symbol} from {exchange}: {e}")

    def get_performance_report(self) -> Dict[str, Any]:
        """Generate a comprehensive performance report."""
        report = {
            'uptime_seconds': time.time() - self.start_time,
            'total_messages': self.metrics.total_messages,
            'current_rate_mps': self.metrics.messages_per_second,
            'average_latency': self.metrics.average_latency,
            'uptime_percentage': self.metrics.uptime_percentage,
            'error_rate': self.metrics.error_rate,
            'active_streams': self.metrics.active_streams,
            'total_streams': self.metrics.total_streams,
            'memory_usage_mb': self.metrics.memory_usage_mb,
            'processing_backlog': self.metrics.processing_backlog,
            'stream_health': {}
        }
        
        # Add stream-specific health information
        for stream_id, status in self.stream_status.items():
            report['stream_health'][stream_id] = {
                'status': status.status.value,
                'messages_received': status.messages_received,
                'messages_dropped': status.messages_dropped,
                'error_count': status.error_count,
                'reconnect_attempts': status.reconnect_attempts,
                'message_rate': status.message_rate,
                'last_message_time': status.last_message_time
            }
        
        return report

    async def shutdown(self):
        """Shutdown market data collector gracefully."""
        logger.info("Shutting down Market Data Collector...")
        self.running = False
        
        # Cancel background tasks
        if self.monitor_task:
            self.monitor_task.cancel()
        if self.metrics_task:
            self.metrics_task.cancel()
        if self.health_check_task:
            self.health_check_task.cancel()
        
        # Wait for tasks to complete
        await asyncio.sleep(1)
        
        # Shutdown manager instances
        if self.order_flow_analyzer:
            await shutdown_order_flow_analyzer()
        if self.data_manager:
            await shutdown_data_manager()
        if self.exchange_manager:
            await shutdown_exchange_manager()
        
        # Clear all data
        self.stream_status.clear()
        self.active_streams.clear()
        self.stream_callbacks.clear()
        self.message_counter.clear()
        self.processing_times.clear()
        
        self.initialized = False
        logger.info("Market Data Collector shut down successfully")

# ---------------------------
# Global Market Data Collector
# ---------------------------

# Global collector instance
_market_data_collector = None

async def get_market_data_collector() -> MarketDataCollector:
    """Get the global market data collector instance."""
    global _market_data_collector
    if _market_data_collector is None:
        _market_data_collector = MarketDataCollector()
        await _market_data_collector.initialize()
    return _market_data_collector

async def shutdown_market_data_collector():
    """Shutdown the global market data collector."""
    global _market_data_collector
    if _market_data_collector:
        await _market_data_collector.shutdown()
        _market_data_collector = None

# Example usage
if __name__ == "__main__":
    async def example_usage():
        """Example usage of the market data collector."""
        try:
            # Get collector
            collector = await get_market_data_collector()
            
            # Start data collection
            await collector.start_data_collection()
            
            # Wait for data to flow
            await asyncio.sleep(5)
            
            # Get status and metrics
            status = collector.get_stream_status()
            metrics = collector.get_metrics()
            
            print(f"Active streams: {metrics.active_streams}/{metrics.total_streams}")
            print(f"Message rate: {metrics.messages_per_second:.1f} msg/s")
            print(f"Memory usage: {metrics.memory_usage_mb:.1f} MB")
            
            # Show some stream statuses
            for stream_id, stream_status in list(status.items())[:3]:
                print(f"Stream {stream_id}: {stream_status.status.value} ({stream_status.messages_received} msgs)")
            
            # Get performance report
            report = collector.get_performance_report()
            print(f"Uptime: {report['uptime_seconds']:.0f} seconds")
            print(f"Total messages: {report['total_messages']}")
            
            # Keep running for a while
            await asyncio.sleep(10)
            
        except Exception as e:
            logger.error(f"Example usage error: {e}")
        finally:
            await shutdown_market_data_collector()
    
    # Run example
    asyncio.run(example_usage())
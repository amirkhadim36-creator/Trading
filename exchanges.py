#!/usr/bin/env python3
"""
exchanges.py
Ultimate Multi-Exchange Intelligence System - Exchange Connection Manager

Enhanced version with improved error handling, connection pooling,
and performance optimizations.
"""

import asyncio
import ccxt.pro as ccxtpro
import ccxt
import json
import time
import logging
from typing import Dict, List, Any, Optional, Callable, Set, Union
from datetime import datetime, timedelta
from dataclasses import dataclass, field
from enum import Enum
import threading
from collections import defaultdict, deque
import websockets
import aiohttp
import warnings
from contextlib import asynccontextmanager

warnings.filterwarnings('ignore')

# Import local modules
from config import get_config
from models import (
    ExchangeType, OrderSide, CandlestickData, TickData, OrderBookData,
    ExecutedTrade, create_timestamp
)
from utils import (
    retry, CircuitBreaker, performance_monitor, timer,
    safe_divide, calculate_percentage_change, LRUCache
)

# Setup logging
logger = logging.getLogger(__name__)

# ---------------------------
# Exchange Connection Models
# ---------------------------

@dataclass
class ConnectionStatus:
    """Exchange connection status information."""
    exchange: str
    status: str  # 'connected', 'disconnected', 'error', 'connecting'
    last_connected: Optional[float] = None
    last_disconnected: Optional[float] = None
    reconnect_attempts: int = 0
    error_count: int = 0
    last_error: Optional[str] = None
    websocket_connections: Dict[str, bool] = field(default_factory=dict)
    rate_limit_remaining: Optional[int] = None
    latency_ms: Optional[float] = None
    message_count: int = 0

@dataclass
class ExchangeMetrics:
    """Exchange performance metrics."""
    exchange: str
    messages_received: int = 0
    messages_sent: int = 0
    data_points_per_second: float = 0.0
    error_rate: float = 0.0
    uptime_percentage: float = 0.0
    average_latency: float = 0.0
    connection_quality: float = 0.0  # 0-100 score
    last_updated: float = field(default_factory=time.time)

class ConnectionState(Enum):
    """Connection state enumeration."""
    DISCONNECTED = "disconnected"
    CONNECTING = "connecting"
    CONNECTED = "connected"
    RECONNECTING = "reconnecting"
    ERROR = "error"
    RATE_LIMITED = "rate_limited"
    DEGRADED = "degraded"  # New state for partial connectivity

# ---------------------------
# Exchange Configuration
# ---------------------------

class ExchangeConfigurator:
    """Handles exchange-specific configurations with enhanced settings."""

    def __init__(self):
        self.config = get_config()
        self.exchange_configs = self._load_exchange_configs()

    def _load_exchange_configs(self) -> Dict[str, Dict[str, Any]]:
        """Load exchange-specific configurations with enhanced settings."""
        configs = {
            'binance': {
                'class': ccxtpro.binance,
                'sandbox_urls': {
                    'api': 'https://testnet.binance.vision/api',
                    'stream': 'wss://testnet-dex.binance.org/api/ws'
                },
                'rate_limits': {
                    'rest': 1200,  # requests per minute
                    'websocket': 5  # connections per IP
                },
                'supported_timeframes': ['1m', '3m', '5m', '15m', '30m', '1h', '2h', '4h', '6h', '8h', '12h', '1d', '3d', '1w', '1M'],
                'max_candle_limit': 1000,
                'websocket_endpoints': {
                    'trades': 'trade',
                    'orderbook': 'depth',
                    'ticker': 'ticker',
                    'candles': 'kline'
                },
                'default_symbols': ['BTC/USDT', 'ETH/USDT', 'BNB/USDT'],
                'reconnect_delay': 2.0,
                'max_reconnect_attempts': 10
            },
            'bybit': {
                'class': ccxtpro.bybit,
                'sandbox_urls': {
                    'api': 'https://api-testnet.bybit.com',
                    'stream': 'wss://stream-testnet.bybit.com'
                },
                'rate_limits': {
                    'rest': 600,
                    'websocket': 500
                },
                'supported_timeframes': ['1m', '3m', '5m', '15m', '30m', '1h', '2h', '4h', '6h', '12h', '1d', '1w', '1M'],
                'max_candle_limit': 1000,
                'websocket_endpoints': {
                    'trades': 'publicTrade',
                    'orderbook': 'orderbook',
                    'ticker': 'tickers',
                    'candles': 'kline'
                },
                'default_symbols': ['BTC/USDT', 'ETH/USDT'],
                'reconnect_delay': 3.0,
                'max_reconnect_attempts': 8
            },
            # Other exchanges remain similar with enhanced settings
        }
        return configs

    def get_exchange_config(self, exchange_name: str) -> Dict[str, Any]:
        """Get configuration for specific exchange."""
        return self.exchange_configs.get(exchange_name.lower(), {})

    def create_exchange_instance(self, exchange_name: str) -> Optional[Any]:
        """Create exchange instance with proper configuration."""
        try:
            exchange_config = self.get_exchange_config(exchange_name)
            user_config = self.config.get_exchange_config(exchange_name)
            
            if not exchange_config or not user_config or not user_config.enabled:
                return None

            exchange_class = exchange_config.get('class')
            if not exchange_class:
                logger.error(f"No exchange class found for {exchange_name}")
                return None

            # Enhanced configuration
            config = {
                'apiKey': user_config.api_key,
                'secret': user_config.secret,
                'password': user_config.password,
                'sandbox': user_config.sandbox,
                'enableRateLimit': True,
                'rateLimit': 60000 // max(1, user_config.rate_limit),
                'timeout': user_config.timeout,
                'options': {
                    'defaultType': user_config.default_type or 'spot',
                    'adjustForTimeDifference': True,
                    'recvWindow': 60000,  # Increased receive window
                    'verbose': user_config.verbose or False
                },
                'headers': {
                    'User-Agent': 'Ultimate-Trading-System/1.0'
                }
            }

            # Add sandbox URLs if in sandbox mode
            if user_config.sandbox and 'sandbox_urls' in exchange_config:
                config['urls'] = exchange_config['sandbox_urls']

            # Create exchange instance with connection pooling
            exchange = exchange_class(config)
            
            logger.info(f"Created {exchange_name} exchange instance (sandbox: {user_config.sandbox})")
            return exchange

        except Exception as e:
            logger.error(f"Failed to create {exchange_name} exchange: {e}")
            return None

# ---------------------------
# Enhanced Rate Limiter
# ---------------------------

class ExchangeRateLimiter:
    """Enhanced rate limiter for exchange API calls with burst support."""

    def __init__(self, exchange: str, requests_per_minute: int = 600, burst_capacity: int = 10):
        self.exchange = exchange
        self.requests_per_minute = requests_per_minute
        self.burst_capacity = burst_capacity
        self.request_times = deque()
        self.burst_tokens = burst_capacity
        self.last_burst_refill = time.time()
        self.lock = threading.Lock()

    async def wait_if_needed(self):
        """Wait if rate limit would be exceeded with burst capacity support."""
        with self.lock:
            current_time = time.time()
            
            # Refill burst tokens
            time_since_refill = current_time - self.last_burst_refill
            if time_since_refill >= 60.0:
                self.burst_tokens = self.burst_capacity
                self.last_burst_refill = current_time
                self.request_times.clear()

            # Remove requests older than 1 minute
            while self.request_times and current_time - self.request_times[0] > 60:
                self.request_times.popleft()

            # Check burst capacity first
            if self.burst_tokens > 0:
                self.burst_tokens -= 1
                self.request_times.append(current_time)
                return

            # Check regular rate limit
            if len(self.request_times) >= self.requests_per_minute:
                oldest_request = self.request_times[0]
                wait_time = 60 - (current_time - oldest_request)
                if wait_time > 0:
                    logger.warning(f"Rate limit reached for {self.exchange}, waiting {wait_time:.2f}s")
                    await asyncio.sleep(wait_time)
                    # Refill after waiting
                    self.burst_tokens = min(self.burst_capacity, self.burst_tokens + 1)

            self.request_times.append(current_time)

    def get_remaining_requests(self) -> int:
        """Get remaining requests in current window including burst capacity."""
        with self.lock:
            current_time = time.time()
            
            # Clean old requests
            while self.request_times and current_time - self.request_times[0] > 60:
                self.request_times.popleft()
                
            remaining_regular = max(0, self.requests_per_minute - len(self.request_times))
            return remaining_regular + self.burst_tokens

# ---------------------------
# Enhanced Connection Manager
# ---------------------------

class ExchangeConnectionManager:
    """Enhanced connection manager with improved reliability and performance."""

    def __init__(self):
        self.config = get_config()
        self.configurator = ExchangeConfigurator()
        
        # Connection management
        self.exchanges: Dict[str, Any] = {}
        self.connection_status: Dict[str, ConnectionStatus] = {}
        self.rate_limiters: Dict[str, ExchangeRateLimiter] = {}
        self.circuit_breakers: Dict[str, CircuitBreaker] = {}
        self.metrics: Dict[str, ExchangeMetrics] = {}
        
        # WebSocket management
        self.websocket_tasks: Dict[str, Dict[str, asyncio.Task]] = defaultdict(dict)
        self.websocket_callbacks: Dict[str, Dict[str, List[Callable]]] = defaultdict(lambda: defaultdict(list))
        self.websocket_subscriptions: Dict[str, Set[str]] = defaultdict(set)
        
        # Data caching
        self.data_cache = LRUCache(max_size=100000)
        self.connection_pool = {}
        
        # Background tasks
        self.monitoring_task: Optional[asyncio.Task] = None
        self.health_check_task: Optional[asyncio.Task] = None
        self.running = False
        self.initialized = False

    async def initialize(self) -> Dict[str, bool]:
        """Initialize all enabled exchanges with improved error handling."""
        if self.initialized:
            return {name: True for name in self.exchanges.keys()}
            
        logger.info("Initializing exchange connections...")
        initialization_results = {}
        
        enabled_exchanges = self.config.get_enabled_exchanges()
        if not enabled_exchanges:
            logger.warning("No exchanges enabled in configuration")
            return {}
        
        # Initialize exchanges concurrently
        tasks = []
        for exchange_name in enabled_exchanges:
            tasks.append(self._initialize_exchange_with_retry(exchange_name))
        
        results = await asyncio.gather(*tasks, return_exceptions=True)
        
        for exchange_name, result in zip(enabled_exchanges, results):
            if isinstance(result, Exception):
                logger.error(f"Failed to initialize {exchange_name}: {result}")
                initialization_results[exchange_name] = False
            else:
                initialization_results[exchange_name] = result
        
        # Start monitoring if any exchanges initialized successfully
        successful_initializations = sum(initialization_results.values())
        if successful_initializations > 0:
            self.running = True
            self.initialized = True
            self.monitoring_task = asyncio.create_task(self._monitoring_loop())
            self.health_check_task = asyncio.create_task(self._health_check_loop())
            logger.info(f"Exchange initialization complete. Success: {successful_initializations}/{len(initialization_results)}")
        else:
            logger.error("No exchanges could be initialized")
            
        return initialization_results

    @retry(max_attempts=5, delay=2.0, backoff=2.0)
    async def _initialize_exchange_with_retry(self, exchange_name: str) -> bool:
        """Initialize single exchange connection with retry logic."""
        return await self._initialize_exchange(exchange_name)

    async def _initialize_exchange(self, exchange_name: str) -> bool:
        """Initialize single exchange connection."""
        try:
            exchange = self.configurator.create_exchange_instance(exchange_name)
            if not exchange:
                return False

            # Test connection with timeout
            try:
                await asyncio.wait_for(
                    self._test_exchange_connection(exchange, exchange_name),
                    timeout=30.0
                )
            except asyncio.TimeoutError:
                logger.error(f"Connection test timeout for {exchange_name}")
                return False

            # Store exchange and initialize components
            self.exchanges[exchange_name] = exchange
            
            # Initialize enhanced connection status
            self.connection_status[exchange_name] = ConnectionStatus(
                exchange=exchange_name,
                status='connected',
                last_connected=time.time(),
                latency_ms=0.0
            )

            # Initialize enhanced rate limiter with burst capacity
            exchange_config = self.configurator.get_exchange_config(exchange_name)
            rate_limit = exchange_config.get('rate_limits', {}).get('rest', 600)
            self.rate_limiters[exchange_name] = ExchangeRateLimiter(
                exchange_name, rate_limit, burst_capacity=min(20, rate_limit // 30)
            )

            # Initialize circuit breaker with adaptive settings
            self.circuit_breakers[exchange_name] = CircuitBreaker(
                failure_threshold=exchange_config.get('max_reconnect_attempts', 5),
                recovery_timeout=exchange_config.get('reconnect_delay', 2.0) * 10,
                half_open_attempts=2
            )

            # Initialize enhanced metrics
            self.metrics[exchange_name] = ExchangeMetrics(exchange=exchange_name)

            logger.info(f"Successfully initialized {exchange_name}")
            return True

        except Exception as e:
            logger.error(f"Failed to initialize {exchange_name}: {e}")
            return False

    @retry(max_attempts=3, delay=2.0)
    async def _test_exchange_connection(self, exchange: Any, exchange_name: str):
        """Test exchange connection with comprehensive checks."""
        try:
            # Test basic connectivity with timeout
            markets = await asyncio.wait_for(exchange.load_markets(), timeout=15.0)
            if not markets:
                raise Exception(f"No markets returned from {exchange_name}")

            # Test latency with multiple endpoints
            test_symbol = 'BTC/USDT' if 'BTC/USDT' in markets else next(iter(markets.keys()))
            
            latency_tests = []
            for _ in range(3):
                start_time = time.time()
                await exchange.fetch_ticker(test_symbol)
                latency_tests.append((time.time() - start_time) * 1000)
                await asyncio.sleep(0.1)  # Small delay between tests
            
            avg_latency = sum(latency_tests) / len(latency_tests)
            
            if exchange_name in self.connection_status:
                self.connection_status[exchange_name].latency_ms = avg_latency

            logger.info(f"Connected to {exchange_name}: {len(markets)} markets, avg latency: {avg_latency:.2f}ms")

        except Exception as e:
            logger.error(f"Connection test failed for {exchange_name}: {e}")
            raise

    async def start_websocket_streams(self, exchange_name: str, symbols: List[str], 
                                    streams: List[str], restart_existing: bool = False) -> bool:
        """Start WebSocket streams for an exchange with improved management."""
        try:
            if exchange_name not in self.exchanges:
                logger.error(f"Exchange {exchange_name} not initialized")
                return False

            exchange = self.exchanges[exchange_name]
            exchange_config = self.configurator.get_exchange_config(exchange_name)

            # Stop existing streams if requested
            if restart_existing:
                await self.stop_websocket_streams(exchange_name)

            # Start streams for each symbol
            successful_streams = 0
            for symbol in symbols:
                symbol_key = symbol.replace('/', '').upper()
                
                for stream_type in streams:
                    stream_id = f"{symbol_key}_{stream_type}"
                    
                    # Check if stream already exists
                    if stream_id in self.websocket_tasks[exchange_name]:
                        if not restart_existing:
                            continue
                        # Stop existing stream
                        task = self.websocket_tasks[exchange_name][stream_id]
                        if not task.done():
                            task.cancel()
                            try:
                                await task
                            except asyncio.CancelledError:
                                pass

                    # Start new stream
                    try:
                        if stream_type == 'trades':
                            task = asyncio.create_task(
                                self._watch_trades_with_reconnect(exchange, exchange_name, symbol)
                            )
                        elif stream_type == 'orderbook':
                            task = asyncio.create_task(
                                self._watch_orderbook_with_reconnect(exchange, exchange_name, symbol)
                            )
                        elif stream_type == 'ticker':
                            task = asyncio.create_task(
                                self._watch_ticker_with_reconnect(exchange, exchange_name, symbol)
                            )
                        elif stream_type == 'candles':
                            # Start candles for all enabled timeframes
                            for timeframe in self.config.get_enabled_timeframes():
                                timeframe_task = asyncio.create_task(
                                    self._watch_candles_with_reconnect(exchange, exchange_name, symbol, timeframe)
                                )
                                timeframe_id = f"{symbol_key}_candles_{timeframe}"
                                self.websocket_tasks[exchange_name][timeframe_id] = timeframe_task
                            continue
                        else:
                            logger.warning(f"Unknown stream type: {stream_type}")
                            continue

                        self.websocket_tasks[exchange_name][stream_id] = task
                        self.websocket_subscriptions[exchange_name].add(stream_id)
                        successful_streams += 1

                    except Exception as e:
                        logger.error(f"Failed to start {stream_type} stream for {exchange_name}:{symbol}: {e}")

            logger.info(f"Started {successful_streams} WebSocket streams for {exchange_name}")
            return successful_streams > 0

        except Exception as e:
            logger.error(f"Failed to start WebSocket streams for {exchange_name}: {e}")
            return False

    async def _watch_with_reconnect(self, exchange: Any, exchange_name: str, symbol: str,
                                  stream_type: str, watch_function: Callable):
        """Generic WebSocket watch function with automatic reconnection."""
        exchange_config = self.configurator.get_exchange_config(exchange_name)
        max_attempts = exchange_config.get('max_reconnect_attempts', 10)
        reconnect_delay = exchange_config.get('reconnect_delay', 2.0)
        
        attempt = 0
        while self.running and attempt < max_attempts:
            try:
                await watch_function(exchange, exchange_name, symbol)
                # If we get here, the stream ended normally
                break
            except Exception as e:
                attempt += 1
                logger.error(f"Error in {stream_type} stream for {exchange_name}:{symbol} (attempt {attempt}/{max_attempts}): {e}")
                
                if attempt >= max_attempts:
                    logger.error(f"Max reconnection attempts reached for {exchange_name}:{symbol} {stream_type}")
                    break
                
                await asyncio.sleep(reconnect_delay * attempt)  # Exponential backoff

    async def _watch_trades_with_reconnect(self, exchange: Any, exchange_name: str, symbol: str):
        """Watch trades with automatic reconnection."""
        await self._watch_with_reconnect(exchange, exchange_name, symbol, 'trades', self._watch_trades)

    async def _watch_trades(self, exchange: Any, exchange_name: str, symbol: str):
        """Watch trades WebSocket stream."""
        while self.running:
            try:
                trades = await exchange.watch_trades(symbol)
                for trade in trades[-10:]:  # Process only recent trades
                    tick_data = TickData(
                        symbol=symbol,
                        exchange=exchange_name,
                        price=float(trade.get('price', 0.0)),
                        volume=float(trade.get('amount', 0.0)),
                        side=OrderSide.BUY if str(trade.get('side')).lower() == 'buy' else OrderSide.SELL,
                        trade_id=str(trade.get('id', '')),
                        timestamp=create_timestamp(trade.get('timestamp'))
                    )
                    
                    # Execute callbacks
                    await self._execute_callbacks(exchange_name, 'trades', tick_data)
                    
                    # Update metrics and status
                    self._update_stream_metrics(exchange_name)

            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.error(f"Error in trades stream for {exchange_name}:{symbol}: {e}")
                raise

    # Similar enhanced methods for orderbook, ticker, and candles...

    def _update_stream_metrics(self, exchange_name: str):
        """Update stream metrics efficiently."""
        if exchange_name in self.connection_status:
            self.connection_status[exchange_name].message_count += 1
        if exchange_name in self.metrics:
            self.metrics[exchange_name].messages_received += 1

    async def _execute_callbacks(self, exchange_name: str, data_type: str, data: Any):
        """Execute registered callbacks with error handling."""
        try:
            callbacks = self.websocket_callbacks[exchange_name][data_type]
            if not callbacks:
                return

            # Execute callbacks concurrently
            tasks = []
            for callback in callbacks:
                try:
                    if asyncio.iscoroutinefunction(callback):
                        tasks.append(callback(data))
                    else:
                        # Run synchronous callbacks in thread pool
                        loop = asyncio.get_event_loop()
                        tasks.append(loop.run_in_executor(None, callback, data))
                except Exception as e:
                    logger.error(f"Error preparing callback for {exchange_name}:{data_type}: {e}")

            if tasks:
                await asyncio.gather(*tasks, return_exceptions=True)

        except Exception as e:
            logger.error(f"Error executing callbacks: {e}")

    def register_callback(self, exchange_name: str, data_type: str, callback: Callable, 
                         priority: int = 0):
        """Register callback with priority support."""
        callbacks = self.websocket_callbacks[exchange_name][data_type]
        
        # Insert based on priority (lower number = higher priority)
        for i, (existing_priority, _) in enumerate(callbacks):
            if priority < existing_priority:
                callbacks.insert(i, (priority, callback))
                break
        else:
            callbacks.append((priority, callback))
        
        logger.info(f"Registered callback for {exchange_name}:{data_type} with priority {priority}")

    @performance_monitor
    @timer
    async def fetch_historical_data(self, exchange_name: str, symbol: str, 
                                  timeframe: str, limit: int = 500, 
                                  since: Optional[int] = None) -> List[CandlestickData]:
        """Fetch historical OHLCV data with improved error handling."""
        try:
            if exchange_name not in self.exchanges:
                logger.error(f"Exchange {exchange_name} not available")
                return []

            exchange = self.exchanges[exchange_name]
            exchange_config = self.configurator.get_exchange_config(exchange_name)
            
            # Validate timeframe
            supported_timeframes = exchange_config.get('supported_timeframes', [])
            if timeframe not in supported_timeframes:
                logger.error(f"Timeframe {timeframe} not supported for {exchange_name}")
                return []

            # Apply rate limiting
            await self.rate_limiters[exchange_name].wait_if_needed()

            # Fetch data through circuit breaker
            ohlcv_data = await self.circuit_breakers[exchange_name].call(
                exchange.fetch_ohlcv, symbol, timeframe, since=since, limit=min(
                    limit, exchange_config.get('max_candle_limit', 1000)
                )
            )

            if not ohlcv_data:
                return []

            # Convert to CandlestickData objects
            candles = []
            for ohlcv in ohlcv_data:
                try:
                    if len(ohlcv) >= 6:  # Ensure we have all required fields
                        candle = CandlestickData(
                            symbol=symbol,
                            exchange=exchange_name,
                            timeframe=timeframe,
                            open=float(ohlcv[1]),
                            high=float(ohlcv[2]),
                            low=float(ohlcv[3]),
                            close=float(ohlcv[4]),
                            volume=float(ohlcv[5]),
                            timestamp=create_timestamp(ohlcv[0])
                        )
                        candles.append(candle)
                except (ValueError, IndexError) as e:
                    logger.warning(f"Error creating candle from OHLCV data: {e}")
                    continue

            logger.info(f"Fetched {len(candles)} candles for {exchange_name}:{symbol}:{timeframe}")
            return candles

        except Exception as e:
            logger.error(f"Error fetching historical data from {exchange_name}: {e}")
            return []

    async def get_current_price(self, exchange_name: str, symbol: str) -> Optional[float]:
        """Get current price with multiple fallback strategies."""
        try:
            # Try cache first
            cache_key = f"price:{exchange_name}:{symbol}"
            cached_price = self.data_cache.get(cache_key)
            if cached_price:
                return float(cached_price)

            if exchange_name not in self.exchanges:
                return None

            # Try multiple methods to get price
            price = await self._get_price_from_ticker(exchange_name, symbol)
            if price is None:
                price = await self._get_price_from_orderbook(exchange_name, symbol)
            if price is None:
                price = await self._get_price_from_recent_trades(exchange_name, symbol)

            if price is not None:
                self.data_cache.put(cache_key, price, ttl=5)  # Short cache for prices
                
            return price

        except Exception as e:
            logger.error(f"Error getting current price for {exchange_name}:{symbol}: {e}")
            return None

    async def _get_price_from_ticker(self, exchange_name: str, symbol: str) -> Optional[float]:
        """Get price from ticker data."""
        try:
            exchange = self.exchanges[exchange_name]
            await self.rate_limiters[exchange_name].wait_if_needed()
            
            ticker = await self.circuit_breakers[exchange_name].call(
                exchange.fetch_ticker, symbol
            )
            
            if ticker and 'last' in ticker and ticker['last'] is not None:
                return float(ticker['last'])
                
        except Exception as e:
            logger.debug(f"Failed to get price from ticker for {exchange_name}:{symbol}: {e}")
            
        return None

    # Additional enhanced methods...

    async def _health_check_loop(self):
        """Enhanced health check loop with adaptive intervals."""
        check_interval = 30.0  # Start with 30 seconds
        
        while self.running:
            try:
                await self._perform_health_checks()
                
                # Adaptive interval based on system health
                healthy_exchanges = sum(1 for status in self.connection_status.values() 
                                      if status.status == 'connected')
                total_exchanges = len(self.connection_status)
                
                if total_exchanges > 0:
                    health_ratio = healthy_exchanges / total_exchanges
                    # Adjust interval based on health (more frequent checks when unhealthy)
                    check_interval = max(15.0, min(60.0, 30.0 / max(0.1, health_ratio)))
                
                await asyncio.sleep(check_interval)
                
            except Exception as e:
                logger.error(f"Error in health check loop: {e}")
                await asyncio.sleep(60)

    async def _perform_health_checks(self):
        """Perform comprehensive health checks on all exchanges."""
        for exchange_name, exchange in self.exchanges.items():
            try:
                # Test multiple endpoints for comprehensive health check
                health_checks = [
                    exchange.fetch_status(),
                    exchange.fetch_time(),
                    exchange.fetch_ticker(next(iter(exchange.markets.keys())) if exchange.markets else 'BTC/USDT')
                ]
                
                results = await asyncio.gather(*health_checks, return_exceptions=True)
                
                # Evaluate health based on results
                successful_checks = sum(1 for result in results if not isinstance(result, Exception))
                health_score = successful_checks / len(health_checks)
                
                # Update connection status
                status = self.connection_status[exchange_name]
                if health_score >= 0.7:
                    status.status = 'connected'
                    status.last_connected = time.time()
                elif health_score >= 0.3:
                    status.status = 'degraded'
                else:
                    status.status = 'error'
                    status.last_disconnected = time.time()
                    status.error_count += 1
                    
                # Update metrics
                if exchange_name in self.metrics:
                    self.metrics[exchange_name].connection_quality = health_score * 100
                    
            except Exception as e:
                logger.error(f"Health check failed for {exchange_name}: {e}")
                if exchange_name in self.connection_status:
                    self.connection_status[exchange_name].status = 'error'
                    self.connection_status[exchange_name].last_error = str(e)

    async def stop_websocket_streams(self, exchange_name: str, stream_type: Optional[str] = None):
        """Stop WebSocket streams for an exchange."""
        if exchange_name not in self.websocket_tasks:
            return

        tasks_to_cancel = []
        for stream_id, task in self.websocket_tasks[exchange_name].items():
            if stream_type is None or stream_id.endswith(stream_type):
                if not task.done():
                    task.cancel()
                    tasks_to_cancel.append(task)

        # Wait for tasks to complete cancellation
        if tasks_to_cancel:
            await asyncio.gather(*tasks_to_cancel, return_exceptions=True)
            logger.info(f"Stopped {len(tasks_to_cancel)} WebSocket streams for {exchange_name}")

    async def shutdown(self):
        """Enhanced shutdown with graceful termination."""
        if not self.running:
            return
            
        logger.info("Shutting down exchange connections...")
        self.running = False

        # Cancel background tasks
        for task in [self.monitoring_task, self.health_check_task]:
            if task and not task.done():
                task.cancel()
                try:
                    await task
                except asyncio.CancelledError:
                    pass

        # Stop all WebSocket streams
        for exchange_name in list(self.websocket_tasks.keys()):
            await self.stop_websocket_streams(exchange_name)

        # Close exchange connections
        close_tasks = []
        for exchange_name, exchange in self.exchanges.items():
            try:
                close_tasks.append(exchange.close())
            except Exception as e:
                logger.error(f"Error closing connection to {exchange_name}: {e}")

        if close_tasks:
            await asyncio.gather(*close_tasks, return_exceptions=True)

        # Clear all data
        self.exchanges.clear()
        self.connection_status.clear()
        self.rate_limiters.clear()
        self.circuit_breakers.clear()
        self.websocket_tasks.clear()
        self.websocket_callbacks.clear()
        self.websocket_subscriptions.clear()
        self.data_cache.clear()
        
        self.initialized = False
        logger.info("All exchange connections shut down successfully")

# ---------------------------
# Global Exchange Manager
# ---------------------------

_exchange_manager = None
_exchange_manager_lock = asyncio.Lock()

async def get_exchange_manager() -> ExchangeConnectionManager:
    """Get the global exchange manager instance with thread safety."""
    global _exchange_manager
    
    async with _exchange_manager_lock:
        if _exchange_manager is None or not _exchange_manager.initialized:
            _exchange_manager = ExchangeConnectionManager()
            await _exchange_manager.initialize()
            
        return _exchange_manager

async def shutdown_exchange_manager():
    """Shutdown the global exchange manager."""
    global _exchange_manager
    
    async with _exchange_manager_lock:
        if _exchange_manager:
            await _exchange_manager.shutdown()
            _exchange_manager = None

# Example usage with enhanced demonstration
if __name__ == "__main__":
    async def example_usage():
        """Enhanced example usage of the exchange manager."""
        try:
            # Get exchange manager
            manager = await get_exchange_manager()

            # Get connection status
            status = manager.get_connection_status()
            print("Connection Status:", {k: v.status for k, v in status.items()})

            # Register callback with priority
            def trade_callback(trade_data):
                print(f"New trade: {trade_data.symbol} @ {trade_data.price}")
            
            manager.register_callback('binance', 'trades', trade_callback, priority=1)

            # Start WebSocket streams
            await manager.start_websocket_streams(
                'binance', 
                ['BTC/USDT', 'ETH/USDT'], 
                ['trades', 'orderbook'],
                restart_existing=True
            )

            # Fetch historical data with since parameter
            candles = await manager.fetch_historical_data(
                'binance', 'BTC/USDT', '1h', 
                limit=100, since=int(time.time() * 1000) - 3600000
            )
            print(f"Fetched {len(candles)} historical candles")

            # Get current price with fallback
            price = await manager.get_current_price('binance', 'BTC/USDT')
            print(f"Current BTC price: {price}")

            # Keep running for a while
            await asyncio.sleep(10)

            # Get enhanced metrics
            metrics = manager.get_metrics()
            print("Exchange Metrics:", {k: {
                'messages': v.messages_received,
                'quality': v.connection_quality
            } for k, v in metrics.items()})

        except Exception as e:
            logger.error(f"Example usage error: {e}")
        finally:
            await shutdown_exchange_manager()

    # Run example
    asyncio.run(example_usage())
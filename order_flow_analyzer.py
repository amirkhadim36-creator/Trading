#!/usr/bin/env python3
"""
order_flow_analyzer.py
Ultimate Multi-Exchange Intelligence System - Order Flow Analyzer

This module handles order flow analysis including:
- Order block detection and analysis
- Liquidity analysis and identification
- Market microstructure analysis
- Volume profile analysis
- Institutional order detection
- Iceberg order detection
"""

import asyncio
import time
import logging
import numpy as np
from typing import Dict, List, Any, Optional, Set, Tuple
from datetime import datetime, timedelta
from dataclasses import dataclass, field, asdict
from collections import defaultdict, deque
import threading
import warnings
warnings.filterwarnings('ignore')

# Import local modules
from config import get_config
from models import (
    OrderBlock, LiquidityLevel, ExecutedTrade, OrderBookData,
    create_timestamp, OrderSide, ExchangeType
)
from database import get_database
from utils import (
    PerformanceMonitor, timer, retry, LRUCache,
    calculate_moving_average, calculate_standard_deviation,
    normalize_value, clamp_value
)

# Setup logging
logger = logging.getLogger(__name__)

# ---------------------------
# Order Flow Analysis Models
# ---------------------------

@dataclass
class VolumeProfile:
    """Volume profile analysis for a symbol."""
    symbol: str
    price_levels: Dict[float, float] = field(default_factory=dict)  # price -> volume
    total_volume: float = 0.0
    high_volume_nodes: List[Tuple[float, float]] = field(default_factory=list)
    low_volume_nodes: List[Tuple[float, float]] = field(default_factory=list)
    poc_price: Optional[float] = None  # Point of Control
    value_area_high: Optional[float] = None
    value_area_low: Optional[float] = None
    profile_range: Optional[Tuple[float, float]] = None
    last_updated: float = field(default_factory=time.time)

    def update_profile(self, trades: List[ExecutedTrade]):
        """Update volume profile with new trades."""
        for trade in trades:
            price = trade.price
            volume = trade.volume
            if price not in self.price_levels:
                self.price_levels[price] = 0.0
            self.price_levels[price] += volume
            self.total_volume += volume
        
        # Recalculate profile metrics
        self._calculate_profile_metrics()
        self.last_updated = time.time()

    def _calculate_profile_metrics(self):
        """Calculate volume profile metrics."""
        if not self.price_levels:
            return
        
        # Find Point of Control (highest volume)
        self.poc_price = max(self.price_levels.items(), key=lambda x: x[1])[0]
        
        # Calculate value area (70% of volume)
        sorted_levels = sorted(self.price_levels.items(), key=lambda x: x[1], reverse=True)
        volume_target = self.total_volume * 0.7
        cumulative_volume = 0.0
        value_area_prices = []
        
        for price, volume in sorted_levels:
            cumulative_volume += volume
            value_area_prices.append(price)
            if cumulative_volume >= volume_target:
                break
        
        if value_area_prices:
            self.value_area_high = max(value_area_prices)
            self.value_area_low = min(value_area_prices)
        
        # Identify high/low volume nodes
        avg_volume = self.total_volume / len(self.price_levels) if self.price_levels else 0
        std_volume = calculate_standard_deviation(list(self.price_levels.values()))
        
        self.high_volume_nodes = [
            (price, vol) for price, vol in self.price_levels.items() 
            if vol > avg_volume + std_volume
        ]
        
        self.low_volume_nodes = [
            (price, vol) for price, vol in self.price_levels.items() 
            if vol < avg_volume - std_volume
        ]
        
        # Profile range
        if self.price_levels:
            prices = list(self.price_levels.keys())
            self.profile_range = (min(prices), max(prices))

@dataclass
class MarketMicrostructure:
    """Market microstructure analysis."""
    symbol: str
    bid_ask_spread: float = 0.0
    spread_ratio: float = 0.0  # spread / mid_price
    orderbook_imbalance: float = 0.0
    market_depth: float = 0.0
    price_impact: float = 0.0
    volatility: float = 0.0
    trade_intensity: float = 0.0  # trades per second
    large_trade_ratio: float = 0.0  # % of large trades
    last_updated: float = field(default_factory=time.time)

# ---------------------------
# Order Flow Analyzer Class
# ---------------------------

class OrderFlowAnalyzer:
    """Main order flow analysis class."""

    def __init__(self):
        self.config = get_config()
        self.db = get_database()
        
        # Analysis storage
        self.order_blocks: Dict[str, List[OrderBlock]] = defaultdict(list)
        self.liquidity_levels: Dict[str, List[LiquidityLevel]] = defaultdict(list)
        self.volume_profiles: Dict[str, VolumeProfile] = {}
        self.microstructure: Dict[str, MarketMicrostructure] = {}
        
        # Caching and performance
        self.cache = LRUCache(max_size=5000)
        self.performance_monitor = PerformanceMonitor()
        self.analysis_queue = asyncio.Queue()
        
        # Background tasks
        self.background_tasks: List[asyncio.Task] = []
        self.running = False
        self.initialized = False

    async def initialize(self):
        """Initialize order flow analyzer."""
        if self.initialized:
            return
            
        logger.info("Initializing Order Flow Analyzer...")
        
        try:
            # Initialize for all enabled symbols
            for symbol in self.config.get_enabled_symbols():
                self.volume_profiles[symbol] = VolumeProfile(symbol=symbol)
                self.microstructure[symbol] = MarketMicrostructure(symbol=symbol)
            
            # Start background tasks
            self.running = True
            self.background_tasks.extend([
                asyncio.create_task(self._process_analysis_queue()),
                asyncio.create_task(self._periodic_analysis()),
                asyncio.create_task(self._cleanup_old_data())
            ])
            
            self.initialized = True
            logger.info("Order Flow Analyzer initialized successfully")
            
        except Exception as e:
            logger.error(f"Failed to initialize Order Flow Analyzer: {e}")
            raise

    async def analyze_trade(self, trade: ExecutedTrade):
        """Analyze a single trade for order flow patterns."""
        try:
            await self.analysis_queue.put({
                'type': 'trade',
                'data': trade,
                'timestamp': time.time()
            })
        except Exception as e:
            logger.error(f"Error adding trade to analysis queue: {e}")

    async def analyze_orderbook(self, orderbook: OrderBookData):
        """Analyze orderbook for liquidity patterns."""
        try:
            await self.analysis_queue.put({
                'type': 'orderbook',
                'data': orderbook,
                'timestamp': time.time()
            })
        except Exception as e:
            logger.error(f"Error adding orderbook to analysis queue: {e}")

    async def analyze_trades_batch(self, trades: List[ExecutedTrade]):
        """Analyze a batch of trades."""
        try:
            await self.analysis_queue.put({
                'type': 'trades_batch',
                'data': trades,
                'timestamp': time.time()
            })
        except Exception as e:
            logger.error(f"Error adding trades batch to analysis queue: {e}")

    async def _process_analysis_queue(self):
        """Process analysis queue."""
        while self.running:
            try:
                item = await self.analysis_queue.get()
                start_time = time.time()
                
                await self._process_analysis_item(item)
                
                processing_time = time.time() - start_time
                self.performance_monitor.record_metric('analysis_processing_time', processing_time)
                self.analysis_queue.task_done()
                
            except Exception as e:
                logger.error(f"Error processing analysis queue item: {e}")
                await asyncio.sleep(1)

    async def _process_analysis_item(self, item: Dict[str, Any]):
        """Process individual analysis item."""
        try:
            data_type = item['type']
            data = item['data']
            
            if data_type == 'trade':
                await self._analyze_single_trade(data)
            elif data_type == 'orderbook':
                await self._analyze_orderbook(data)
            elif data_type == 'trades_batch':
                await self._analyze_trades_batch(data)
            
            # Update latency
            latency = time.time() - item['timestamp']
            self.performance_monitor.record_metric('analysis_latency', latency)
            
        except Exception as e:
            logger.error(f"Error processing analysis item: {e}")

    async def _analyze_single_trade(self, trade: ExecutedTrade):
        """Analyze a single trade for order blocks."""
        try:
            symbol = trade.symbol
            
            # Check for large/institutional trades
            is_large_trade = trade.volume * trade.price > self.config.order_blocks.institutional_volume_threshold
            is_aggressive = await self._is_aggressive_trade(trade)
            
            if is_large_trade or is_aggressive:
                # Potential order block detected
                order_block = await self._detect_order_block(trade, is_aggressive)
                
                if order_block and order_block.confidence > self.config.order_blocks.confidence_threshold:
                    self.order_blocks[symbol].append(order_block)
                    
                    # Save to database
                    if self.config.database.enabled:
                        await asyncio.get_event_loop().run_in_executor(
                            None, lambda: self.db.order_block_dao.insert_order_block(order_block)
                        )
                    
                    logger.info(f"Order block detected: {symbol} at {order_block.price_level} "
                               f"(confidence: {order_block.confidence:.2f})")
            
            # Update volume profile
            self.volume_profiles[symbol].update_profile([trade])
            
            # Update microstructure
            await self._update_microstructure(symbol, trade)
            
        except Exception as e:
            logger.error(f"Error analyzing single trade: {e}")

    async def _analyze_orderbook(self, orderbook: OrderBookData):
        """Analyze orderbook for liquidity levels."""
        try:
            symbol = orderbook.symbol
            
            # Detect liquidity levels
            liquidity_levels = await self._detect_liquidity_levels(orderbook)
            self.liquidity_levels[symbol] = liquidity_levels
            
            # Update microstructure
            await self._update_microstructure_from_orderbook(symbol, orderbook)
            
        except Exception as e:
            logger.error(f"Error analyzing orderbook: {e}")

    async def _analyze_trades_batch(self, trades: List[ExecutedTrade]):
        """Analyze a batch of trades for volume analysis."""
        try:
            if not trades:
                return
                
            symbol = trades[0].symbol
            
            # Update volume profile
            self.volume_profiles[symbol].update_profile(trades)
            
            # Detect cumulative order blocks
            order_blocks = await self._detect_batch_order_blocks(trades)
            
            for order_block in order_blocks:
                if order_block.confidence > self.config.order_blocks.confidence_threshold:
                    self.order_blocks[symbol].append(order_block)
            
            logger.info(f"Batch analysis: {len(trades)} trades, {len(order_blocks)} order blocks for {symbol}")
            
        except Exception as e:
            logger.error(f"Error analyzing trades batch: {e}")

    async def _detect_order_block(self, trade: ExecutedTrade, is_aggressive: bool) -> Optional[OrderBlock]:
        """Detect order block from a trade."""
        try:
            symbol = trade.symbol
            price_level = trade.price
            volume = trade.volume
            
            # Get recent trades for context
            recent_trades = await self._get_recent_trades(symbol, 300)  # 5 minutes
            
            # Calculate confidence score
            confidence = await self._calculate_order_block_confidence(
                trade, recent_trades, is_aggressive
            )
            
            # Check if this is likely an iceberg order
            is_iceberg = await self._detect_iceberg_order(trade, recent_trades)
            
            # Calculate institutional probability
            institutional_prob = await self._calculate_institutional_probability(trade, recent_trades)
            
            # Calculate market impact
            market_impact = await self._calculate_market_impact(trade, recent_trades)
            
            # Create order block
            order_block = OrderBlock(
                exchange=trade.exchange,
                symbol=symbol,
                price_level=price_level,
                size=volume,
                side=trade.side,
                timestamp=trade.timestamp,
                confidence=confidence,
                is_iceberg=is_iceberg,
                institutional_probability=institutional_prob,
                market_impact=market_impact,
                aggression_score=1.0 if is_aggressive else 0.0,
                order_count=1,
                average_order_size=volume,
                time_window=self.config.order_blocks.time_window
            )
            
            return order_block
            
        except Exception as e:
            logger.error(f"Error detecting order block: {e}")
            return None

    async def _detect_batch_order_blocks(self, trades: List[ExecutedTrade]) -> List[OrderBlock]:
        """Detect order blocks from a batch of trades."""
        order_blocks = []
        
        try:
            if not trades:
                return order_blocks
                
            symbol = trades[0].symbol
            
            # Group trades by price level
            price_groups = defaultdict(list)
            for trade in trades:
                price_groups[round(trade.price, 4)].append(trade)
            
            # Analyze each price group
            for price_level, price_trades in price_groups.items():
                if len(price_trades) >= self.config.order_blocks.iceberg_detection_threshold:
                    total_volume = sum(t.volume for t in price_trades)
                    avg_volume = total_volume / len(price_trades)
                    
                    # Check if this looks like order block activity
                    confidence = await self._calculate_batch_confidence(price_trades)
                    
                    if confidence > 0.3:  # Minimum confidence threshold
                        order_block = OrderBlock(
                            exchange=price_trades[0].exchange,
                            symbol=symbol,
                            price_level=price_level,
                            size=total_volume,
                            side=price_trades[0].side,
                            timestamp=create_timestamp(),
                            confidence=confidence,
                            is_iceberg=await self._detect_batch_iceberg(price_trades),
                            institutional_probability=await self._calculate_batch_institutional_prob(price_trades),
                            order_count=len(price_trades),
                            average_order_size=avg_volume,
                            time_window=self.config.order_blocks.time_window
                        )
                        order_blocks.append(order_block)
                        
        except Exception as e:
            logger.error(f"Error detecting batch order blocks: {e}")
        
        return order_blocks

    async def _detect_liquidity_levels(self, orderbook: OrderBookData) -> List[LiquidityLevel]:
        """Detect significant liquidity levels from orderbook."""
        liquidity_levels = []
        
        try:
            symbol = orderbook.symbol
            
            # Analyze bids
            bid_levels = await self._analyze_orderbook_side(
                orderbook.bids, 'bid', orderbook
            )
            liquidity_levels.extend(bid_levels)
            
            # Analyze asks
            ask_levels = await self._analyze_orderbook_side(
                orderbook.asks, 'ask', orderbook
            )
            liquidity_levels.extend(ask_levels)
            
            # Sort by significance
            liquidity_levels.sort(key=lambda x: x.total_volume, reverse=True)
            
            # Keep only top levels
            liquidity_levels = liquidity_levels[:self.config.order_blocks.max_blocks_per_symbol]
            
        except Exception as e:
            logger.error(f"Error detecting liquidity levels: {e}")
        
        return liquidity_levels

    async def _analyze_orderbook_side(self, levels: List[Any], side: str, orderbook: OrderBookData) -> List[LiquidityLevel]:
        """Analyze one side of the orderbook."""
        significant_levels = []
        
        try:
            total_volume = sum(level.volume for level in levels)
            if total_volume == 0:
                return significant_levels
            
            # Find significant levels (volume > average + std dev)
            volumes = [level.volume for level in levels]
            avg_volume = sum(volumes) / len(volumes)
            std_volume = calculate_standard_deviation(volumes)
            
            for level in levels:
                if level.volume > avg_volume + std_volume:
                    # Calculate depth percentage
                    depth_pct = level.volume / total_volume
                    
                    # Calculate distance from mid price
                    mid_price = (orderbook.bids[0].price + orderbook.asks[0].price) / 2
                    distance_pct = abs(level.price - mid_price) / mid_price
                    
                    # Check if this is a wall (very large liquidity)
                    is_wall = level.volume > self.config.order_blocks.institutional_volume_threshold
                    
                    liquidity_level = LiquidityLevel(
                        price_level=level.price,
                        total_volume=level.volume,
                        order_count=1,  # Estimate
                        average_order_size=level.volume,
                        depth_percentage=depth_pct,
                        distance_from_mid=distance_pct,
                        level_type=side,
                        is_wall=is_wall,
                        wall_threshold=0.05  # 5% of total volume
                    )
                    significant_levels.append(liquidity_level)
                    
        except Exception as e:
            logger.error(f"Error analyzing orderbook side: {e}")
        
        return significant_levels

    async def _is_aggressive_trade(self, trade: ExecutedTrade) -> bool:
        """Check if a trade is aggressive (taking liquidity)."""
        try:
            # Get current orderbook from cache
            cache_key = f"orderbook:{trade.symbol}:{trade.exchange}"
            orderbook_data = self.cache.get(cache_key)
            
            if not orderbook_data:
                return False
                
            if trade.side == OrderSide.BUY:
                # Buy is aggressive if price >= best ask
                best_ask = orderbook_data['asks'][0].price if orderbook_data['asks'] else float('inf')
                return trade.price >= best_ask
            else:
                # Sell is aggressive if price <= best bid
                best_bid = orderbook_data['bids'][0].price if orderbook_data['bids'] else 0
                return trade.price <= best_bid
                
        except Exception:
            return False

    async def _calculate_order_block_confidence(self, trade: ExecutedTrade, recent_trades: List[ExecutedTrade], is_aggressive: bool) -> float:
        """Calculate confidence score for an order block."""
        confidence = 0.0
        
        try:
            # Base confidence from trade size
            size_confidence = min(1.0, trade.volume * trade.price / 100000)  # $100k = 100% confidence
            
            # Aggressiveness bonus
            aggressiveness_bonus = 0.3 if is_aggressive else 0.0
            
            # Volume cluster bonus (similar trades at same price)
            similar_trades = sum(
                1 for t in recent_trades 
                if abs(t.price - trade.price) / trade.price < self.config.order_blocks.price_level_tolerance
                and t.side == trade.side
            )
            cluster_bonus = min(0.3, similar_trades * 0.1)
            
            # Market impact consideration
            impact_factor = 1.0 + (trade.market_impact * 0.5)
            
            confidence = (size_confidence + aggressiveness_bonus + cluster_bonus) * impact_factor
            confidence = clamp_value(confidence, 0, 1)
            
        except Exception as e:
            logger.error(f"Error calculating confidence: {e}")
        
        return confidence

    async def _detect_iceberg_order(self, trade: ExecutedTrade, recent_trades: List[ExecutedTrade]) -> bool:
        """Detect if a trade is part of an iceberg order."""
        try:
            # Check for multiple similar trades at same price level
            similar_trades = [
                t for t in recent_trades 
                if abs(t.price - trade.price) / trade.price < self.config.order_blocks.price_level_tolerance
                and t.side == trade.side
                and abs(t.volume - trade.volume) / trade.volume < self.config.order_blocks.volume_clustering_tolerance
            ]
            
            return len(similar_trades) >= self.config.order_blocks.iceberg_detection_threshold
            
        except Exception:
            return False

    async def _calculate_institutional_probability(self, trade: ExecutedTrade, recent_trades: List[ExecutedTrade]) -> float:
        """Calculate probability that trade is institutional."""
        probability = 0.0
        
        try:
            # Size-based probability
            trade_value = trade.volume * trade.price
            size_prob = min(1.0, trade_value / self.config.order_blocks.institutional_volume_threshold)
            
            # Pattern-based probability (iceberg detection)
            is_iceberg = await self._detect_iceberg_order(trade, recent_trades)
            pattern_prob = 0.7 if is_iceberg else 0.0
            
            # Aggressiveness probability
            is_aggressive = await self._is_aggressive_trade(trade)
            aggressiveness_prob = 0.6 if is_aggressive else 0.0
            
            # Combine probabilities
            probability = max(size_prob, pattern_prob, aggressiveness_prob)
            
        except Exception as e:
            logger.error(f"Error calculating institutional probability: {e}")
        
        return probability

    async def _calculate_market_impact(self, trade: ExecutedTrade, recent_trades: List[ExecutedTrade]) -> float:
        """Calculate market impact of a trade."""
        impact = 0.0
        
        try:
            # Get orderbook data
            cache_key = f"orderbook:{trade.symbol}:{trade.exchange}"
            orderbook_data = self.cache.get(cache_key)
            
            if not orderbook_data:
                return impact
                
            # Calculate available liquidity
            if trade.side == OrderSide.BUY:
                available_liquidity = sum(level.volume for level in orderbook_data['asks'][:5])
            else:
                available_liquidity = sum(level.volume for level in orderbook_data['bids'][:5])
                
            if available_liquidity > 0:
                impact = min(1.0, trade.volume / available_liquidity)
                
        except Exception as e:
            logger.error(f"Error calculating market impact: {e}")
        
        return impact

    async def _update_microstructure(self, symbol: str, trade: ExecutedTrade):
        """Update market microstructure metrics."""
        try:
            micro = self.microstructure[symbol]
            
            # Update trade intensity
            current_time = time.time()
            time_diff = current_time - micro.last_updated
            
            if time_diff > 0:
                micro.trade_intensity = 0.9 * micro.trade_intensity + 0.1 * (1 / time_diff)
            
            # Update large trade ratio
            is_large = trade.volume * trade.price > 50000
            if is_large:
                micro.large_trade_ratio = 0.9 * micro.large_trade_ratio + 0.1 * 1.0
            else:
                micro.large_trade_ratio = 0.9 * micro.large_trade_ratio
                
            micro.last_updated = current_time
            
        except Exception as e:
            logger.error(f"Error updating microstructure: {e}")

    async def _update_microstructure_from_orderbook(self, symbol: str, orderbook: OrderBookData):
        """Update microstructure from orderbook data."""
        try:
            micro = self.microstructure[symbol]
            
            # Calculate spread
            if orderbook.bids and orderbook.asks:
                best_bid = orderbook.bids[0].price
                best_ask = orderbook.asks[0].price
                micro.bid_ask_spread = best_ask - best_bid
                
                # Calculate spread ratio
                mid_price = (best_bid + best_ask) / 2
                if mid_price > 0:
                    micro.spread_ratio = micro.bid_ask_spread / mid_price
            
            # Calculate orderbook imbalance
            if orderbook.bids and orderbook.asks:
                bid_volume = sum(level.volume for level in orderbook.bids[:5])
                ask_volume = sum(level.volume for level in orderbook.asks[:5])
                total_volume = bid_volume + ask_volume
                
                if total_volume > 0:
                    micro.orderbook_imbalance = (bid_volume - ask_volume) / total_volume
            
            # Calculate market depth
            micro.market_depth = self._calculate_market_depth(orderbook)
            
            micro.last_updated = time.time()
            
        except Exception as e:
            logger.error(f"Error updating microstructure from orderbook: {e}")

    def _calculate_market_depth(self, orderbook: OrderBookData, levels: int = 10) -> float:
        """Calculate market depth for given number of levels."""
        try:
            bid_volume = sum(level.volume for level in orderbook.bids[:levels])
            ask_volume = sum(level.volume for level in orderbook.asks[:levels])
            return (bid_volume + ask_volume) / 2
        except Exception:
            return 0.0

    async def _get_recent_trades(self, symbol: str, time_window: int) -> List[ExecutedTrade]:
        """Get recent trades for a symbol."""
        try:
            # Try to get from cache first
            cache_key = f"recent_trades:{symbol}:{time_window}"
            cached_trades = self.cache.get(cache_key)
            
            if cached_trades:
                return cached_trades
                
            # Get from database
            if self.config.database.enabled:
                end_time = time.time()
                start_time = end_time - time_window
                
                trades_data = await asyncio.get_event_loop().run_in_executor(
                    None, lambda: self.db.trade_dao.get_recent_trades(symbol, time_window // 60, 1000)
                )
                
                trades = []
                for trade_data in trades_data:
                    trade = ExecutedTrade(
                        exchange=trade_data['exchange'],
                        exchange_type=ExchangeType[trade_data['exchange_type']],
                        symbol=trade_data['symbol'],
                        price=trade_data['price'],
                        volume=trade_data['volume'],
                        side=OrderSide[trade_data['side']],
                        timestamp=create_timestamp(trade_data['timestamp']),
                        trade_id=trade_data.get('trade_id'),
                        is_institutional=trade_data.get('is_institutional', False),
                        is_large_order=trade_data.get('is_large_order', False)
                    )
                    trades.append(trade)
                
                # Cache for short period
                self.cache.put(cache_key, trades, ttl=10)
                return trades
                
        except Exception as e:
            logger.error(f"Error getting recent trades: {e}")
        
        return []

    async def _periodic_analysis(self):
        """Perform periodic analysis tasks."""
        while self.running:
            try:
                # Cleanup old order blocks
                await self._cleanup_old_order_blocks()
                
                # Perform cross-exchange analysis
                await self._perform_cross_exchange_analysis()
                
                # Log analysis statistics
                await self._log_analysis_statistics()
                
                await asyncio.sleep(60)  # Run every minute
                
            except Exception as e:
                logger.error(f"Error in periodic analysis: {e}")
                await asyncio.sleep(30)

    async def _cleanup_old_order_blocks(self):
        """Cleanup old order blocks."""
        try:
            current_time = time.time()
            
            for symbol, blocks in self.order_blocks.items():
                # Remove blocks older than time window
                self.order_blocks[symbol] = [
                    block for block in blocks 
                    if current_time - block.timestamp.value < self.config.order_blocks.time_window
                ]
                
        except Exception as e:
            logger.error(f"Error cleaning up old order blocks: {e}")

    async def _perform_cross_exchange_analysis(self):
        """Perform cross-exchange order flow analysis."""
        try:
            # This would analyze order blocks across different exchanges
            # to find arbitrage opportunities or market-wide patterns
            pass
            
        except Exception as e:
            logger.error(f"Error in cross-exchange analysis: {e}")

    async def _log_analysis_statistics(self):
        """Log analysis statistics."""
        try:
            total_blocks = sum(len(blocks) for blocks in self.order_blocks.values())
            total_liquidity_levels = sum(len(levels) for levels in self.liquidity_levels.values())
            
            logger.info(
                f"Order Flow Analysis - "
                f"Blocks: {total_blocks}, "
                f"Liquidity Levels: {total_liquidity_levels}, "
                f"Queue: {self.analysis_queue.qsize()}"
            )
            
        except Exception as e:
            logger.error(f"Error logging analysis statistics: {e}")

    async def _cleanup_old_data(self):
        """Cleanup old data."""
        while self.running:
            try:
                # Cleanup old volume profiles (older than 24 hours)
                current_time = time.time()
                for symbol, profile in list(self.volume_profiles.items()):
                    if current_time - profile.last_updated > 86400:
                        del self.volume_profiles[symbol]
                
                # Cleanup cache
                self.cache.cleanup_expired()
                
                await asyncio.sleep(300)  # Run every 5 minutes
                
            except Exception as e:
                logger.error(f"Error in data cleanup: {e}")
                await asyncio.sleep(60)

    def get_order_blocks(self, symbol: str, min_confidence: float = 0.5) -> List[OrderBlock]:
        """Get order blocks for a symbol with minimum confidence."""
        blocks = self.order_blocks.get(symbol, [])
        return [block for block in blocks if block.confidence >= min_confidence]

    def get_liquidity_levels(self, symbol: str) -> List[LiquidityLevel]:
        """Get liquidity levels for a symbol."""
        return self.liquidity_levels.get(symbol, [])

    def get_volume_profile(self, symbol: str) -> Optional[VolumeProfile]:
        """Get volume profile for a symbol."""
        return self.volume_profiles.get(symbol)

    def get_microstructure(self, symbol: str) -> Optional[MarketMicrostructure]:
        """Get market microstructure for a symbol."""
        return self.microstructure.get(symbol)

    async def shutdown(self):
        """Shutdown order flow analyzer."""
        logger.info("Shutting down Order Flow Analyzer...")
        self.running = False
        
        # Cancel background tasks
        for task in self.background_tasks:
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass
        
        # Clear all data
        self.order_blocks.clear()
        self.liquidity_levels.clear()
        self.volume_profiles.clear()
        self.microstructure.clear()
        self.cache.clear()
        
        logger.info("Order Flow Analyzer shut down successfully")

# ---------------------------
# Global Order Flow Analyzer
# ---------------------------

# Global analyzer instance
_order_flow_analyzer = None

async def get_order_flow_analyzer() -> OrderFlowAnalyzer:
    """Get the global order flow analyzer instance."""
    global _order_flow_analyzer
    if _order_flow_analyzer is None:
        _order_flow_analyzer = OrderFlowAnalyzer()
        await _order_flow_analyzer.initialize()
    return _order_flow_analyzer

async def shutdown_order_flow_analyzer():
    """Shutdown the global order flow analyzer."""
    global _order_flow_analyzer
    if _order_flow_analyzer:
        await _order_flow_analyzer.shutdown()
        _order_flow_analyzer = None

# Example usage
if __name__ == "__main__":
    async def example_usage():
        """Example usage of the order flow analyzer."""
        try:
            # Get analyzer
            analyzer = await get_order_flow_analyzer()

            # Create a sample trade
            sample_trade = ExecutedTrade(
                exchange="binance",
                exchange_type=ExchangeType.CENTRALIZED,
                symbol="BTC/USDT",
                price=50000.0,
                volume=2.0,
                side=OrderSide.BUY,
                timestamp=create_timestamp(),
                trade_id="test_trade_001",
                is_institutional=True
            )

            # Analyze the trade
            await analyzer.analyze_trade(sample_trade)

            # Get results
            blocks = analyzer.get_order_blocks("BTC/USDT")
            print(f"Found {len(blocks)} order blocks for BTC/USDT")

            # Wait for processing
            await asyncio.sleep(2)
            
        except Exception as e:
            logger.error(f"Example usage error: {e}")
        finally:
            await shutdown_order_flow_analyzer()

    # Run example
    asyncio.run(example_usage())
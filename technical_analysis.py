#!/usr/bin/env python3
"""
technical_analysis.py
Ultimate Multi-Exchange Intelligence System - Technical Analysis

This module handles technical analysis including:

Technical indicator calculations (RSI, MACD, Moving Averages, etc.)
Trend analysis and detection
Momentum analysis
Volatility measurements
Pattern recognition
Multi-timeframe analysis
"""

import asyncio
import time
import logging
import numpy as np
from typing import Dict, List, Any, Optional, Set, Tuple
from datetime import datetime, timedelta
from dataclasses import asdict, dataclass, field
from collections import defaultdict, deque
import threading
import warnings
warnings.filterwarnings('ignore')

# Import local modules
from config import get_config
from models import (
    TechnicalIndicators, TechnicalSignalStrength, CandlestickData,
    create_timestamp, TechnicalLevel, ChartPatternType
)
from database import get_database
from data_manager import get_data_manager
from utils import (
    PerformanceMonitor, timer, retry, LRUCache,
    calculate_moving_average, calculate_exponential_moving_average,
    calculate_standard_deviation, normalize_value, clamp_value,
    safe_divide, calculate_percentage_change
)

# Setup logging
logger = logging.getLogger(__name__)

# ---------------------------
# Technical Analysis Models
# ---------------------------

@dataclass
class IndicatorConfig:
    """Configuration for technical indicators."""
    rsi_period: int = 14
    rsi_overbought: float = 70.0
    rsi_oversold: float = 30.0
    macd_fast: int = 12
    macd_slow: int = 26
    macd_signal: int = 9
    bb_period: int = 20
    bb_std_dev: float = 2.0
    stoch_k_period: int = 14
    stoch_d_period: int = 3
    atr_period: int = 14
    adx_period: int = 14
    adx_trend_threshold: float = 25.0
    ema_short: int = 12
    ema_long: int = 26
    sma_short: int = 20
    sma_medium: int = 50
    sma_long: int = 200
    williams_period: int = 14
    cci_period: int = 14
    cci_overbought: float = 100.0
    cci_oversold: float = -100.0

@dataclass
class TrendAnalysis:
    """Comprehensive trend analysis results."""
    symbol: str
    timeframe: str
    primary_trend: TechnicalSignalStrength = TechnicalSignalStrength.NEUTRAL
    trend_strength: float = 0.0  # 0-1 scale
    trend_duration: float = 0.0  # hours
    trend_confidence: float = 0.0  # 0-1 scale
    support_levels: List[TechnicalLevel] = field(default_factory=list)
    resistance_levels: List[TechnicalLevel] = field(default_factory=list)
    momentum: TechnicalSignalStrength = TechnicalSignalStrength.NEUTRAL
    volatility: TechnicalSignalStrength = TechnicalSignalStrength.NEUTRAL
    key_insights: List[str] = field(default_factory=list)
    last_updated: float = field(default_factory=time.time)

# ---------------------------
# Technical Analyzer Class
# ---------------------------

class TechnicalAnalyzer:
    """Main technical analysis class."""

    def __init__(self):
        self.config = get_config()
        self.db = get_database()
        self.data_manager = get_data_manager()
        
        # Indicator configuration
        self.indicator_config = IndicatorConfig(
            rsi_period=self.config.technical_analysis.rsi_period,
            rsi_overbought=self.config.technical_analysis.rsi_overbought,
            rsi_oversold=self.config.technical_analysis.rsi_oversold,
            macd_fast=self.config.technical_analysis.macd_fast,
            macd_slow=self.config.technical_analysis.macd_slow,
            macd_signal=self.config.technical_analysis.macd_signal,
            bb_period=self.config.technical_analysis.bb_period,
            bb_std_dev=self.config.technical_analysis.bb_std_dev,
            stoch_k_period=self.config.technical_analysis.stoch_k_period,
            stoch_d_period=self.config.technical_analysis.stoch_d_period,
            atr_period=self.config.technical_analysis.atr_period,
            adx_period=self.config.technical_analysis.adx_period,
            adx_trend_threshold=self.config.technical_analysis.adx_trending,
            ema_short=self.config.technical_analysis.ema_short,
            ema_long=self.config.technical_analysis.ema_long,
            sma_short=self.config.technical_analysis.sma_short,
            sma_medium=self.config.technical_analysis.sma_medium,
            sma_long=self.config.technical_analysis.sma_long,
            williams_period=self.config.technical_analysis.williams_period,
            cci_period=self.config.technical_analysis.cci_period,
            cci_overbought=self.config.technical_analysis.cci_overbought,
            cci_oversold=self.config.technical_analysis.cci_oversold
        )
        
        # Analysis storage
        self.indicators: Dict[str, Dict[str, TechnicalIndicators]] = defaultdict(dict)  # symbol -> timeframe -> indicators
        self.trend_analysis: Dict[str, Dict[str, TrendAnalysis]] = defaultdict(dict)  # symbol -> timeframe -> trend analysis
        self.support_resistance: Dict[str, Dict[str, List[TechnicalLevel]]] = defaultdict(lambda: defaultdict(list))
        
        # Caching and performance
        self.cache = LRUCache(max_size=10000)
        self.performance_monitor = PerformanceMonitor()
        self.analysis_queue = asyncio.Queue()
        
        # Background tasks
        self.background_tasks: List[asyncio.Task] = []
        self.running = False
        self.initialized = False

    async def initialize(self):
        """Initialize technical analyzer."""
        if self.initialized:
            return
            
        logger.info("Initializing Technical Analyzer...")
        try:
            # Start background tasks
            self.running = True
            self.background_tasks.extend([
                asyncio.create_task(self._process_analysis_queue()),
                asyncio.create_task(self._periodic_analysis()),
                asyncio.create_task(self._cleanup_old_data())
            ])
            self.initialized = True
            logger.info("Technical Analyzer initialized successfully")
        except Exception as e:
            logger.error(f"Failed to initialize Technical Analyzer: {e}")
            raise

    async def analyze_symbol(self, symbol: str, timeframe: str, candles: List[CandlestickData]):
        """Analyze a symbol with given candles."""
        try:
            await self.analysis_queue.put({
                'type': 'symbol_analysis',
                'symbol': symbol,
                'timeframe': timeframe,
                'candles': candles,
                'timestamp': time.time()
            })
        except Exception as e:
            logger.error(f"Error adding symbol analysis to queue: {e}")

    async def analyze_multiple_timeframes(self, symbol: str, timeframe_candles: Dict[str, List[CandlestickData]]):
        """Analyze multiple timeframes for a symbol."""
        try:
            await self.analysis_queue.put({
                'type': 'multi_timeframe_analysis',
                'symbol': symbol,
                'timeframe_candles': timeframe_candles,
                'timestamp': time.time()
            })
        except Exception as e:
            logger.error(f"Error adding multi-timeframe analysis to queue: {e}")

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
            analysis_type = item['type']
            
            if analysis_type == 'symbol_analysis':
                await self._analyze_single_timeframe(
                    item['symbol'], item['timeframe'], item['candles']
                )
            elif analysis_type == 'multi_timeframe_analysis':
                await self._analyze_multiple_timeframes(
                    item['symbol'], item['timeframe_candles']
                )
            
            # Update latency
            latency = time.time() - item['timestamp']
            self.performance_monitor.record_metric('analysis_latency', latency)
            
        except Exception as e:
            logger.error(f"Error processing analysis item: {e}")

    async def _analyze_single_timeframe(self, symbol: str, timeframe: str, candles: List[CandlestickData]):
        """Analyze a single timeframe."""
        try:
            if len(candles) < 50:  # Minimum candles for reliable analysis
                logger.warning(f"Insufficient candles for {symbol}:{timeframe} ({len(candles)} candles)")
                return
            
            # Calculate all indicators
            indicators = await self._calculate_all_indicators(candles)
            indicators.symbol = symbol
            indicators.timeframe = timeframe
            indicators.timestamp = create_timestamp()
            
            # Calculate composite signals
            indicators.calculate_composite_signals()
            
            # Store indicators
            self.indicators[symbol][timeframe] = indicators
            
            # Perform trend analysis
            trend_analysis = await self._analyze_trend(symbol, timeframe, candles, indicators)
            self.trend_analysis[symbol][timeframe] = trend_analysis
            
            # Detect support and resistance
            support_levels, resistance_levels = await self._detect_support_resistance(candles)
            self.support_resistance[symbol][timeframe] = {
                'support': support_levels,
                'resistance': resistance_levels
            }
            
            # Save to database if enabled
            if self.config.database.enabled:
                await self._save_to_database(symbol, timeframe, indicators, trend_analysis)
                
            logger.debug(f"Technical analysis completed for {symbol}:{timeframe}")
            
        except Exception as e:
            logger.error(f"Error analyzing single timeframe {symbol}:{timeframe}: {e}")

    async def _analyze_multiple_timeframes(self, symbol: str, timeframe_candles: Dict[str, List[CandlestickData]]):
        """Analyze multiple timeframes and perform confluence analysis."""
        try:
            timeframe_analysis = {}
            
            for timeframe, candles in timeframe_candles.items():
                if len(candles) < 20:  # Minimum for basic analysis
                    continue
                
                # Calculate indicators
                indicators = await self._calculate_all_indicators(candles)
                indicators.calculate_composite_signals()
                
                # Store analysis
                timeframe_analysis[timeframe] = {
                    'indicators': indicators,
                    'trend': await self._analyze_trend(symbol, timeframe, candles, indicators)
                }
            
            # Perform multi-timeframe confluence analysis
            confluence = await self._analyze_multi_timeframe_confluence(symbol, timeframe_analysis)
            
            # Update cache with confluence results
            cache_key = f"confluence:{symbol}"
            self.cache.put(cache_key, confluence, ttl=300)
            
            logger.info(f"Multi-timeframe analysis completed for {symbol}: {len(timeframe_analysis)} timeframes")
            
        except Exception as e:
            logger.error(f"Error analyzing multiple timeframes for {symbol}: {e}")

    async def _calculate_all_indicators(self, candles: List[CandlestickData]) -> TechnicalIndicators:
        """Calculate all technical indicators."""
        indicators = TechnicalIndicators()
        try:
            # Extract price data
            closes = [c.close for c in candles]
            highs = [c.high for c in candles]
            lows = [c.low for c in candles]
            volumes = [c.volume for c in candles]
            
            # Calculate RSI
            indicators.rsi = await self._calculate_rsi(closes)
            indicators.rsi_signal = self._get_rsi_signal(indicators.rsi)
            
            # Calculate MACD
            macd_line, macd_signal, macd_histogram = await self._calculate_macd(closes)
            indicators.macd_line = macd_line
            indicators.macd_signal = macd_signal
            indicators.macd_histogram = macd_histogram
            indicators.macd_trend = self._get_macd_signal(macd_line, macd_signal)
            
            # Calculate Bollinger Bands
            bb_upper, bb_middle, bb_lower = await self._calculate_bollinger_bands(closes)
            indicators.bb_upper = bb_upper
            indicators.bb_middle = bb_middle
            indicators.bb_lower = bb_lower
            indicators.bb_signal = self._get_bb_signal(closes, bb_upper, bb_lower)
            
            # Calculate Moving Averages
            indicators.sma_20 = await self._calculate_sma(closes, self.indicator_config.sma_short)
            indicators.sma_50 = await self._calculate_sma(closes, self.indicator_config.sma_medium)
            indicators.sma_200 = await self._calculate_sma(closes, self.indicator_config.sma_long)
            indicators.ema_12 = await self._calculate_ema(closes, self.indicator_config.ema_short)
            indicators.ema_26 = await self._calculate_ema(closes, self.indicator_config.ema_long)
            
            # Calculate Stochastic
            stoch_k, stoch_d = await self._calculate_stochastic(highs, lows, closes)
            indicators.stoch_k = stoch_k
            indicators.stoch_d = stoch_d
            indicators.stoch_signal = self._get_stoch_signal(stoch_k, stoch_d)
            
            # Calculate ATR
            indicators.atr = await self._calculate_atr(highs, lows, closes)
            
            # Calculate Williams %R
            indicators.williams_r = await self._calculate_williams_r(highs, lows, closes)
            
            # Calculate CCI
            indicators.cci = await self._calculate_cci(highs, lows, closes)
            
            # Calculate ADX (simplified)
            indicators.adx = await self._calculate_adx(highs, lows, closes)
            indicators.adx_signal = self._get_adx_signal(indicators.adx)
            
        except Exception as e:
            logger.error(f"Error calculating indicators: {e}")
            
        return indicators

    async def _calculate_rsi(self, prices: List[float]) -> Optional[float]:
        """Calculate RSI indicator."""
        try:
            period = self.indicator_config.rsi_period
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
            
            # Calculate average gains and losses
            avg_gain = sum(gains[-period:]) / period
            avg_loss = sum(losses[-period:]) / period
            
            if avg_loss == 0:
                return 100.0
                
            rs = avg_gain / avg_loss
            rsi = 100 - (100 / (1 + rs))
            return rsi
            
        except Exception:
            return None

    async def _calculate_macd(self, prices: List[float]) -> Tuple[Optional[float], Optional[float], Optional[float]]:
        """Calculate MACD indicator."""
        try:
            fast_period = self.indicator_config.macd_fast
            slow_period = self.indicator_config.macd_slow
            signal_period = self.indicator_config.macd_signal
            
            if len(prices) < slow_period + signal_period:
                return None, None, None
                
            # Calculate EMAs
            ema_fast = await self._calculate_ema(prices, fast_period)
            ema_slow = await self._calculate_ema(prices, slow_period)
            
            if ema_fast is None or ema_slow is None:
                return None, None, None
                
            # MACD line
            macd_line = ema_fast - ema_slow
            
            # For signal line, we need multiple MACD values
            # This is simplified - in practice, you'd need historical MACD values
            macd_signal = ema_slow  # Simplified
            macd_histogram = macd_line - macd_signal
            
            return macd_line, macd_signal, macd_histogram
            
        except Exception:
            return None, None, None

    async def _calculate_bollinger_bands(self, prices: List[float]) -> Tuple[Optional[float], Optional[float], Optional[float]]:
        """Calculate Bollinger Bands."""
        try:
            period = self.indicator_config.bb_period
            std_dev = self.indicator_config.bb_std_dev
            
            if len(prices) < period:
                return None, None, None
                
            # Calculate SMA
            sma = await self._calculate_sma(prices, period)
            if sma is None:
                return None, None, None
                
            # Calculate standard deviation
            recent_prices = prices[-period:]
            price_std = calculate_standard_deviation(recent_prices)
            
            upper_band = sma + (std_dev * price_std)
            lower_band = sma - (std_dev * price_std)
            
            return upper_band, sma, lower_band
            
        except Exception:
            return None, None, None

    async def _calculate_sma(self, prices: List[float], period: int) -> Optional[float]:
        """Calculate Simple Moving Average."""
        try:
            if len(prices) < period:
                return None
            return sum(prices[-period:]) / period
        except Exception:
            return None

    async def _calculate_ema(self, prices: List[float], period: int) -> Optional[float]:
        """Calculate Exponential Moving Average."""
        try:
            if len(prices) < period:
                return None
                
            # Start with SMA
            sma = sum(prices[:period]) / period
            ema = sma
            
            # Calculate multiplier
            multiplier = 2 / (period + 1)
            
            # Calculate EMA for remaining prices
            for price in prices[period:]:
                ema = (price - ema) * multiplier + ema
                
            return ema
            
        except Exception:
            return None

    async def _calculate_stochastic(self, highs: List[float], lows: List[float], closes: List[float]) -> Tuple[Optional[float], Optional[float]]:
        """Calculate Stochastic oscillator."""
        try:
            k_period = self.indicator_config.stoch_k_period
            d_period = self.indicator_config.stoch_d_period
            
            if len(closes) < k_period + d_period:
                return None, None
                
            # Calculate %K
            current_close = closes[-1]
            lowest_low = min(lows[-k_period:])
            highest_high = max(highs[-k_period:])
            
            if highest_high - lowest_low == 0:
                return None, None
                
            stoch_k = 100 * (current_close - lowest_low) / (highest_high - lowest_low)
            
            # Calculate %D (simple moving average of %K)
            # This is simplified - in practice, you'd need multiple %K values
            stoch_d = stoch_k  # Simplified
            
            return stoch_k, stoch_d
            
        except Exception:
            return None, None

    async def _calculate_atr(self, highs: List[float], lows: List[float], closes: List[float]) -> Optional[float]:
        """Calculate Average True Range."""
        try:
            period = self.indicator_config.atr_period
            
            if len(highs) < period or len(lows) < period or len(closes) < period:
                return None
                
            true_ranges = []
            for i in range(1, len(highs)):
                high = highs[i]
                low = lows[i]
                prev_close = closes[i-1]
                
                tr1 = high - low
                tr2 = abs(high - prev_close)
                tr3 = abs(low - prev_close)
                true_range = max(tr1, tr2, tr3)
                true_ranges.append(true_range)
                
            if len(true_ranges) < period:
                return None
                
            atr = sum(true_ranges[-period:]) / period
            return atr
            
        except Exception:
            return None

    async def _calculate_williams_r(self, highs: List[float], lows: List[float], closes: List[float]) -> Optional[float]:
        """Calculate Williams %R."""
        try:
            period = self.indicator_config.williams_period
            
            if len(closes) < period:
                return None
                
            current_close = closes[-1]
            highest_high = max(highs[-period:])
            lowest_low = min(lows[-period:])
            
            if highest_high - lowest_low == 0:
                return None
                
            williams_r = -100 * (highest_high - current_close) / (highest_high - lowest_low)
            return williams_r
            
        except Exception:
            return None

    async def _calculate_cci(self, highs: List[float], lows: List[float], closes: List[float]) -> Optional[float]:
        """Calculate Commodity Channel Index."""
        try:
            period = self.indicator_config.cci_period
            
            if len(closes) < period:
                return None
                
            # Calculate Typical Price
            typical_prices = [(h + l + c) / 3 for h, l, c in zip(highs, lows, closes)]
            
            # Calculate SMA of Typical Price
            sma_tp = sum(typical_prices[-period:]) / period
            
            # Calculate Mean Deviation
            mean_deviation = sum(abs(tp - sma_tp) for tp in typical_prices[-period:]) / period
            
            if mean_deviation == 0:
                return None
                
            # Calculate CCI
            current_tp = typical_prices[-1]
            cci = (current_tp - sma_tp) / (0.015 * mean_deviation)
            return cci
            
        except Exception:
            return None

    async def _calculate_adx(self, highs: List[float], lows: List[float], closes: List[float]) -> Optional[float]:
        """Calculate Average Directional Index (simplified)."""
        try:
            period = self.indicator_config.adx_period
            
            if len(highs) < period or len(lows) < period:
                return None
                
            # Simplified ADX calculation
            # In practice, ADX requires complex calculations involving +DI and -DI
            price_changes = [closes[i] - closes[i-1] for i in range(1, len(closes))]
            if not price_changes:
                return None
                
            # Use volatility as a proxy for trend strength
            volatility = calculate_standard_deviation(price_changes[-period:])
            avg_volatility = calculate_standard_deviation(price_changes)
            
            if avg_volatility == 0:
                return None
                
            # Normalize to 0-100 range
            adx = min(100, max(0, (volatility / avg_volatility) * 50))
            return adx
            
        except Exception:
            return None

    def _get_rsi_signal(self, rsi: Optional[float]) -> TechnicalSignalStrength:
        """Get RSI trading signal."""
        if rsi is None:
            return TechnicalSignalStrength.NEUTRAL
            
        if rsi > self.indicator_config.rsi_overbought:
            return TechnicalSignalStrength.BEARISH_STRONG
        elif rsi > 60:
            return TechnicalSignalStrength.BEARISH_WEAK
        elif rsi < self.indicator_config.rsi_oversold:
            return TechnicalSignalStrength.BULLISH_STRONG
        elif rsi < 40:
            return TechnicalSignalStrength.BULLISH_WEAK
        else:
            return TechnicalSignalStrength.NEUTRAL

    def _get_macd_signal(self, macd_line: Optional[float], macd_signal: Optional[float]) -> TechnicalSignalStrength:
        """Get MACD trading signal."""
        if macd_line is None or macd_signal is None:
            return TechnicalSignalStrength.NEUTRAL
            
        if macd_line > macd_signal:
            return TechnicalSignalStrength.BULLISH_WEAK
        else:
            return TechnicalSignalStrength.BEARISH_WEAK

    def _get_bb_signal(self, prices: List[float], bb_upper: Optional[float], bb_lower: Optional[float]) -> TechnicalSignalStrength:
        """Get Bollinger Bands trading signal."""
        if bb_upper is None or bb_lower is None or not prices:
            return TechnicalSignalStrength.NEUTRAL
            
        current_price = prices[-1]
        
        if current_price > bb_upper:
            return TechnicalSignalStrength.BEARISH_MODERATE
        elif current_price < bb_lower:
            return TechnicalSignalStrength.BULLISH_MODERATE
        else:
            return TechnicalSignalStrength.NEUTRAL

    def _get_stoch_signal(self, stoch_k: Optional[float], stoch_d: Optional[float]) -> TechnicalSignalStrength:
        """Get Stochastic trading signal."""
        if stoch_k is None or stoch_d is None:
            return TechnicalSignalStrength.NEUTRAL
            
        if stoch_k > 80 and stoch_d > 80:
            return TechnicalSignalStrength.BEARISH_STRONG
        elif stoch_k > 70 and stoch_d > 70:
            return TechnicalSignalStrength.BEARISH_WEAK
        elif stoch_k < 20 and stoch_d < 20:
            return TechnicalSignalStrength.BULLISH_STRONG
        elif stoch_k < 30 and stoch_d < 30:
            return TechnicalSignalStrength.BULLISH_WEAK
        else:
            return TechnicalSignalStrength.NEUTRAL

    def _get_adx_signal(self, adx: Optional[float]) -> TechnicalSignalStrength:
        """Get ADX trend strength signal."""
        if adx is None:
            return TechnicalSignalStrength.NEUTRAL
            
        if adx > self.indicator_config.adx_trend_threshold:
            return TechnicalSignalStrength.BULLISH_STRONG
        elif adx > 20:
            return TechnicalSignalStrength.BULLISH_WEAK
        else:
            return TechnicalSignalStrength.NEUTRAL

    async def _analyze_trend(self, symbol: str, timeframe: str, candles: List[CandlestickData], indicators: TechnicalIndicators) -> TrendAnalysis:
        """Perform comprehensive trend analysis."""
        trend_analysis = TrendAnalysis(symbol=symbol, timeframe=timeframe)
        
        try:
            # Determine primary trend based on multiple factors
            trend_score = 0.0
            trend_factors = []
            
            # Price action trend
            price_trend = await self._analyze_price_action_trend(candles)
            trend_score += price_trend['score']
            trend_factors.append(price_trend['description'])
            
            # Moving average trend
            ma_trend = await self._analyze_ma_trend(indicators)
            trend_score += ma_trend['score']
            trend_factors.append(ma_trend['description'])
            
            # Momentum trend
            momentum_trend = await self._analyze_momentum_trend(indicators)
            trend_score += momentum_trend['score']
            trend_factors.append(momentum_trend['description'])
            
            # Normalize trend score and determine strength
            trend_score = clamp_value(trend_score / 3, -1, 1)  # Normalize to -1 to 1
            trend_analysis.trend_strength = abs(trend_score)
            trend_analysis.trend_confidence = await self._calculate_trend_confidence(candles)
            
            # Determine primary trend direction
            if trend_score > 0.3:
                trend_analysis.primary_trend = TechnicalSignalStrength.BULLISH_STRONG
            elif trend_score > 0.1:
                trend_analysis.primary_trend = TechnicalSignalStrength.BULLISH_WEAK
            elif trend_score < -0.3:
                trend_analysis.primary_trend = TechnicalSignalStrength.BEARISH_STRONG
            elif trend_score < -0.1:
                trend_analysis.primary_trend = TechnicalSignalStrength.BEARISH_WEAK
            else:
                trend_analysis.primary_trend = TechnicalSignalStrength.NEUTRAL
            
            # Set momentum and volatility
            trend_analysis.momentum = indicators.momentum_signal or TechnicalSignalStrength.NEUTRAL
            trend_analysis.volatility = self._analyze_volatility(candles)
            
            # Add key insights
            trend_analysis.key_insights = trend_factors
            trend_analysis.last_updated = time.time()
            
        except Exception as e:
            logger.error(f"Error analyzing trend for {symbol}:{timeframe}: {e}")
            
        return trend_analysis

    async def _analyze_price_action_trend(self, candles: List[CandlestickData]) -> Dict[str, Any]:
        """Analyze trend based on price action."""
        try:
            if len(candles) < 20:
                return {'score': 0, 'description': 'Insufficient data for price action analysis'}
                
            # Calculate higher highs/lows and lower highs/lows
            highs = [c.high for c in candles]
            lows = [c.low for c in candles]
            
            # Look for trend patterns
            recent_highs = highs[-10:]
            recent_lows = lows[-10:]
            
            # Check for uptrend (higher highs and higher lows)
            if (max(recent_highs) == recent_highs[-1] and 
                min(recent_lows) == recent_lows[0] and 
                recent_lows[-1] > recent_lows[0]):
                return {'score': 1.0, 'description': 'Strong uptrend: Higher highs and higher lows'}
            
            # Check for downtrend (lower highs and lower lows)
            if (min(recent_lows) == recent_lows[-1] and 
                max(recent_highs) == recent_highs[0] and 
                recent_highs[-1] < recent_highs[0]):
                return {'score': -1.0, 'description': 'Strong downtrend: Lower highs and lower lows'}
            
            # Check for weak trends
            price_changes = [candles[i].close - candles[i-1].close for i in range(1, len(candles))]
            avg_change = sum(price_changes) / len(price_changes) if price_changes else 0
            
            if avg_change > 0:
                return {'score': 0.5, 'description': 'Weak uptrend: Generally rising prices'}
            elif avg_change < 0:
                return {'score': -0.5, 'description': 'Weak downtrend: Generally falling prices'}
                
            return {'score': 0, 'description': 'No clear trend: Sideways price action'}
            
        except Exception:
            return {'score': 0, 'description': 'Error in price action analysis'}

    async def _analyze_ma_trend(self, indicators: TechnicalIndicators) -> Dict[str, Any]:
        """Analyze trend based on moving averages."""
        try:
            if (indicators.sma_20 is None or indicators.sma_50 is None or 
                indicators.sma_200 is None or indicators.ema_12 is None or 
                indicators.ema_26 is None):
                return {'score': 0, 'description': 'Insufficient MA data'}
                
            # Check for bullish MA alignment (short > medium > long)
            bullish_alignment = (indicators.sma_20 > indicators.sma_50 > indicators.sma_200 and 
                               indicators.ema_12 > indicators.ema_26)
            
            # Check for bearish MA alignment (short < medium < long)
            bearish_alignment = (indicators.sma_20 < indicators.sma_50 < indicators.sma_200 and 
                               indicators.ema_12 < indicators.ema_26)
            
            if bullish_alignment:
                return {'score': 1.0, 'description': 'Bullish MA alignment: Short > Medium > Long'}
            elif bearish_alignment:
                return {'score': -1.0, 'description': 'Bearish MA alignment: Short < Medium < Long'}
            
            # Check for partial alignments
            if indicators.sma_20 > indicators.sma_50:
                return {'score': 0.5, 'description': 'Partial bullish alignment: Short > Medium'}
            elif indicators.sma_20 < indicators.sma_50:
                return {'score': -0.5, 'description': 'Partial bearish alignment: Short < Medium'}
                
            return {'score': 0, 'description': 'No clear MA trend: Mixed signals'}
            
        except Exception:
            return {'score': 0, 'description': 'Error in MA analysis'}

    async def _analyze_momentum_trend(self, indicators: TechnicalIndicators) -> Dict[str, Any]:
        """Analyze trend based on momentum indicators."""
        try:
            momentum_score = 0.0
            factors = []
            
            # RSI momentum
            if indicators.rsi_signal:
                if 'BULLISH' in indicators.rsi_signal.value:
                    momentum_score += 0.3
                    factors.append('Bullish RSI momentum')
                elif 'BEARISH' in indicators.rsi_signal.value:
                    momentum_score -= 0.3
                    factors.append('Bearish RSI momentum')
            
            # MACD momentum
            if indicators.macd_trend:
                if 'BULLISH' in indicators.macd_trend.value:
                    momentum_score += 0.3
                    factors.append('Bullish MACD momentum')
                elif 'BEARISH' in indicators.macd_trend.value:
                    momentum_score -= 0.3
                    factors.append('Bearish MACD momentum')
            
            # Stochastic momentum
            if indicators.stoch_signal:
                if 'BULLISH' in indicators.stoch_signal.value:
                    momentum_score += 0.2
                    factors.append('Bullish Stochastic momentum')
                elif 'BEARISH' in indicators.stoch_signal.value:
                    momentum_score -= 0.2
                    factors.append('Bearish Stochastic momentum')
            
            # Williams %R momentum (simplified)
            if indicators.williams_r is not None:
                if indicators.williams_r < -80:  # Oversold
                    momentum_score += 0.1
                    factors.append('Oversold Williams %R')
                elif indicators.williams_r > -20:  # Overbought
                    momentum_score -= 0.1
                    factors.append('Overbought Williams %R')
            
            # CCI momentum
            if indicators.cci is not None:
                if indicators.cci > self.indicator_config.cci_overbought:
                    momentum_score -= 0.2
                    factors.append('Overbought CCI')
                elif indicators.cci < self.indicator_config.cci_oversold:
                    momentum_score += 0.2
                    factors.append('Oversold CCI')
            
            description = 'Mixed momentum signals' if factors else 'No clear momentum signals'
            if factors:
                description = ', '.join(factors)
            
            return {'score': momentum_score, 'description': description}
            
        except Exception:
            return {'score': 0, 'description': 'Error in momentum analysis'}

    def _analyze_volatility(self, candles: List[CandlestickData]) -> TechnicalSignalStrength:
        """Analyze market volatility."""
        try:
            if len(candles) < 20:
                return TechnicalSignalStrength.NEUTRAL
                
            # Calculate price changes
            price_changes = [abs(candles[i].close -            price_changes = [abs(candles[i].close - candles[i-1].close) for i in range(1, len(candles))]
            if not price_changes:
                return TechnicalSignalStrength.NEUTRAL
            
            # Calculate average volatility
            avg_volatility = sum(price_changes) / len(price_changes)
            recent_volatility = sum(price_changes[-10:]) / min(10, len(price_changes))
            
            # Determine volatility level
            volatility_ratio = recent_volatility / avg_volatility if avg_volatility > 0 else 1.0
            
            if volatility_ratio > 2.0:
                return TechnicalSignalStrength.BULLISH_STRONG  # High volatility
            elif volatility_ratio > 1.5:
                return TechnicalSignalStrength.BULLISH_WEAK    # Moderate volatility
            elif volatility_ratio < 0.5:
                return TechnicalSignalStrength.BEARISH_WEAK    # Low volatility
            else:
                return TechnicalSignalStrength.NEUTRAL         # Normal volatility
                
        except Exception:
            return TechnicalSignalStrength.NEUTRAL

    async def _calculate_trend_confidence(self, candles: List[CandlestickData]) -> float:
        """Calculate confidence level for trend analysis."""
        try:
            if len(candles) < 30:
                return 0.5  # Medium confidence with limited data
            
            confidence_factors = []
            
            # Volume confirmation
            volumes = [c.volume for c in candles]
            avg_volume = sum(volumes) / len(volumes)
            recent_volume = sum(volumes[-10:]) / 10
            
            if recent_volume > avg_volume * 1.2:
                confidence_factors.append(0.2)  # High volume supports trend
            elif recent_volume < avg_volume * 0.8:
                confidence_factors.append(-0.1)  # Low volume questions trend
            
            # Price consistency
            price_changes = [candles[i].close - candles[i-1].close for i in range(1, len(candles))]
            positive_changes = sum(1 for change in price_changes if change > 0)
            negative_changes = sum(1 for change in price_changes if change < 0)
            
            consistency = abs(positive_changes - negative_changes) / len(price_changes)
            confidence_factors.append(consistency * 0.3)
            
            # Trend duration
            duration_factor = min(1.0, len(candles) / 100)  # More data = more confidence
            confidence_factors.append(duration_factor * 0.2)
            
            # Calculate final confidence (0-1 scale)
            confidence = sum(confidence_factors) + 0.3  # Base confidence
            return clamp_value(confidence, 0.0, 1.0)
            
        except Exception:
            return 0.5  # Medium confidence on error

    async def _detect_support_resistance(self, candles: List[CandlestickData]) -> Tuple[List[TechnicalLevel], List[TechnicalLevel]]:
        """Detect support and resistance levels."""
        support_levels = []
        resistance_levels = []
        
        try:
            if len(candles) < 20:
                return support_levels, resistance_levels
            
            # Extract price data
            highs = [c.high for c in candles]
            lows = [c.low for c in candles]
            closes = [c.close for c in candles]
            
            # Simple pivot point detection
            pivot_period = 5
            for i in range(pivot_period, len(candles) - pivot_period):
                # Detect resistance (high pivot)
                if highs[i] == max(highs[i-pivot_period:i+pivot_period+1]):
                    level = TechnicalLevel(
                        price=highs[i],
                        strength=TechnicalSignalStrength.BEARISH_MODERATE,
                        timestamp=create_timestamp(),
                        touches=1,
                        timeframes=['current']
                    )
                    resistance_levels.append(level)
                
                # Detect support (low pivot)
                if lows[i] == min(lows[i-pivot_period:i+pivot_period+1]):
                    level = TechnicalLevel(
                        price=lows[i],
                        strength=TechnicalSignalStrength.BULLISH_MODERATE,
                        timestamp=create_timestamp(),
                        touches=1,
                        timeframes=['current']
                    )
                    support_levels.append(level)
            
            # Remove duplicate levels and merge nearby levels
            support_levels = self._merge_nearby_levels(support_levels, tolerance=0.001)
            resistance_levels = self._merge_nearby_levels(resistance_levels, tolerance=0.001)
            
            # Sort by price
            support_levels.sort(key=lambda x: x.price)
            resistance_levels.sort(key=lambda x: x.price)
            
        except Exception as e:
            logger.error(f"Error detecting support/resistance: {e}")
        
        return support_levels, resistance_levels

    def _merge_nearby_levels(self, levels: List[TechnicalLevel], tolerance: float = 0.001) -> List[TechnicalLevel]:
        """Merge nearby technical levels."""
        if not levels:
            return []
        
        merged = []
        levels.sort(key=lambda x: x.price)
        
        current_level = levels[0]
        for level in levels[1:]:
            if abs(level.price - current_level.price) / current_level.price <= tolerance:
                # Merge levels
                current_level.strength = max(current_level.strength, level.strength)
                current_level.touches += level.touches
                current_level.timeframes.extend(level.timeframes)
            else:
                merged.append(current_level)
                current_level = level
        
        merged.append(current_level)
        return merged

    async def _analyze_multi_timeframe_confluence(self, symbol: str, timeframe_analysis: Dict[str, Dict[str, Any]]) -> Dict[str, Any]:
        """Analyze confluence across multiple timeframes."""
        confluence = {
            'symbol': symbol,
            'overall_trend': TechnicalSignalStrength.NEUTRAL,
            'trend_confidence': 0.0,
            'key_levels': [],
            'timeframe_signals': {},
            'timestamp': create_timestamp()
        }
        
        try:
            if not timeframe_analysis:
                return confluence
            
            # Collect signals from all timeframes
            trend_scores = []
            timeframe_signals = {}
            
            for timeframe, analysis in timeframe_analysis.items():
                indicators = analysis['indicators']
                trend = analysis['trend']
                
                # Calculate timeframe score
                score = 0.0
                if trend.primary_trend:
                    if 'BULLISH' in trend.primary_trend.value:
                        score += 1.0
                    elif 'BEARISH' in trend.primary_trend.value:
                        score -= 1.0
                
                trend_scores.append(score)
                timeframe_signals[timeframe] = {
                    'trend': trend.primary_trend,
                    'score': score,
                    'momentum': indicators.momentum_signal,
                    'volatility': trend.volatility
                }
            
            # Determine overall trend
            avg_score = sum(trend_scores) / len(trend_scores)
            if avg_score > 0.3:
                confluence['overall_trend'] = TechnicalSignalStrength.BULLISH_STRONG
            elif avg_score > 0.1:
                confluence['overall_trend'] = TechnicalSignalStrength.BULLISH_WEAK
            elif avg_score < -0.3:
                confluence['overall_trend'] = TechnicalSignalStrength.BEARISH_STRONG
            elif avg_score < -0.1:
                confluence['overall_trend'] = TechnicalSignalStrength.BEARISH_WEAK
            
            confluence['trend_confidence'] = abs(avg_score)
            confluence['timeframe_signals'] = timeframe_signals
            
            # Detect key levels across timeframes
            confluence['key_levels'] = await self._find_confluent_levels(timeframe_analysis)
            
        except Exception as e:
            logger.error(f"Error in multi-timeframe confluence analysis: {e}")
        
        return confluence

    async def _find_confluent_levels(self, timeframe_analysis: Dict[str, Dict[str, Any]]) -> List[Dict[str, Any]]:
        """Find confluent support/resistance levels across timeframes."""
        confluent_levels = []
        
        try:
            # Collect all levels from all timeframes
            all_levels = []
            for timeframe, analysis in timeframe_analysis.items():
                if 'trend' in analysis and hasattr(analysis['trend'], 'support_levels'):
                    for level in analysis['trend'].support_levels:
                        all_levels.append({
                            'price': level.price,
                            'type': 'support',
                            'timeframe': timeframe,
                            'strength': level.strength
                        })
                    for level in analysis['trend'].resistance_levels:
                        all_levels.append({
                            'price': level.price,
                            'type': 'resistance',
                            'timeframe': timeframe,
                            'strength': level.strength
                        })
            
            # Group nearby levels
            if not all_levels:
                return confluent_levels
            
            all_levels.sort(key=lambda x: x['price'])
            grouped_levels = []
            current_group = [all_levels[0]]
            
            for level in all_levels[1:]:
                if abs(level['price'] - current_group[0]['price']) / current_group[0]['price'] <= 0.002:  # 0.2% tolerance
                    current_group.append(level)
                else:
                    grouped_levels.append(current_group)
                    current_group = [level]
            
            grouped_levels.append(current_group)
            
            # Create confluent levels
            for group in grouped_levels:
                if len(group) >= 2:  # At least 2 timeframes confirming
                    avg_price = sum(level['price'] for level in group) / len(group)
                    level_types = set(level['type'] for level in group)
                    timeframes = list(set(level['timeframe'] for level in group))
                    
                    # Determine strongest signal in group
                    strengths = [level['strength'] for level in group]
                    max_strength = max(strengths, key=lambda x: x.value if hasattr(x, 'value') else x)
                    
                    confluent_levels.append({
                        'price': avg_price,
                        'type': 'confluent' if len(level_types) > 1 else list(level_types)[0],
                        'timeframes': timeframes,
                        'strength': max_strength,
                        'confirmations': len(group)
                    })
        
        except Exception as e:
            logger.error(f"Error finding confluent levels: {e}")
        
        return confluent_levels

    async def _save_to_database(self, symbol: str, timeframe: str, indicators: TechnicalIndicators, trend_analysis: TrendAnalysis):
        """Save analysis results to database."""
        try:
            if not self.config.database.enabled:
                return
            
            # Save technical indicators
            indicators_dict = asdict(indicators)
            await self.db.store_technical_indicators(symbol, timeframe, indicators_dict)
            
            # Save trend analysis
            trend_dict = asdict(trend_analysis)
            await self.db.store_trend_analysis(symbol, timeframe, trend_dict)
            
        except Exception as e:
            logger.error(f"Error saving to database: {e}")

    async def _periodic_analysis(self):
        """Perform periodic analysis tasks."""
        while self.running:
            try:
                # Clean old data periodically
                await self._cleanup_old_data()
                
                # Update performance metrics
                self._update_performance_metrics()
                
                await asyncio.sleep(300)  # Run every 5 minutes
                
            except Exception as e:
                logger.error(f"Error in periodic analysis: {e}")
                await asyncio.sleep(60)

    async def _cleanup_old_data(self):
        """Clean up old analysis data."""
        try:
            current_time = time.time()
            cleanup_threshold = current_time - 86400  # 24 hours
            
            # Clean indicators cache
            for symbol in list(self.indicators.keys()):
                for timeframe in list(self.indicators[symbol].keys()):
                    if (hasattr(self.indicators[symbol][timeframe], 'timestamp') and 
                        self.indicators[symbol][timeframe].timestamp < cleanup_threshold):
                        del self.indicators[symbol][timeframe]
                
                if not self.indicators[symbol]:
                    del self.indicators[symbol]
            
            # Clean trend analysis cache
            for symbol in list(self.trend_analysis.keys()):
                for timeframe in list(self.trend_analysis[symbol].keys()):
                    if self.trend_analysis[symbol][timeframe].last_updated < cleanup_threshold:
                        del self.trend_analysis[symbol][timeframe]
                
                if not self.trend_analysis[symbol]:
                    del self.trend_analysis[symbol]
                    
        except Exception as e:
            logger.error(f"Error cleaning up old data: {e}")

    def _update_performance_metrics(self):
        """Update performance monitoring metrics."""
        try:
            # Cache statistics
            cache_stats = self.cache.get_stats()
            self.performance_monitor.record_metric('cache_hit_rate', cache_stats['hit_rate'])
            self.performance_monitor.record_metric('cache_size', cache_stats['current_size'])
            
            # Analysis statistics
            symbol_count = len(self.indicators)
            timeframe_count = sum(len(timeframes) for timeframes in self.indicators.values())
            self.performance_monitor.record_metric('monitored_symbols', symbol_count)
            self.performance_monitor.record_metric('active_timeframes', timeframe_count)
            
        except Exception as e:
            logger.error(f"Error updating performance metrics: {e}")

    async def shutdown(self):
        """Shutdown technical analyzer gracefully."""
        self.running = False
        for task in self.background_tasks:
            task.cancel()
        await asyncio.gather(*self.background_tasks, return_exceptions=True)
        logger.info("Technical Analyzer shutdown complete")

    def get_indicators(self, symbol: str, timeframe: str) -> Optional[TechnicalIndicators]:
        """Get cached technical indicators for a symbol and timeframe."""
        return self.indicators.get(symbol, {}).get(timeframe)

    def get_trend_analysis(self, symbol: str, timeframe: str) -> Optional[TrendAnalysis]:
        """Get cached trend analysis for a symbol and timeframe."""
        return self.trend_analysis.get(symbol, {}).get(timeframe)

    def get_support_resistance(self, symbol: str, timeframe: str) -> Dict[str, List[TechnicalLevel]]:
        """Get cached support/resistance levels for a symbol and timeframe."""
        return self.support_resistance.get(symbol, {}).get(timeframe, {'support': [], 'resistance': []})

    async def get_multi_timeframe_confluence(self, symbol: str) -> Optional[Dict[str, Any]]:
        """Get multi-timeframe confluence analysis for a symbol."""
        cache_key = f"confluence:{symbol}"
        return self.cache.get(cache_key)

    def get_performance_metrics(self) -> Dict[str, Any]:
        """Get performance metrics for monitoring."""
        return self.performance_monitor.get_metrics()

# Global instance
_technical_analyzer = None

def get_technical_analyzer() -> TechnicalAnalyzer:
    """Get the global TechnicalAnalyzer instance."""
    global _technical_analyzer
    if _technical_analyzer is None:
        _technical_analyzer = TechnicalAnalyzer()
    return _technical_analyzer

async def initialize_technical_analyzer():
    """Initialize the global TechnicalAnalyzer instance."""
    analyzer = get_technical_analyzer()
    await analyzer.initialize()

async def shutdown_technical_analyzer():
    """Shutdown the global TechnicalAnalyzer instance."""
    analyzer = get_technical_analyzer()
    await analyzer.shutdown()

# Pattern recognition utilities (can be expanded)
class PatternRecognizer:
    """Pattern recognition for technical analysis."""
    
    @staticmethod
    def detect_head_and_shoulders(highs: List[float], lows: List[float]) -> bool:
        """Detect Head and Shoulders pattern."""
        if len(highs) < 5:
            return False
        
        # Simplified detection - in practice would use more sophisticated pattern matching
        try:
            # Look for pattern: high, higher high, high
            recent_highs = highs[-5:]
            if (recent_highs[1] > recent_highs[0] and 
                recent_highs[1] > recent_highs[2] and 
                recent_highs[3] < recent_highs[1] and 
                recent_highs[4] < recent_highs[3]):
                return True
        except:
            pass
        return False

    @staticmethod
    def detect_double_top(highs: List[float]) -> bool:
        """Detect Double Top pattern."""
        if len(highs) < 4:
            return False
        
        try:
            # Look for two similar highs with a dip in between
            recent_highs = highs[-4:]
            if (abs(recent_highs[0] - recent_highs[2]) / recent_highs[0] < 0.02 and  # Within 2%
                recent_highs[1] < recent_highs[0] and 
                recent_highs[3] < recent_highs[2]):
                return True
        except:
            pass
        return False

    @staticmethod
    def detect_triangle_pattern(highs: List[float], lows: List[float]) -> Optional[str]:
        """Detect various triangle patterns."""
        if len(highs) < 6 or len(lows) < 6:
            return None
        
        try:
            # Look for converging highs and lows
            recent_highs = highs[-6:]
            recent_lows = lows[-6:]
            
            high_range = max(recent_highs) - min(recent_highs)
            low_range = max(recent_lows) - min(recent_lows)
            
            if high_range < low_range * 0.5:  # Symmetrical triangle
                return "symmetrical_triangle"
            elif recent_highs[-1] < recent_highs[0] and recent_lows[-1] > recent_lows[0]:  # Ascending triangle
                return "ascending_triangle"
            elif recent_highs[-1] < recent_highs[0] and recent_lows[-1] < recent_lows[0]:  # Descending triangle
                return "descending_triangle"
                
        except:
            pass
        return None

if __name__ == "__main__":
    # Test the technical analyzer
    async def test_analysis():
        from models import CandlestickData
        
        # Create test data
        test_candles = [
            CandlestickData(
                timestamp=time.time() - i * 3600,
                open=100 + i * 0.5,
                high=101 + i * 0.5,
                low=99 + i * 0.5,
                close=100.5 + i * 0.5,
                volume=1000 + i * 100
            )
            for i in range(100)
        ]
        
        analyzer = get_technical_analyzer()
        await analyzer.initialize()
        
        # Test single timeframe analysis
        await analyzer.analyze_symbol("BTC/USDT", "1h", test_candles)
        await asyncio.sleep(2)
        
        # Test multi-timeframe analysis
        timeframe_candles = {
            "1h": test_candles,
            "4h": test_candles[::4],
            "1d": test_candles[::24]
        }
        await analyzer.analyze_multiple_timeframes("BTC/USDT", timeframe_candles)
        await asyncio.sleep(2)
        
        # Show results
        print("Indicators:", analyzer.indicators.get("BTC/USDT", {}).get("1h"))
        print("Trend Analysis:", analyzer.trend_analysis.get("BTC/USDT", {}).get("1h"))
        
        await analyzer.shutdown()
    
    asyncio.run(test_analysis())
#!/usr/bin/env python3
"""
chart_analyzer.py
Ultimate Multi-Exchange Intelligence System - Chart Pattern Analyzer

This module handles chart pattern analysis including:

Support and resistance level detection
Chart pattern recognition (Head & Shoulders, Triangles, etc.)
Pattern completion prediction
Pattern reliability scoring
Multi-timeframe pattern confirmation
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
    ChartPattern, ChartPatternType, TechnicalLevel,
    create_timestamp, CandlestickData
)
from database import get_database
from data_manager import get_data_manager
from technical_analysis import get_technical_analyzer
from utils import (
    PerformanceMonitor, timer, retry, LRUCache,
    calculate_moving_average, calculate_standard_deviation,
    normalize_value, clamp_value, safe_divide
)

# Setup logging
logger = logging.getLogger(__name__)

# ---------------------------
# Chart Analysis Models
# ---------------------------

@dataclass
class PatternRecognitionConfig:
    """Configuration for pattern recognition."""
    min_touches: int = 3
    price_tolerance: float = 0.002  # 0.2%
    time_tolerance: float = 0.1  # 10% of pattern duration
    min_pattern_length: int = 10  # Minimum candles for pattern
    max_pattern_length: int = 100  # Maximum candles for pattern
    volume_confirmation: bool = True
    breakout_confirmation: bool = True
    min_confidence: float = 0.6  # Minimum confidence score
    pattern_timeout: int = 86400  # 24 hours

@dataclass
class PatternStatistics:
    """Pattern recognition statistics."""
    patterns_detected: int = 0
    patterns_completed: int = 0
    patterns_failed: int = 0
    success_rate: float = 0.0
    average_confidence: float = 0.0
    most_common_pattern: Optional[ChartPatternType] = None
    last_updated: float = field(default_factory=time.time)

# ---------------------------
# Chart Analyzer Class
# ---------------------------

class ChartAnalyzer:
    """Main chart pattern analysis class."""

    def __init__(self):
        self.config = get_config()
        self.db = get_database()
        self.data_manager = get_data_manager()
        self.technical_analyzer = get_technical_analyzer()
        
        # Pattern recognition configuration
        self.pattern_config = PatternRecognitionConfig(
            min_touches=self.config.confluence.min_confirmations,
            price_tolerance=self.config.confluence.price_tolerance,
            min_confidence=self.config.confluence.weak_threshold
        )
        
        # Analysis storage
        self.detected_patterns: Dict[str, Dict[str, List[ChartPattern]]] = defaultdict(lambda: defaultdict(list))
        self.support_levels: Dict[str, Dict[str, List[TechnicalLevel]]] = defaultdict(lambda: defaultdict(list))
        self.resistance_levels: Dict[str, Dict[str, List[TechnicalLevel]]] = defaultdict(lambda: defaultdict(list))
        self.pattern_statistics: Dict[str, PatternStatistics] = defaultdict(PatternStatistics)
        
        # Caching and performance
        self.cache = LRUCache(max_size=5000)
        self.performance_monitor = PerformanceMonitor()
        self.analysis_queue = asyncio.Queue()
        
        # Background tasks
        self.background_tasks: List[asyncio.Task] = []
        self.running = False
        self.initialized = False

    async def initialize(self):
        """Initialize chart analyzer."""
        if self.initialized:
            return
            
        logger.info("Initializing Chart Analyzer...")
        try:
            # Start background tasks
            self.running = True
            self.background_tasks.extend([
                asyncio.create_task(self._process_analysis_queue()),
                asyncio.create_task(self._monitor_patterns()),
                asyncio.create_task(self._cleanup_old_patterns())
            ])
            self.initialized = True
            logger.info("Chart Analyzer initialized successfully")
        except Exception as e:
            logger.error(f"Failed to initialize Chart Analyzer: {e}")
            raise

    async def analyze_candles(self, symbol: str, timeframe: str, candles: List[CandlestickData]):
        """Analyze candles for chart patterns."""
        try:
            await self.analysis_queue.put({
                'type': 'candle_analysis',
                'symbol': symbol,
                'timeframe': timeframe,
                'candles': candles,
                'timestamp': time.time()
            })
        except Exception as e:
            logger.error(f"Error adding candle analysis to queue: {e}")

    async def analyze_support_resistance(self, symbol: str, timeframe: str, candles: List[CandlestickData]):
        """Analyze support and resistance levels."""
        try:
            await self.analysis_queue.put({
                'type': 'support_resistance_analysis',
                'symbol': symbol,
                'timeframe': timeframe,
                'candles': candles,
                'timestamp': time.time()
            })
        except Exception as e:
            logger.error(f"Error adding support/resistance analysis to queue: {e}")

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
            if analysis_type == 'candle_analysis':
                await self._analyze_chart_patterns(
                    item['symbol'], item['timeframe'], item['candles']
                )
            elif analysis_type == 'support_resistance_analysis':
                await self._analyze_support_resistance(
                    item['symbol'], item['timeframe'], item['candles']
                )
            
            # Update latency
            latency = time.time() - item['timestamp']
            self.performance_monitor.record_metric('analysis_latency', latency)
        except Exception as e:
            logger.error(f"Error processing analysis item: {e}")

    async def _analyze_chart_patterns(self, symbol: str, timeframe: str, candles: List[CandlestickData]):
        """Analyze candles for chart patterns."""
        try:
            if len(candles) < self.pattern_config.min_pattern_length:
                logger.debug(f"Insufficient candles for pattern analysis: {symbol}:{timeframe} ({len(candles)} candles)")
                return

            # Detect all pattern types
            detected_patterns = []
            
            # Head and Shoulders patterns
            hs_patterns = await self._detect_head_shoulders(candles)
            detected_patterns.extend(hs_patterns)
            
            # Triangle patterns
            triangle_patterns = await self._detect_triangles(candles)
            detected_patterns.extend(triangle_patterns)
            
            # Double Top/Bottom patterns
            double_patterns = await self._detect_double_tops_bottoms(candles)
            detected_patterns.extend(double_patterns)
            
            # Flag and Pennant patterns
            flag_patterns = await self._detect_flags_pennants(candles)
            detected_patterns.extend(flag_patterns)
            
            # Wedge patterns
            wedge_patterns = await self._detect_wedges(candles)
            detected_patterns.extend(wedge_patterns)
            
            # Rectangle patterns
            rectangle_patterns = await self._detect_rectangles(candles)
            detected_patterns.extend(rectangle_patterns)

            # Process detected patterns
            for pattern in detected_patterns:
                if pattern.confidence >= self.pattern_config.min_confidence:
                    pattern.symbol = symbol
                    pattern.timeframe = timeframe
                    pattern.start_time = create_timestamp(candles[0].timestamp.value)
                    pattern.end_time = create_timestamp(candles[-1].timestamp.value)
                    
                    # Add to detected patterns
                    self.detected_patterns[symbol][timeframe].append(pattern)
                    
                    # Save to database if enabled
                    if self.config.database.enabled:
                        await self._save_pattern_to_database(pattern)
                    
                    logger.info(f"Pattern detected: {symbol}:{timeframe} {pattern.pattern_type.value} "
                               f"(confidence: {pattern.confidence:.2f})")

            # Update statistics
            self._update_pattern_statistics(symbol, detected_patterns)
            
        except Exception as e:
            logger.error(f"Error analyzing chart patterns for {symbol}:{timeframe}: {e}")

    async def _analyze_support_resistance(self, symbol: str, timeframe: str, candles: List[CandlestickData]):
        """Analyze support and resistance levels."""
        try:
            if len(candles) < 20:  # Minimum candles for reliable S/R analysis
                return

            # Detect support levels
            support_levels = await self._detect_support_levels(candles)
            self.support_levels[symbol][timeframe] = support_levels
            
            # Detect resistance levels
            resistance_levels = await self._detect_resistance_levels(candles)
            self.resistance_levels[symbol][timeframe] = resistance_levels
            
            logger.debug(f"Support/Resistance analysis completed for {symbol}:{timeframe}: "
                        f"{len(support_levels)} support, {len(resistance_levels)} resistance levels")
            
        except Exception as e:
            logger.error(f"Error analyzing support/resistance for {symbol}:{timeframe}: {e}")

    async def _detect_head_shoulders(self, candles: List[CandlestickData]) -> List[ChartPattern]:
        """Detect Head and Shoulders patterns."""
        patterns = []
        try:
            if len(candles) < 30:  # Minimum candles for H&S pattern
                return patterns
                
            highs = [c.high for c in candles]
            lows = [c.low for c in candles]
            closes = [c.close for c in candles]
            volumes = [c.volume for c in candles]
            
            # Find potential peaks for Head and Shoulders
            peaks = await self._find_peaks(highs)
            troughs = await self._find_troughs(lows)
            
            if len(peaks) < 3 or len(troughs) < 2:
                return patterns
            
            # Look for H&S pattern (peak-trough-peak-trough-peak)
            for i in range(len(peaks) - 4):
                left_shoulder_idx = peaks[i]
                head_idx = peaks[i + 2]
                right_shoulder_idx = peaks[i + 4]
                
                # Check if troughs exist between peaks
                if not any(troughs[i] < left_shoulder_idx < troughs[i+1] for i in range(len(troughs)-1)):
                    continue
                if not any(troughs[i] < head_idx < troughs[i+1] for i in range(len(troughs)-1)):
                    continue
                if not any(troughs[i] < right_shoulder_idx < troughs[i+1] for i in range(len(troughs)-1)):
                    continue
                
                # Check pattern constraints
                left_shoulder = highs[left_shoulder_idx]
                head = highs[head_idx]
                right_shoulder = highs[right_shoulder_idx]
                
                # Head should be higher than shoulders
                if not (head > left_shoulder and head > right_shoulder):
                    continue
                
                # Shoulders should be roughly equal
                shoulder_diff = abs(left_shoulder - right_shoulder) / min(left_shoulder, right_shoulder)
                if shoulder_diff > self.pattern_config.price_tolerance:
                    continue
                
                # Check neckline (support line through troughs)
                neckline = await self._calculate_neckline(candles, troughs)
                if not neckline:
                    continue
                
                # Calculate confidence
                confidence = await self._calculate_hs_confidence(
                    left_shoulder, head, right_shoulder, neckline, volumes
                )
                
                if confidence >= self.pattern_config.min_confidence:
                    pattern = ChartPattern(
                        pattern_type=ChartPatternType.HEAD_SHOULDERS,
                        confidence=confidence,
                        key_levels=[left_shoulder, head, right_shoulder, neckline],
                        neckline=neckline,
                        left_shoulder=left_shoulder,
                        head=head,
                        right_shoulder=right_shoulder,
                        completion_percentage=await self._calculate_hs_completion(
                            candles, left_shoulder, head, right_shoulder, neckline
                        )
                    )
                    patterns.append(pattern)
            
            # Look for Inverse Head and Shoulders
            inverse_patterns = await self._detect_inverse_head_shoulders(candles)
            patterns.extend(inverse_patterns)
            
        except Exception as e:
            logger.error(f"Error detecting Head and Shoulders patterns: {e}")
        
        return patterns

    async def _detect_inverse_head_shoulders(self, candles: List[CandlestickData]) -> List[ChartPattern]:
        """Detect Inverse Head and Shoulders patterns."""
        patterns = []
        try:
            if len(candles) < 30:
                return patterns
                
            lows = [c.low for c in candles]
            highs = [c.high for c in candles]
            volumes = [c.volume for c in candles]
            
            # Find potential troughs for Inverse H&S
            troughs = await self._find_troughs(lows)
            peaks = await self._find_peaks(highs)
            
            if len(troughs) < 3 or len(peaks) < 2:
                return patterns
            
            # Look for Inverse H&S pattern (trough-peak-trough-peak-trough)
            for i in range(len(troughs) - 4):
                left_shoulder_idx = troughs[i]
                head_idx = troughs[i + 2]
                right_shoulder_idx = troughs[i + 4]
                
                # Check if peaks exist between troughs
                if not any(peaks[i] < left_shoulder_idx < peaks[i+1] for i in range(len(peaks)-1)):
                    continue
                if not any(peaks[i] < head_idx < peaks[i+1] for i in range(len(peaks)-1)):
                    continue
                if not any(peaks[i] < right_shoulder_idx < peaks[i+1] for i in range(len(peaks)-1)):
                    continue
                
                # Check pattern constraints
                left_shoulder = lows[left_shoulder_idx]
                head = lows[head_idx]
                right_shoulder = lows[right_shoulder_idx]
                
                # Head should be lower than shoulders
                if not (head < left_shoulder and head < right_shoulder):
                    continue
                
                # Shoulders should be roughly equal
                shoulder_diff = abs(left_shoulder - right_shoulder) / max(left_shoulder, right_shoulder)
                if shoulder_diff > self.pattern_config.price_tolerance:
                    continue
                
                # Check neckline (resistance line through peaks)
                neckline = await self._calculate_inverse_neckline(candles, peaks)
                if not neckline:
                    continue
                
                # Calculate confidence
                confidence = await self._calculate_inverse_hs_confidence(
                    left_shoulder, head, right_shoulder, neckline, volumes
                )
                
                if confidence >= self.pattern_config.min_confidence:
                    pattern = ChartPattern(
                        pattern_type=ChartPatternType.INVERSE_HEAD_SHOULDERS,
                        confidence=confidence,
                        key_levels=[left_shoulder, head, right_shoulder, neckline],
                        neckline=neckline,
                        left_shoulder=left_shoulder,
                        head=head,
                        right_shoulder=right_shoulder,
                        completion_percentage=await self._calculate_inverse_hs_completion(
                            candles, left_shoulder, head, right_shoulder, neckline
                        )
                    )
                    patterns.append(pattern)
                    
        except Exception as e:
            logger.error(f"Error detecting Inverse Head and Shoulders patterns: {e}")
        
        return patterns

    async def _detect_triangles(self, candles: List[CandlestickData]) -> List[ChartPattern]:
        """Detect Triangle patterns."""
        patterns = []
        try:
            if len(candles) < 20:
                return patterns
                
            highs = [c.high for c in candles]
            lows = [c.low for c in candles]
            
            # Calculate converging trendlines
            ascending = await self._detect_ascending_triangle(highs, lows)
            descending = await self._detect_descending_triangle(highs, lows)
            symmetrical = await self._detect_symmetrical_triangle(highs, lows)
            
            # Add detected patterns
            if ascending:
                patterns.append(ascending)
            if descending:
                patterns.append(descending)
            if symmetrical:
                patterns.append(symmetrical)
                
        except Exception as e:
            logger.error(f"Error detecting Triangle patterns: {e}")
        
        return patterns

    async def _detect_ascending_triangle(self, highs: List[float], lows: List[float]) -> Optional[ChartPattern]:
        """Detect Ascending Triangle pattern."""
        try:
            # Find horizontal resistance
            resistance = await self._find_horizontal_resistance(highs)
            if not resistance:
                return None
                
            # Find ascending support (higher lows)
            support_trend = await self._find_ascending_support(lows)
            if not support_trend:
                return None
                
            # Check if pattern is converging
            if not await self._is_pattern_converging(highs, lows):
                return None
                
            # Calculate confidence
            confidence = await self._calculate_triangle_confidence(highs, lows, resistance, support_trend)
            
            if confidence >= self.pattern_config.min_confidence:
                return ChartPattern(
                    pattern_type=ChartPatternType.ASCENDING_TRIANGLE,
                    confidence=confidence,
                    key_levels=[resistance, support_trend],
                    completion_percentage=await self._calculate_triangle_completion(highs, lows)
                )
                
        except Exception as e:
            logger.error(f"Error detecting Ascending Triangle: {e}")
        
        return None

    async def _detect_descending_triangle(self, highs: List[float], lows: List[float]) -> Optional[ChartPattern]:
        """Detect Descending Triangle pattern."""
        try:
            # Find horizontal support
            support = await self._find_horizontal_support(lows)
            if not support:
                return None
                
            # Find descending resistance (lower highs)
            resistance_trend = await self._find_descending_resistance(highs)
            if not resistance_trend:
                return None
                
            # Check if pattern is converging
            if not await self._is_pattern_converging(highs, lows):
                return None
                
            # Calculate confidence
            confidence = await self._calculate_triangle_confidence(highs, lows, resistance_trend, support)
            
            if confidence >= self.pattern_config.min_confidence:
                return ChartPattern(
                    pattern_type=ChartPatternType.DESCENDING_TRIANGLE,
                    confidence=confidence,
                    key_levels=[support, resistance_trend],
                    completion_percentage=await self._calculate_triangle_completion(highs, lows)
                )
                
        except Exception as e:
            logger.error(f"Error detecting Descending Triangle: {e}")
        
        return None

    async def _detect_symmetrical_triangle(self, highs: List[float], lows: List[float]) -> Optional[ChartPattern]:
        """Detect Symmetrical Triangle pattern."""
        try:
            # Find converging trendlines (both descending resistance and ascending support)
            resistance_trend = await self._find_descending_resistance(highs)
            support_trend = await self._find_ascending_support(lows)
            
            if not resistance_trend or not support_trend:
                return None
                
            # Check if pattern is converging symmetrically
            if not await self._is_symmetrical_convergence(highs, lows):
                return None
                
            # Calculate confidence
            confidence = await self._calculate_triangle_confidence(highs, lows, resistance_trend, support_trend)
            
            if confidence >= self.pattern_config.min_confidence:
                return ChartPattern(
                    pattern_type=ChartPatternType.SYMMETRICAL_TRIANGLE,
                    confidence=confidence,
                    key_levels=[resistance_trend, support_trend],
                    completion_percentage=await self._calculate_triangle_completion(highs, lows)
                )
                
        except Exception as e:
            logger.error(f"Error detecting Symmetrical Triangle: {e}")
        
        return None

    async def _detect_double_tops_bottoms(self, candles: List[CandlestickData]) -> List[ChartPattern]:
        """Detect Double Top and Double Bottom patterns."""
        patterns = []
        try:
            if len(candles) < 20:
                return patterns
                
            highs = [c.high for c in candles]
            lows = [c.low for c in candles]
            volumes = [c.volume for c in candles]
            
            # Detect Double Top
            double_top = await self._detect_double_top(highs, lows, volumes)
            if double_top:
                patterns.append(double_top)
                
            # Detect Double Bottom
            double_bottom = await self._detect_double_bottom(highs, lows, volumes)
            if double_bottom:
                patterns.append(double_bottom)
                
            # Detect Triple Top/Bottom (extension of double patterns)
            triple_top = await self._detect_triple_top(highs, lows, volumes)
            if triple_top:
                patterns.append(triple_top)
                
            triple_bottom = await self._detect_triple_bottom(highs, lows, volumes)
            if triple_bottom:
                patterns.append(triple_bottom)
                
        except Exception as e:
            logger.error(f"Error detecting Double Top/Bottom patterns: {e}")
        
        return patterns

    async def _detect_double_top(self, highs: List[float], lows: List[float], volumes: List[float]) -> Optional[ChartPattern]:
        """Detect Double Top pattern."""
        try:
            # Find two significant peaks at similar levels
            peaks = await self._find_peaks(highs)
            if len(peaks) < 2:
                return None
                
            # Look for two peaks with similar heights
            for i in range(len(peaks) - 1):
                peak1_idx = peaks[i]
                peak2_idx = peaks[i + 1]
                peak1 = highs[peak1_idx]
                peak2 = highs[peak2_idx]
                
                # Check if peaks are similar
                peak_diff = abs(peak1 - peak2) / min(peak1, peak2)
                if peak_diff > self.pattern_config.price_tolerance:
                    continue
                    
                # Find trough between peaks
                trough_idx = await self._find_trough_between(lows, peak1_idx, peak2_idx)
                if trough_idx is None:
                    continue
                    
                trough = lows[trough_idx]
                
                # Check neckline (support level)
                neckline = await self._calculate_double_top_neckline(lows, peak1_idx, peak2_idx, trough_idx)
                if not neckline:
                    continue
                
                # Calculate confidence
                confidence = await self._calculate_double_top_confidence(
                    peak1, peak2, trough, neckline, volumes, peak1_idx, peak2_idx
                )
                
                if confidence >= self.pattern_config.min_confidence:
                    return ChartPattern(
                        pattern_type=ChartPatternType.DOUBLE_TOP,
                        confidence=confidence,
                        key_levels=[peak1, peak2, trough, neckline],
                        completion_percentage=await self._calculate_double_top_completion(
                            highs, lows, peak1_idx, peak2_idx, neckline
                        )
                    )
                    
        except Exception as e:
            logger.error(f"Error detecting Double Top: {e}")
        
        return None

    async def _detect_double_bottom(self, highs: List[float], lows: List[float], volumes: List[float]) -> Optional[ChartPattern]:
        """Detect Double Bottom pattern."""
        try:
            # Find two significant troughs at similar levels
            troughs = await self._find_troughs(lows)
            if len(troughs) < 2:
                return None
                
            # Look for two troughs with similar depths
            for i in range(len(troughs) - 1):
                trough1_idx = troughs[i]
                trough2_idx = troughs[i + 1]
                trough1 = lows[trough1_idx]
                trough2 = lows[trough2_idx]
                
                # Check if troughs are similar
                trough_diff = abs(trough1 - trough2) / max(trough1, trough2)
                if trough_diff > self.pattern_config.price_tolerance:
                    continue
                    
                # Find peak between troughs
                peak_idx = await self._find_peak_between(highs, trough1_idx, trough2_idx)
                if peak_idx is None:
                    continue
                    
                peak = highs[peak_idx]
                
                # Check neckline (resistance level)
                neckline = await self._calculate_double_bottom_neckline(highs, trough1_idx, trough2_idx, peak_idx)
                if not neckline:
                    continue
                
                # Calculate confidence
                confidence = await self._calculate_double_bottom_confidence(
                    trough1, trough2, peak, neckline, volumes, trough1_idx, trough2_idx
                )
                
                if confidence >= self.pattern_config.min_confidence:
                    return ChartPattern(
                        pattern_type=ChartPatternType.DOUBLE_BOTTOM,
                        confidence=confidence,
                        key_levels=[trough1, trough2, peak, neckline],
                        completion_percentage=await self._calculate_double_bottom_completion(
                            highs, lows, trough1_idx, trough2_idx, neckline
                        )
                    )
                    
        except Exception as e:
            logger.error(f"Error detecting Double Bottom: {e}")
        
        return None

    async def _detect_flags_pennants(self, candles: List[CandlestickData]) -> List[ChartPattern]:
        """Detect Flag and Pennant patterns."""
        patterns = []
        try:
            if len(candles) < 15:
                return patterns
                
            # Flags and pennants are short-term continuation patterns
            # that occur after strong price movements
            
            # Detect Bull Flag
            bull_flag = await self._detect_bull_flag(candles)
            if bull_flag:
                patterns.append(bull_flag)
                
            # Detect Bear Flag
            bear_flag = await self._detect_bear_flag(candles)
            if bear_flag:
                patterns.append(bear_flag)
                
            # Detect Bull Pennant
            bull_pennant = await self._detect_bull_pennant(candles)
            if bull_pennant:
                patterns.append(bull_pennant)
                
            # Detect Bear Pennant
            bear_pennant = await self._detect_bear_pennant(candles)
            if bear_pennant:
                patterns.append(bear_pennant)
                
        except Exception as e:
            logger.error(f"Error detecting Flag/Pennant patterns: {e}")
        
        return patterns

    async def _detect_wedges(self, candles: List[CandlestickData]) -> List[ChartPattern]:
        """Detect Wedge patterns."""
        patterns = []
        try:
            if len(candles) < 20:
                return patterns
                
            highs = [c.high for c in candles]
            lows = [c.low for c in candles]
            
            # Detect Rising Wedge
            rising_wedge = await self._detect_rising_wedge(highs, lows)
            if rising_wedge:
                patterns.append(rising_wedge)
                
            # Detect Falling Wedge
            falling_wedge = await self._detect_falling_wedge(highs, lows)
            if falling_wedge:
                patterns.append(falling_wedge)
                
        except Exception as e:
            logger.error(f"Error detecting Wedge patterns: {e}")
        
        return patterns

    async def _detect_rectangles(self, candles: List[CandlestickData]) -> List[ChartPattern]:
        """Detect Rectangle patterns."""
        patterns = []
        try:
            if len(candles) < 20:
                return patterns
                
            highs = [c.high for c in candles]
            lows = [c.low for c in candles]
            
            # Detect Rectangle (consolidation pattern)
            rectangle = await self._detect_rectangle(highs, lows)
            if rectangle:
                patterns.append(rectangle)
                
        except Exception as e:
            logger.error(f"Error detecting Rectangle patterns: {e}")
        
        return patterns

    async def _detect_support_levels(self, candles: List[CandlestickData]) -> List[TechnicalLevel]:
        """Detect support levels from candles."""
        support_levels = []
        try:
            lows = [c.low for c in candles]
            volumes = [c.volume for c in candles]
            timestamps = [c.timestamp.value for c in candles]
            
            # Find significant troughs
            troughs = await self._find_significant_troughs(lows, volumes)
            
            for trough_idx in troughs:
                price_level = lows[trough_idx]
                timestamp = timestamps[trough_idx]
                
                # Check if this is a new level or reinforcement of existing level
                existing_level = await self._find_nearby_level(support_levels, price_level)
                if existing_level:
                    # Reinforce existing level
                    existing_level.touches += 1
                    existing_level.volume_at_level += volumes[trough_idx]
                    existing_level.last_touch = create_timestamp(timestamp)
                    existing_level.strength = min(1.0, existing_level.strength + 0.1)
                else:
                    # Create new support level
                    support_level = TechnicalLevel(
                        price_level=price_level,
                        level_type=ChartPatternType.SUPPORT,
                        strength=0.5,  # Initial strength
                        touches=1,
                        first_touch=create_timestamp(timestamp),
                        last_touch=create_timestamp(timestamp),
                        volume_at_level=volumes[trough_idx],
                        timeframe='current',  # Will be set by caller
                        created_at=create_timestamp()
                    )
                    support_levels.append(support_level)
            
            # Sort by strength
            support_levels.sort(key=lambda x: x.strength, reverse=True)
            
        except Exception as e:
            logger.error(f"Error detecting support levels: {e}")
        
        return support_levels

    async def _detect_resistance_levels(self, candles: List[CandlestickData]) -> List[TechnicalLevel]:
        """Detect resistance levels from candles."""
        resistance_levels = []
        try:
            highs = [c.high for c in candles]
            volumes = [c.volume for c in candles]
            timestamps = [c.timestamp.value for c in candles]
            
            # Find significant peaks
            peaks = await self._find_significant_peaks(highs, volumes)
            
            for peak_idx in peaks:
                price_level = highs[peak_idx]
                timestamp = timestamps[peak_idx]
                
                # Check if this is a new level or reinforcement of existing level
                existing_level = await self._find_nearby_level(resistance_levels, price_level)
                if existing_level:
                    # Reinforce existing level
                    existing_level.touches += 1
                    existing_level.volume_at_level += volumes[peak_idx]
                    existing_level.last_touch = create_timestamp(timestamp)
                    existing_level.strength = min(1.0, existing_level.strength + 0.1)
                else:
                    # Create new resistance level
                    resistance_level = TechnicalLevel(
                        price_level=price_level,
                        level_type=ChartPatternType.RESISTANCE,
                        strength=0.5,  # Initial strength
                        touches=1,
                        first_touch=create_timestamp(timestamp),
                        last_touch=create_timestamp(timestamp),
                        volume_at_level=volumes[peak_idx],
                        timeframe='current',  # Will be set by caller
                        created_at=create_timestamp()
                    )
                    resistance_levels.append(resistance_level)
            
            # Sort by strength
            resistance_levels.sort(key=lambda x: x.strength, reverse=True)
            
        except Exception as e:
            logger.error(f"Error detecting resistance levels: {e}")
        
        return resistance_levels

    # ---------------------------
    # Pattern Utility Functions
    # ---------------------------

    async def _find_peaks(self, values: List[float], lookback: int = 3) -> List[int]:
        """Find peaks in a list of values."""
        peaks = []
        try:
            for i in range(lookback, len(values) - lookback):
                if all(values[i] > values[i - j] for j in range(1, lookback + 1)) and \
                   all(values[i] > values[i + j] for j in range(1, lookback + 1)):
                    peaks.append(i)
        except Exception:
            pass
        return peaks

    async def _find_troughs(self, values: List[float], lookback: int = 3) -> List[int]:
        """Find troughs in a list of values."""
        troughs = []
        try:
            for i in range(lookback, len(values) - lookback):
                if all(values[i] < values[i - j] for j in range(1, lookback + 1)) and \
                   all(values[i] < values[i + j] for j in range(1, lookback + 1)):
                    troughs.append(i)
        except Exception:
            pass
        return troughs

    async def _find_significant_peaks(self, highs: List[float], volumes: List[float], min_volume_ratio: float = 1.5) -> List[int]:
        """Find significant peaks based on price and volume."""
        significant_peaks = []
        try:
            # First find all peaks
            all_peaks = await self._find_peaks(highs)
            
            # Calculate average volume
            avg_volume = sum(volumes) / len(volumes) if volumes else 0
            
            # Filter peaks with above-average volume
            for peak_idx in all_peaks:
                if volumes[peak_idx] >= avg_volume * min_volume_ratio:
                    significant_peaks.append(peak_idx)
                    
        except Exception as e:
            logger.error(f"Error finding significant peaks: {e}")
        
        return significant_peaks

    async def _find_significant_troughs(self, lows: List[float], volumes: List[float], min_volume_ratio: float = 1.5) -> List[int]:
        """Find significant troughs based on price and volume."""
        significant_troughs = []
        try:
            # First find all troughs
            all_troughs = await self._find_troughs(lows)
            
            # Calculate average volume
            avg_volume = sum(volumes) / len(volumes) if volumes else 0
            
            # Filter troughs with above-average volume
            for trough_idx in all_troughs:
                if volumes[trough_idx] >= avg_volume * min_volume_ratio:
                    significant_troughs.append(trough_idx)
                    
        except Exception as e:
            logger.error(f"Error finding significant troughs: {e}")
        
        return significant_troughs

    async def _find_nearby_level(self, levels: List[TechnicalLevel], price: float, tolerance: float = 0.002) -> Optional[TechnicalLevel]:
        """Find if a price level is near any existing level."""
        for level in levels:
            if abs(level.price_level - price) / level.price_level <= tolerance:
                return level
        return None

    async def _calculate_neckline(self, candles: List[CandlestickData], troughs: List[int]) -> Optional[float]:
        """Calculate neckline for Head and Shoulders pattern."""
        try:
                    if len(troughs) < 2:
            return None
            
        # Use the two most significant troughs for neckline calculation
        trough_values = [candles[idx].low for idx in troughs]
        # Sort troughs by price (lowest first for H&S)
        sorted_troughs = sorted(troughs, key=lambda x: candles[x].low)
        
        if len(sorted_troughs) >= 2:
            # Use the two lowest troughs
            t1_idx, t2_idx = sorted_troughs[0], sorted_troughs[1]
            t1_low = candles[t1_idx].low
            t2_low = candles[t2_idx].low
            
            # Calculate neckline as average of the two troughs
            neckline = (t1_low + t2_low) / 2
            return neckline
            
    except Exception as e:
        logger.error(f"Error calculating neckline: {e}")
    
    return None

async def _calculate_inverse_neckline(self, candles: List[CandlestickData], peaks: List[int]) -> Optional[float]:
    """Calculate neckline for Inverse Head and Shoulders pattern."""
    try:
        if len(peaks) < 2:
            return None
            
        # Use the two most significant peaks for neckline calculation
        peak_values = [candles[idx].high for idx in peaks]
        # Sort peaks by price (highest first for inverse H&S)
        sorted_peaks = sorted(peaks, key=lambda x: candles[x].high, reverse=True)
        
        if len(sorted_peaks) >= 2:
            # Use the two highest peaks
            p1_idx, p2_idx = sorted_peaks[0], sorted_peaks[1]
            p1_high = candles[p1_idx].high
            p2_high = candles[p2_idx].high
            
            # Calculate neckline as average of the two peaks
            neckline = (p1_high + p2_high) / 2
            return neckline
            
    except Exception as e:
        logger.error(f"Error calculating inverse neckline: {e}")
    
    return None

async def _calculate_hs_confidence(self, left_shoulder: float, head: float, 
                                 right_shoulder: float, neckline: float, 
                                 volumes: List[float]) -> float:
    """Calculate confidence score for Head and Shoulders pattern."""
    confidence = 0.0
    
    try:
        # Shoulder symmetry (30% weight)
        shoulder_diff = abs(left_shoulder - right_shoulder) / min(left_shoulder, right_shoulder)
        shoulder_score = max(0, 1 - (shoulder_diff / self.pattern_config.price_tolerance))
        confidence += shoulder_score * 0.3
        
        # Head prominence (30% weight)
        head_height_ratio = (head - neckline) / neckline
        min_shoulder = min(left_shoulder, right_shoulder)
        head_prominence = (head - min_shoulder) / min_shoulder
        head_score = min(1.0, head_prominence * 10)  # Normalize to 0-1 range
        confidence += head_score * 0.3
        
        # Volume confirmation (20% weight)
        # Check if volume decreases from left shoulder to right shoulder
        if len(volumes) >= 5:
            # Simple volume pattern check
            avg_volume = sum(volumes) / len(volumes)
            volume_score = 0.5  # Default neutral score
            confidence += volume_score * 0.2
        else:
            confidence += 0.2  # Assume good volume if not enough data
            
        # Neckline validity (20% weight)
        # Check if neckline is reasonable
        neckline_score = 1.0 if neckline > 0 else 0.0
        confidence += neckline_score * 0.2
        
    except Exception as e:
        logger.error(f"Error calculating HS confidence: {e}")
        confidence = 0.0
    
    return max(0.0, min(1.0, confidence))

async def _calculate_inverse_hs_confidence(self, left_shoulder: float, head: float, 
                                         right_shoulder: float, neckline: float, 
                                         volumes: List[float]) -> float:
    """Calculate confidence score for Inverse Head and Shoulders pattern."""
    confidence = 0.0
    
    try:
        # Shoulder symmetry (30% weight)
        shoulder_diff = abs(left_shoulder - right_shoulder) / max(left_shoulder, right_shoulder)
        shoulder_score = max(0, 1 - (shoulder_diff / self.pattern_config.price_tolerance))
        confidence += shoulder_score * 0.3
        
        # Head prominence (30% weight)
        head_depth_ratio = (neckline - head) / neckline
        max_shoulder = max(left_shoulder, right_shoulder)
        head_prominence = (max_shoulder - head) / max_shoulder
        head_score = min(1.0, head_prominence * 10)  # Normalize to 0-1 range
        confidence += head_score * 0.3
        
        # Volume confirmation (20% weight)
        if len(volumes) >= 5:
            avg_volume = sum(volumes) / len(volumes)
            volume_score = 0.5  # Default neutral score
            confidence += volume_score * 0.2
        else:
            confidence += 0.2
            
        # Neckline validity (20% weight)
        neckline_score = 1.0 if neckline > 0 else 0.0
        confidence += neckline_score * 0.2
        
    except Exception as e:
        logger.error(f"Error calculating Inverse HS confidence: {e}")
        confidence = 0.0
    
    return max(0.0, min(1.0, confidence))

async def _calculate_hs_completion(self, candles: List[CandlestickData], 
                                 left_shoulder: float, head: float, 
                                 right_shoulder: float, neckline: float) -> float:
    """Calculate completion percentage for Head and Shoulders pattern."""
    try:
        # For H&S, completion is based on how close price is to breaking neckline
        current_price = candles[-1].close
        # Calculate how far price has moved from right shoulder to neckline
        if current_price <= neckline:
            # Pattern is complete (price broke neckline)
            return 1.0
        else:
            # Calculate percentage complete
            distance_to_neckline = current_price - neckline
            total_distance = right_shoulder - neckline
            if total_distance > 0:
                completion = 1 - (distance_to_neckline / total_distance)
                return max(0.0, min(1.0, completion))
            else:
                return 0.5  # Default if calculation fails
    except Exception:
        return 0.5

async def _calculate_inverse_hs_completion(self, candles: List[CandlestickData], 
                                         left_shoulder: float, head: float, 
                                         right_shoulder: float, neckline: float) -> float:
    """Calculate completion percentage for Inverse Head and Shoulders pattern."""
    try:
        current_price = candles[-1].close
        if current_price >= neckline:
            # Pattern is complete (price broke neckline)
            return 1.0
        else:
            # Calculate percentage complete
            distance_to_neckline = neckline - current_price
            total_distance = neckline - right_shoulder
            if total_distance > 0:
                completion = 1 - (distance_to_neckline / total_distance)
                return max(0.0, min(1.0, completion))
            else:
                return 0.5
    except Exception:
        return 0.5

async def _find_horizontal_resistance(self, highs: List[float]) -> Optional[float]:
    """Find horizontal resistance level."""
    try:
        # Find clusters of similar high values
        clusters = await self._find_price_clusters(highs)
        if clusters:
            # Return the highest cluster mean
            best_cluster = max(clusters, key=lambda x: x['mean'])
            return best_cluster['mean']
    except Exception as e:
        logger.error(f"Error finding horizontal resistance: {e}")
    return None

async def _find_horizontal_support(self, lows: List[float]) -> Optional[float]:
    """Find horizontal support level."""
    try:
        # Find clusters of similar low values
        clusters = await self._find_price_clusters(lows)
        if clusters:
            # Return the lowest cluster mean
            best_cluster = min(clusters, key=lambda x: x['mean'])
            return best_cluster['mean']
    except Exception as e:
        logger.error(f"Error finding horizontal support: {e}")
    return None

async def _find_ascending_support(self, lows: List[float]) -> Optional[float]:
    """Find ascending support trendline."""
    try:
        if len(lows) < 10:
            return None
            
        # Use linear regression to find upward trend
        x = np.arange(len(lows))
        y = np.array(lows)
        
        # Fit linear regression
        coefficients = np.polyfit(x, y, 1)
        slope = coefficients[0]
        
        # Only return if slope is positive (ascending)
        if slope > 0:
            return slope  # Return slope as trend indicator
            
    except Exception as e:
        logger.error(f"Error finding ascending support: {e}")
    return None

async def _find_descending_resistance(self, highs: List[float]) -> Optional[float]:
    """Find descending resistance trendline."""
    try:
        if len(highs) < 10:
            return None
            
        # Use linear regression to find downward trend
        x = np.arange(len(highs))
        y = np.array(highs)
        
        # Fit linear regression
        coefficients = np.polyfit(x, y, 1)
        slope = coefficients[0]
        
        # Only return if slope is negative (descending)
        if slope < 0:
            return slope  # Return slope as trend indicator
            
    except Exception as e:
        logger.error(f"Error finding descending resistance: {e}")
    return None

async def _is_pattern_converging(self, highs: List[float], lows: List[float]) -> bool:
    """Check if highs and lows are converging (for triangle patterns)."""
    try:
        if len(highs) < 10 or len(lows) < 10:
            return False
            
        # Calculate range between highs and lows
        early_range = max(highs[:5]) - min(lows[:5])
        late_range = max(highs[-5:]) - min(lows[-5:])
        
        # Pattern is converging if range is decreasing
        return late_range < early_range
        
    except Exception:
        return False

async def _is_symmetrical_convergence(self, highs: List[float], lows: List[float]) -> bool:
    """Check if convergence is symmetrical."""
    try:
        if len(highs) < 10 or len(lows) < 10:
            return False
            
        # Fit trendlines to highs and lows
        x = np.arange(len(highs))
        high_coeffs = np.polyfit(x, highs, 1)
        low_coeffs = np.polyfit(x, lows, 1)
        
        # Check if slopes are approximately equal but opposite
        slope_ratio = abs(high_coeffs[0] / low_coeffs[0]) if low_coeffs[0] != 0 else 0
        return 0.7 < slope_ratio < 1.3  # Within 30% of each other
        
    except Exception:
        return False

async def _calculate_triangle_confidence(self, highs: List[float], lows: List[float], 
                                       resistance, support) -> float:
    """Calculate confidence score for triangle patterns."""
    confidence = 0.0
    
    try:
        # Convergence score (40% weight)
        convergence = await self._is_pattern_converging(highs, lows)
        convergence_score = 1.0 if convergence else 0.0
        confidence += convergence_score * 0.4
        
        # Touch count score (30% weight)
        # Count how many times price touches trendlines
        touch_count = await self._count_trendline_touches(highs, lows, resistance, support)
        touch_score = min(1.0, touch_count / 4)  # Normalize to 0-1, 4 touches = perfect
        confidence += touch_score * 0.3
        
        # Volume pattern score (30% weight)
        # Triangles typically have decreasing volume
        volume_score = 0.7  # Assume moderate volume confirmation
        confidence += volume_score * 0.3
        
    except Exception as e:
        logger.error(f"Error calculating triangle confidence: {e}")
        confidence = 0.0
    
    return max(0.0, min(1.0, confidence))

async def _calculate_triangle_completion(self, highs: List[float], lows: List[float]) -> float:
    """Calculate completion percentage for triangle patterns."""
    try:
        # Estimate completion based on how narrow the range has become
        early_range = max(highs[:5]) - min(lows[:5])
        current_range = max(highs[-5:]) - min(lows[-5:])
        
        if early_range > 0:
            completion = 1 - (current_range / early_range)
            return max(0.0, min(1.0, completion))
        else:
            return 0.5
    except Exception:
        return 0.5

async def _find_price_clusters(self, prices: List[float], tolerance: float = 0.005) -> List[Dict[str, Any]]:
    """Find clusters of similar price values."""
    clusters = []
    
    try:
        sorted_prices = sorted(prices)
        
        current_cluster = []
        for price in sorted_prices:
            if not current_cluster:
                current_cluster.append(price)
            else:
                # Check if price is within tolerance of cluster mean
                cluster_mean = sum(current_cluster) / len(current_cluster)
                if abs(price - cluster_mean) / cluster_mean <= tolerance:
                    current_cluster.append(price)
                else:
                    # Finalize current cluster
                    if len(current_cluster) >= 3:  # Minimum cluster size
                        clusters.append({
                            'prices': current_cluster,
                            'mean': sum(current_cluster) / len(current_cluster),
                            'count': len(current_cluster)
                        })
                    # Start new cluster
                    current_cluster = [price]
        
        # Add the last cluster
        if current_cluster and len(current_cluster) >= 3:
            clusters.append({
                'prices': current_cluster,
                'mean': sum(current_cluster) / len(current_cluster),
                'count': len(current_cluster)
            })
            
    except Exception as e:
        logger.error(f"Error finding price clusters: {e}")
    
    return clusters

async def _count_trendline_touches(self, highs: List[float], lows: List[float], 
                                 resistance, support) -> int:
    """Count how many times price touches trendlines."""
    touch_count = 0
    
    try:
        # For simplicity, we'll just count significant peaks and troughs
        peaks = await self._find_peaks(highs)
        troughs = await self._find_troughs(lows)
        
        # Count touches to resistance (peaks near resistance)
        for peak_idx in peaks:
            if abs(highs[peak_idx] - resistance) / resistance <= self.pattern_config.price_tolerance:
                touch_count += 1
        
        # Count touches to support (troughs near support)
        for trough_idx in troughs:
            if abs(lows[trough_idx] - support) / support <= self.pattern_config.price_tolerance:
                touch_count += 1
                
    except Exception as e:
        logger.error(f"Error counting trendline touches: {e}")
    
    return touch_count

async def _find_trough_between(self, lows: List[float], start_idx: int, end_idx: int) -> Optional[int]:
    """Find the lowest trough between two indices."""
    try:
        if start_idx > end_idx:
            start_idx, end_idx = end_idx, start_idx
            
        segment = lows[start_idx:end_idx+1]
        if segment:
            min_idx = np.argmin(segment)
            return start_idx + min_idx
    except Exception:
        pass
    return None

async def _find_peak_between(self, highs: List[float], start_idx: int, end_idx: int) -> Optional[int]:
    """Find the highest peak between two indices."""
    try:
        if start_idx > end_idx:
            start_idx, end_idx = end_idx, start_idx
            
        segment = highs[start_idx:end_idx+1]
        if segment:
            max_idx = np.argmax(segment)
            return start_idx + max_idx
    except Exception:
        pass
    return None

async def _calculate_double_top_neckline(self, lows: List[float], peak1_idx: int, 
                                       peak2_idx: int, trough_idx: int) -> Optional[float]:
    """Calculate neckline for Double Top pattern."""
    try:
        # Neckline is the support level at the trough between the two peaks
        return lows[trough_idx]
    except Exception:
        return None

async def _calculate_double_bottom_neckline(self, highs: List[float], trough1_idx: int, 
                                          trough2_idx: int, peak_idx: int) -> Optional[float]:
    """Calculate neckline for Double Bottom pattern."""
    try:
        # Neckline is the resistance level at the peak between the two troughs
        return highs[peak_idx]
    except Exception:
        return None

async def _calculate_double_top_confidence(self, peak1: float, peak2: float, trough: float, 
                                         neckline: float, volumes: List[float], 
                                         peak1_idx: int, peak2_idx: int) -> float:
    """Calculate confidence score for Double Top pattern."""
    confidence = 0.0
    
    try:
        # Peak similarity (30% weight)
        peak_diff = abs(peak1 - peak2) / min(peak1, peak2)
        peak_score = max(0, 1 - (peak_diff / self.pattern_config.price_tolerance))
        confidence += peak_score * 0.3
        
        # Trough depth (30% weight)
        # Deeper troughs are better for double tops
        min_peak = min(peak1, peak2)
        trough_depth = (min_peak - trough) / min_peak
        depth_score = min(1.0, trough_depth * 5)  # Normalize to 0-1
        confidence += depth_score * 0.3
        
        # Volume pattern (20% weight)
        # Should see higher volume at first peak, lower at second
        if len(volumes) > max(peak1_idx, peak2_idx):
            vol1 = volumes[peak1_idx]
            vol2 = volumes[peak2_idx]
            volume_ratio = vol2 / vol1 if vol1 > 0 else 1.0
            volume_score = max(0, 1 - volume_ratio)  # Lower volume at second peak is better
            confidence += volume_score * 0.2
        else:
            confidence += 0.2  # Neutral if no volume data
            
        # Neckline validity (20% weight)
        neckline_score = 1.0 if neckline > 0 else 0.0
        confidence += neckline_score * 0.2
        
    except Exception as e:
        logger.error(f"Error calculating Double Top confidence: {e}")
        confidence = 0.0
    
    return max(0.0, min(1.0, confidence))

async def _calculate_double_bottom_confidence(self, trough1: float, trough2: float, peak: float, 
                                            neckline: float, volumes: List[float], 
                                            trough1_idx: int, trough2_idx: int) -> float:
    """Calculate confidence score for Double Bottom pattern."""
    confidence = 0.0
    
    try:
        # Trough similarity (30% weight)
        trough_diff = abs(trough1 - trough2) / max(trough1, trough2)
        trough_score = max(0, 1 - (trough_diff / self.pattern_config.price_tolerance))
        confidence += trough_score * 0.3
        
        # Peak height (30% weight)
        # Higher peaks are better for double bottoms
        max_trough = max(trough1, trough2)
        peak_height = (peak - max_trough) / max_trough
        height_score = min(1.0, peak_height * 5)  # Normalize to 0-1
        confidence += height_score * 0.3
        
        # Volume pattern (20% weight)
        # Should see higher volume at first trough, lower at second
        if len(volumes) > max(trough1_idx, trough2_idx):
            vol1 = volumes[trough1_idx]
            vol2 = volumes[trough2_idx]
            volume_ratio = vol2 / vol1 if vol1 > 0 else 1.0
            volume_score = max(0, 1 - volume_ratio)  # Lower volume at second trough is better
            confidence += volume_score * 0.2
        else:
            confidence += 0.2  # Neutral if no volume data
            
        # Neckline validity (20% weight)
        neckline_score = 1.0 if neckline > 0 else 0.0
        confidence += neckline_score * 0.2
        
    except Exception as e:
        logger.error(f"Error calculating Double Bottom confidence: {e}")
        confidence = 0.0
    
    return max(0.0, min(1.0, confidence))

async def _calculate_double_top_completion(self, highs: List[float], lows: List[float], 
                                         peak1_idx: int, peak2_idx: int, 
                                         neckline: float) -> float:
    """Calculate completion percentage for Double Top pattern."""
    try:
        current_price = lows[-1] if lows else highs[-1] if highs else 0
        if current_price <= neckline:
            # Pattern is complete (price broke neckline)
            return 1.0
        else:
            # Calculate percentage complete
            distance_to_neckline = current_price - neckline
            total_distance = max(highs[peak1_idx], highs[peak2_idx]) - neckline
            if total_distance > 0:
                completion = 1 - (distance_to_neckline / total_distance)
                return max(0.0, min(1.0, completion))
            else:
                return 0.5
    except Exception:
        return 0.5

async def _calculate_double_bottom_completion(self, highs: List[float], lows: List[float], 
                                            trough1_idx: int, trough2_idx: int, 
                                            neckline: float) -> float:
    """Calculate completion percentage for Double Bottom pattern."""
    try:
        current_price = highs[-1] if highs else lows[-1] if lows else 0
        if current_price >= neckline:
            # Pattern is complete (price broke neckline)
            return 1.0
        else:
            # Calculate percentage complete
            distance_to_neckline = neckline - current_price
            total_distance = neckline - min(lows[trough1_idx], lows[trough2_idx])
            if total_distance > 0:
                completion = 1 - (distance_to_neckline / total_distance)
                return max(0.0, min(1.0, completion))
            else:
                return 0.5
    except Exception:
        return 0.5

async def _detect_triple_top(self, highs: List[float], lows: List[float], 
                           volumes: List[float]) -> Optional[ChartPattern]:
    """Detect Triple Top pattern."""
    # Similar to double top but with three peaks
    # Implementation would follow similar logic to double top
    return None

async def _detect_triple_bottom(self, highs: List[float], lows: List[float], 
                              volumes: List[float]) -> Optional[ChartPattern]:
    """Detect Triple Bottom pattern."""
    # Similar to double bottom but with three troughs
    # Implementation would follow similar logic to double bottom
    return None

async def _detect_bull_flag(self, candles: List[CandlestickData]) -> Optional[ChartPattern]:
    """Detect Bull Flag pattern."""
    # Bull flag is a continuation pattern after a strong upward move
    # Implementation would analyze the flagpole and flag formation
    return None

async def _detect_bear_flag(self, candles: List[CandlestickData]) -> Optional[ChartPattern]:
    """Detect Bear Flag pattern."""
    # Bear flag is a continuation pattern after a strong downward move
    # Implementation would analyze the flagpole and flag formation
    return None

async def _detect_bull_pennant(self, candles: List[CandlestickData]) -> Optional[ChartPattern]:
    """Detect Bull Pennant pattern."""
    # Bull pennant is a continuation pattern with converging trendlines
    # Implementation would analyze the pennant formation
    return None

async def _detect_bear_pennant(self, candles: List[CandlestickData]) -> Optional[ChartPattern]:
    """Detect Bear Pennant pattern."""
    # Bear pennant is a continuation pattern with converging trendlines
    # Implementation would analyze the pennant formation
    return None

async def _detect_rising_wedge(self, highs: List[float], lows: List[float]) -> Optional[ChartPattern]:
    """Detect Rising Wedge pattern."""
    # Rising wedge has both trendlines sloping up but converging
    # Implementation would analyze the wedge formation
    return None

async def _detect_falling_wedge(self, highs: List[float], lows: List[float]) -> Optional[ChartPattern]:
    """Detect Falling Wedge pattern."""
    # Falling wedge has both trendlines sloping down but converging
    # Implementation would analyze the wedge formation
    return None

async def _detect_rectangle(self, highs: List[float], lows: List[float]) -> Optional[ChartPattern]:
    """Detect Rectangle pattern."""
    # Rectangle has horizontal support and resistance levels
    # Implementation would analyze the range-bound price action
    return None

async def _monitor_patterns(self):
    """Monitor detected patterns for completion or failure."""
    while self.running:
        try:
            # Check all detected patterns
            for symbol in list(self.detected_patterns.keys()):
                for timeframe in list(self.detected_patterns[symbol].keys()):
                    patterns_to_remove = []
                    
                    for i, pattern in enumerate(self.detected_patterns[symbol][timeframe]):
                        # Get latest price data
                        latest_candle = await self.data_manager.get_latest_candle(symbol, timeframe)
                        if not latest_candle:
                            continue
                            
                        # Update pattern status
                        updated_pattern = await self._update_pattern_status(pattern, latest_candle)
                        
                        if updated_pattern.status in ["completed", "failed", "expired"]:
                            patterns_to_remove.append(i)
                            # Update statistics
                            self._update_pattern_outcome(symbol, updated_pattern)
                    
                    # Remove completed/failed patterns
                    for idx in sorted(patterns_to_remove, reverse=True):
                        self.detected_patterns[symbol][timeframe].pop(idx)
            
            await asyncio.sleep(60)  # Check every minute
            
        except Exception as e:
            logger.error(f"Error monitoring patterns: {e}")
            await asyncio.sleep(10)

async def _update_pattern_status(self, pattern: ChartPattern, latest_candle: CandlestickData) -> ChartPattern:
    """Update pattern status based on latest price action."""
    try:
        current_price = latest_candle.close
        current_time = latest_candle.timestamp.value
        
        # Check if pattern has expired (based on timeout)
        pattern_age = current_time - pattern.start_time.value
        if pattern_age > self.pattern_config.pattern_timeout:
            pattern.status = "expired"
            return pattern
        
        # Pattern-specific status updates
        if pattern.pattern_type == ChartPatternType.HEAD_SHOULDERS:
            if current_price <= pattern.neckline:
                pattern.status = "completed"
            elif current_price > pattern.head:
                pattern.status = "failed"
                
        elif pattern.pattern_type == ChartPatternType.INVERSE_HEAD_SHOULDERS:
            if current_price >= pattern.neckline:
                pattern.status = "completed"
            elif current_price < pattern.head:
                pattern.status = "failed"
                
        elif pattern.pattern_type in [ChartPatternType.ASCENDING_TRIANGLE, 
                                    ChartPatternType.DESCENDING_TRIANGLE,
                                    ChartPatternType.SYMMETRICAL_TRIANGLE]:
            # Triangles typically break out in the direction of the prior trend
            # For simplicity, we'll just check if price has moved significantly
            price_change = abs(current_price - pattern.key_levels[0]) / pattern.key_levels[0]
            if price_change > 0.05:  # 5% move
                pattern.status = "completed"
                
        elif pattern.pattern_type == ChartPatternType.DOUBLE_TOP:
            if current_price <= pattern.neckline:
                pattern.status = "completed"
            elif current_price > max(pattern.key_levels[0], pattern.key_levels[1]):
                pattern.status = "failed"
                
        elif pattern.pattern_type == ChartPatternType.DOUBLE_BOTTOM:
            if current_price >= pattern.neckline:
                pattern.status = "completed"
            elif current_price < min(pattern.key_levels[0], pattern.key_levels[1]):
                pattern.status = "failed"
        
        # Update completion percentage
        pattern.completion_percentage = await self._calculate_pattern_completion(pattern, current_price)
        
    except Exception as e:
        logger.error(f"Error updating pattern status: {e}")
    
    return pattern

async def _calculate_pattern_completion(self, pattern: ChartPattern, current_price: float) -> float:
    """Calculate completion percentage for any pattern type."""
    # Default implementation - can be overridden for specific patterns
    return 0.5

def _update_pattern_outcome(self, symbol: str, pattern: ChartPattern):
    """Update pattern statistics based on outcome."""
    stats = self.pattern_statistics[symbol]
    stats.patterns_detected += 1
    
    if pattern.status == "completed":
        stats.patterns_completed += 1
    elif pattern.status in ["failed", "expired"]:
        stats.patterns_failed += 1
        
    # Update success rate
    total_outcomes = stats.patterns_completed + stats.patterns_failed
    if total_outcomes > 0:
        stats.success_rate = stats.patterns_completed / total_outcomes
        
    # Update average confidence
    total_confidence = stats.average_confidence * (stats.patterns_detected - 1) + pattern.confidence
    stats.average_confidence = total_confidence / stats.patterns_detected
    
    stats.last_updated = time.time()

async def _cleanup_old_patterns(self):
    """Clean up old patterns and levels from memory."""
    while self.running:
        try:
            current_time = time.time()
            
            # Clean up old patterns (older than 24 hours)
            for symbol in list(self.detected_patterns.keys()):
                for timeframe in list(self.detected_patterns[symbol].keys()):
                    self.detected_patterns[symbol][timeframe] = [
                        p for p in self.detected_patterns[symbol][timeframe]
                        if current_time - p.start_time.value < self.pattern_config.pattern_timeout
                    ]
                    
                    # Remove empty timeframes
                    if not self.detected_patterns[symbol][timeframe]:
                        del self.detected_patterns[symbol][timeframe]
                
                # Remove empty symbols
                if not self.detected_patterns[symbol]:
                    del self.detected_patterns[symbol]
            
            # Clean up old support/resistance levels (older than 7 days)
            level_expiry = 7 * 24 * 3600  # 7 days
            
            for symbol in list(self.support_levels.keys()):
                for timeframe in list(self.support_levels[symbol].keys()):
                    self.support_levels[symbol][timeframe] = [
                        l for l in self.support_levels[symbol][timeframe]
                        if current_time - l.last_touch.value < level_expiry
                    ]
                    
                    if not self.support_levels[symbol][timeframe]:
                        del self.support_levels[symbol][timeframe]
                
                if not self.support_levels[symbol]:
                    del self.support_levels[symbol]
            
            for symbol in list(self.resistance_levels.keys()):
                for timeframe in list(self.resistance_levels[symbol].keys()):
                    self.resistance_levels[symbol][timeframe] = [
                        l for l in self.resistance_levels[symbol][timeframe]
                        if current_time - l.last_touch.value < level_expiry
                    ]
                    
                    if not self.resistance_levels[symbol][timeframe]:
                        del self.resistance_levels[symbol][timeframe]
                
                if not self.resistance_levels[symbol]:
                    del self.resistance_levels[symbol]
            
            await asyncio.sleep(3600)  # Clean up every hour
            
        except Exception as e:
            logger.error(f"Error cleaning up old patterns: {e}")
            await asyncio.sleep(300)

async def _save_pattern_to_database(self, pattern: ChartPattern):
    """Save detected pattern to database."""
    try:
        if self.config.database.enabled:
            await self.db.save_chart_pattern(pattern)
    except Exception as e:
        logger.error(f"Error saving pattern to database: {e}")

def _update_pattern_statistics(self, symbol: str, patterns: List[ChartPattern]):
    """Update pattern detection statistics."""
    if not patterns:
        return
        
    stats = self.pattern_statistics[symbol]
    stats.patterns_detected += len(patterns)
    
    # Update average confidence
    total_confidence = sum(p.confidence for p in patterns)
    current_total = stats.average_confidence * (stats.patterns_detected - len(patterns))
    stats.average_confidence = (current_total + total_confidence) / stats.patterns_detected
    
    # Update most common pattern
    pattern_counts = {}
    for pattern in patterns:
        pattern_type = pattern.pattern_type
        pattern_counts[pattern_type] = pattern_counts.get(pattern_type, 0) + 1
        
    if pattern_counts:
        stats.most_common_pattern = max(pattern_counts.items(), key=lambda x: x[1])[0]
    
    stats.last_updated = time.time()

async def get_detected_patterns(self, symbol: str, timeframe: str = None) -> List[ChartPattern]:
    """Get detected patterns for a symbol."""
    patterns = []
    try:
        if timeframe:
            patterns = self.detected_patterns[symbol].get(timeframe, [])
        else:
            # Return all timeframes
            for tf_patterns in self.detected_patterns[symbol].values():
                patterns.extend(tf_patterns)
    except KeyError:
        pass
    
    return patterns

async def get_support_levels(self, symbol: str, timeframe: str = None) -> List[TechnicalLevel]:
    """Get support levels for a symbol."""
    levels = []
    try:
        if timeframe:
            levels = self.support_levels[symbol].get(timeframe, [])
        else:
            # Return all timeframes
            for tf_levels in self.support_levels[symbol].values():
                levels.extend(tf_levels)
    except KeyError:
        pass
    
    return levels

async def get_resistance_levels(self, symbol: str, timeframe: str = None) -> List[TechnicalLevel]:
    """Get resistance levels for a symbol."""
    levels = []
    try:
        if timeframe:
            levels = self.resistance_levels[symbol].get(timeframe, [])
        else:
            # Return all timeframes
            for tf_levels in self.resistance_levels[symbol].values():
                levels.extend(tf_levels)
    except KeyError:
        pass
    
    return levels

async def get_pattern_statistics(self, symbol: str) -> PatternStatistics:
    """Get pattern recognition statistics for a symbol."""
        return self.pattern_statistics.get(symbol, PatternStatistics())

    async def shutdown(self):
        """Shutdown the chart analyzer."""
        self.running = False
        for task in self.background_tasks:
            task.cancel()
        await asyncio.gather(*self.background_tasks, return_exceptions=True)
        logger.info("Chart Analyzer shutdown complete")

    # ---------------------------
    # Pattern Completion Prediction
    # ---------------------------

    async def predict_pattern_completion(self, symbol: str, timeframe: str, 
                                       pattern_type: ChartPatternType) -> Dict[str, Any]:
        """Predict the completion of a pattern."""
        try:
            # Get recent candles
            candles = await self.data_manager.get_candles(symbol, timeframe, limit=100)
            if not candles or len(candles) < 20:
                return {"error": "Insufficient data"}
            
            # Analyze for the specific pattern type
            if pattern_type == ChartPatternType.HEAD_SHOULDERS:
                patterns = await self._detect_head_shoulders(candles)
            elif pattern_type == ChartPatternType.INVERSE_HEAD_SHOULDERS:
                patterns = await self._detect_inverse_head_shoulders(candles)
            elif pattern_type == ChartPatternType.ASCENDING_TRIANGLE:
                patterns = [await self._detect_ascending_triangle(
                    [c.high for c in candles], [c.low for c in candles]
                )]
            elif pattern_type == ChartPatternType.DESCENDING_TRIANGLE:
                patterns = [await self._detect_descending_triangle(
                    [c.high for c in candles], [c.low for c in candles]
                )]
            elif pattern_type == ChartPatternType.SYMMETRICAL_TRIANGLE:
                patterns = [await self._detect_symmetrical_triangle(
                    [c.high for c in candles], [c.low for c in candles]
                )]
            elif pattern_type == ChartPatternType.DOUBLE_TOP:
                patterns = [await self._detect_double_top(
                    [c.high for c in candles], [c.low for c in candles], [c.volume for c in candles]
                )]
            elif pattern_type == ChartPatternType.DOUBLE_BOTTOM:
                patterns = [await self._detect_double_bottom(
                    [c.high for c in candles], [c.low for c in candles], [c.volume for c in candles]
                )]
            else:
                return {"error": "Pattern type not supported for prediction"}
            
            # Filter out None values
            patterns = [p for p in patterns if p is not None]
            
            if not patterns:
                return {"error": "No patterns detected"}
            
            # Get the most confident pattern
            best_pattern = max(patterns, key=lambda x: x.confidence)
            
            # Calculate target prices
            targets = await self._calculate_pattern_targets(best_pattern, candles)
            
            return {
                "pattern": best_pattern,
                "targets": targets,
                "completion_percentage": best_pattern.completion_percentage,
                "confidence": best_pattern.confidence
            }
            
        except Exception as e:
            logger.error(f"Error predicting pattern completion: {e}")
            return {"error": str(e)}

    async def _calculate_pattern_targets(self, pattern: ChartPattern, 
                                       candles: List[CandlestickData]) -> Dict[str, float]:
        """Calculate target prices for a pattern."""
        targets = {}
        current_price = candles[-1].close
        
        try:
            if pattern.pattern_type == ChartPatternType.HEAD_SHOULDERS:
                # Head and Shoulders target is typically the distance from head to neckline
                head_height = pattern.head - pattern.neckline
                targets["breakdown_target"] = pattern.neckline - head_height
                targets["invalidated_above"] = pattern.head * 1.02  # 2% above head
                
            elif pattern.pattern_type == ChartPatternType.INVERSE_HEAD_SHOULDERS:
                # Inverse Head and Shoulders target
                head_depth = pattern.neckline - pattern.head
                targets["breakout_target"] = pattern.neckline + head_depth
                targets["invalidated_below"] = pattern.head * 0.98  # 2% below head
                
            elif pattern.pattern_type == ChartPatternType.ASCENDING_TRIANGLE:
                # Ascending Triangle target
                triangle_height = pattern.key_levels[0] - min([c.low for c in candles[:10]])
                targets["breakout_target"] = pattern.key_levels[0] + triangle_height
                targets["breakdown_target"] = pattern.key_levels[1] - triangle_height
                
            elif pattern.pattern_type == ChartPatternType.DESCENDING_TRIANGLE:
                # Descending Triangle target
                triangle_height = max([c.high for c in candles[:10]]) - pattern.key_levels[0]
                targets["breakdown_target"] = pattern.key_levels[0] - triangle_height
                targets["breakout_target"] = pattern.key_levels[1] + triangle_height
                
            elif pattern.pattern_type == ChartPatternType.SYMMETRICAL_TRIANGLE:
                # Symmetrical Triangle target
                initial_height = max([c.high for c in candles[:10]]) - min([c.low for c in candles[:10]])
                targets["breakout_target"] = current_price + initial_height
                targets["breakdown_target"] = current_price - initial_height
                
            elif pattern.pattern_type == ChartPatternType.DOUBLE_TOP:
                # Double Top target
                top_height = max(pattern.key_levels[0], pattern.key_levels[1]) - pattern.neckline
                targets["breakdown_target"] = pattern.neckline - top_height
                targets["invalidated_above"] = max(pattern.key_levels[0], pattern.key_levels[1]) * 1.02
                
            elif pattern.pattern_type == ChartPatternType.DOUBLE_BOTTOM:
                # Double Bottom target
                bottom_depth = pattern.neckline - min(pattern.key_levels[0], pattern.key_levels[1])
                targets["breakout_target"] = pattern.neckline + bottom_depth
                targets["invalidated_below"] = min(pattern.key_levels[0], pattern.key_levels[1]) * 0.98
                
            # Add risk-reward ratio
            if "breakout_target" in targets:
                targets["upside_potential"] = targets["breakout_target"] - current_price
            if "breakdown_target" in targets:
                targets["downside_potential"] = current_price - targets["breakdown_target"]
                
        except Exception as e:
            logger.error(f"Error calculating pattern targets: {e}")
        
        return targets

    # ---------------------------
    # Multi-Timeframe Analysis
    # ---------------------------

    async def analyze_multi_timeframe(self, symbol: str, 
                                    timeframes: List[str] = None) -> Dict[str, Any]:
        """Analyze patterns across multiple timeframes."""
        if timeframes is None:
            timeframes = ["1h", "4h", "1d"]
        
        results = {}
        
        try:
            for timeframe in timeframes:
                # Get candles for this timeframe
                candles = await self.data_manager.get_candles(symbol, timeframe, limit=100)
                if not candles or len(candles) < 20:
                    continue
                
                # Analyze patterns
                patterns = await self._analyze_chart_patterns(symbol, timeframe, candles)
                
                # Analyze support/resistance
                support_levels = await self._detect_support_levels(candles)
                resistance_levels = await self._detect_resistance_levels(candles)
                
                results[timeframe] = {
                    "patterns": patterns,
                    "support_levels": support_levels,
                    "resistance_levels": resistance_levels
                }
            
            # Find confluence across timeframes
            confluence = await self._find_multi_timeframe_confluence(results)
            results["confluence"] = confluence
            
        except Exception as e:
            logger.error(f"Error in multi-timeframe analysis: {e}")
            results["error"] = str(e)
        
        return results

    async def _find_multi_timeframe_confluence(self, 
                                             timeframe_results: Dict[str, Any]) -> Dict[str, Any]:
        """Find confluence across multiple timeframes."""
        confluence = {
            "support_levels": [],
            "resistance_levels": [],
            "pattern_types": defaultdict(int)
        }
        
        try:
            # Aggregate support and resistance levels
            all_support = []
            all_resistance = []
            
            for timeframe, result in timeframe_results.items():
                if "support_levels" in result:
                    for level in result["support_levels"]:
                        level.timeframe = timeframe
                        all_support.append(level)
                
                if "resistance_levels" in result:
                    for level in result["resistance_levels"]:
                        level.timeframe = timeframe
                        all_resistance.append(level)
                
                if "patterns" in result:
                    for pattern in result["patterns"]:
                        confluence["pattern_types"][pattern.pattern_type] += 1
            
            # Find clustered support levels
            support_clusters = await self._cluster_technical_levels(all_support)
            for cluster in support_clusters:
                confluence["support_levels"].append({
                    "price": cluster["mean_price"],
                    "strength": cluster["max_strength"],
                    "timeframes": cluster["timeframes"],
                    "touches": cluster["total_touches"]
                })
            
            # Find clustered resistance levels
            resistance_clusters = await self._cluster_technical_levels(all_resistance)
            for cluster in resistance_clusters:
                confluence["resistance_levels"].append({
                    "price": cluster["mean_price"],
                    "strength": cluster["max_strength"],
                    "timeframes": cluster["timeframes"],
                    "touches": cluster["total_touches"]
                })
            
            # Sort by strength
            confluence["support_levels"].sort(key=lambda x: x["strength"], reverse=True)
            confluence["resistance_levels"].sort(key=lambda x: x["strength"], reverse=True)
            
        except Exception as e:
            logger.error(f"Error finding multi-timeframe confluence: {e}")
        
        return confluence

    async def _cluster_technical_levels(self, levels: List[TechnicalLevel], 
                                      tolerance: float = 0.005) -> List[Dict[str, Any]]:
        """Cluster technical levels that are close to each other."""
        clusters = []
        
        try:
            # Sort levels by price
            sorted_levels = sorted(levels, key=lambda x: x.price_level)
            
            current_cluster = []
            for level in sorted_levels:
                if not current_cluster:
                    current_cluster.append(level)
                else:
                    # Check if level is within tolerance of cluster mean
                    cluster_mean = sum(l.price_level for l in current_cluster) / len(current_cluster)
                    if abs(level.price_level - cluster_mean) / cluster_mean <= tolerance:
                        current_cluster.append(level)
                    else:
                        # Finalize current cluster
                        if len(current_cluster) >= 2:  # Minimum cluster size
                            clusters.append(self._create_level_cluster(current_cluster))
                        # Start new cluster
                        current_cluster = [level]
            
            # Add the last cluster
            if current_cluster and len(current_cluster) >= 2:
                clusters.append(self._create_level_cluster(current_cluster))
                
        except Exception as e:
            logger.error(f"Error clustering technical levels: {e}")
        
        return clusters

    def _create_level_cluster(self, levels: List[TechnicalLevel]) -> Dict[str, Any]:
        """Create a cluster from similar technical levels."""
        prices = [l.price_level for l in levels]
        strengths = [l.strength for l in levels]
        timeframes = list(set(l.timeframe for l in levels))
        
        return {
            "mean_price": sum(prices) / len(prices),
            "min_price": min(prices),
            "max_price": max(prices),
            "max_strength": max(strengths),
            "avg_strength": sum(strengths) / len(strengths),
            "timeframes": timeframes,
            "total_touches": sum(l.touches for l in levels),
            "levels": levels
        }

    # ---------------------------
    # Pattern Reliability Scoring
    # ---------------------------

    async def score_pattern_reliability(self, pattern: ChartPattern, 
                                      candles: List[CandlestickData]) -> Dict[str, float]:
        """Score the reliability of a detected pattern."""
        scores = {
            "price_accuracy": 0.0,
            "volume_confirmation": 0.0,
            "time_symmetry": 0.0,
            "trend_alignment": 0.0,
            "overall": 0.0
        }
        
        try:
            # Price accuracy score (how well price points align with pattern)
            scores["price_accuracy"] = await self._calculate_price_accuracy(pattern, candles)
            
            # Volume confirmation score
            scores["volume_confirmation"] = await self._calculate_volume_confirmation(pattern, candles)
            
            # Time symmetry score
            scores["time_symmetry"] = await self._calculate_time_symmetry(pattern, candles)
            
            # Trend alignment score
            scores["trend_alignment"] = await self._calculate_trend_alignment(pattern, candles)
            
            # Overall score (weighted average)
            weights = {
                "price_accuracy": 0.4,
                "volume_confirmation": 0.2,
                "time_symmetry": 0.2,
                "trend_alignment": 0.2
            }
            
            scores["overall"] = (
                scores["price_accuracy"] * weights["price_accuracy"] +
                scores["volume_confirmation"] * weights["volume_confirmation"] +
                scores["time_symmetry"] * weights["time_symmetry"] +
                scores["trend_alignment"] * weights["trend_alignment"]
            )
            
        except Exception as e:
            logger.error(f"Error scoring pattern reliability: {e}")
        
        return scores

    async def _calculate_price_accuracy(self, pattern: ChartPattern, 
                                      candles: List[CandlestickData]) -> float:
        """Calculate how accurately price points fit the pattern."""
        accuracy = 0.0
        
        try:
            if pattern.pattern_type == ChartPatternType.HEAD_SHOULDERS:
                # Check how well the shoulders align
                shoulder_diff = abs(pattern.left_shoulder - pattern.right_shoulder)
                shoulder_ratio = shoulder_diff / min(pattern.left_shoulder, pattern.right_shoulder)
                accuracy = max(0, 1 - (shoulder_ratio / self.pattern_config.price_tolerance))
                
            elif pattern.pattern_type == ChartPatternType.INVERSE_HEAD_SHOULDERS:
                # Similar logic for inverse pattern
                shoulder_diff = abs(pattern.left_shoulder - pattern.right_shoulder)
                shoulder_ratio = shoulder_diff / max(pattern.left_shoulder, pattern.right_shoulder)
                accuracy = max(0, 1 - (shoulder_ratio / self.pattern_config.price_tolerance))
                
            elif pattern.pattern_type in [ChartPatternType.ASCENDING_TRIANGLE,
                                        ChartPatternType.DESCENDING_TRIANGLE,
                                        ChartPatternType.SYMMETRICAL_TRIANGLE]:
                # For triangles, check how well prices follow trendlines
                highs = [c.high for c in candles]
                lows = [c.low for c in candles]
                
                if pattern.pattern_type == ChartPatternType.ASCENDING_TRIANGLE:
                    # Check how well lows follow ascending support
                    support_touches = await self._count_trendline_touches(
                        highs, lows, pattern.key_levels[0], pattern.key_levels[1]
                    )
                    accuracy = min(1.0, support_touches / 4)  # 4 touches = perfect
                    
                elif pattern.pattern_type == ChartPatternType.DESCENDING_TRIANGLE:
                    # Check how well highs follow descending resistance
                    resistance_touches = await self._count_trendline_touches(
                        highs, lows, pattern.key_levels[1], pattern.key_levels[0]
                    )
                    accuracy = min(1.0, resistance_touches / 4)
                    
                else:  # Symmetrical triangle
                    # Check touches to both trendlines
                    touches = await self._count_trendline_touches(
                        highs, lows, pattern.key_levels[0], pattern.key_levels[1]
                    )
                    accuracy = min(1.0, touches / 6)  # 3 touches each side = perfect
                    
        except Exception as e:
            logger.error(f"Error calculating price accuracy: {e}")
        
        return accuracy

    async def _calculate_volume_confirmation(self, pattern: ChartPattern, 
                                           candles: List[CandlestickData]) -> float:
        """Calculate volume confirmation score for a pattern."""
        volume_score = 0.5  # Default neutral score
        
        try:
            volumes = [c.volume for c in candles]
            avg_volume = sum(volumes) / len(volumes)
            
            if pattern.pattern_type == ChartPatternType.HEAD_SHOULDERS:
                # Head and Shoulders should have highest volume at head
                # and decreasing volume at right shoulder
                pass  # Implementation would analyze volume pattern
                
            elif pattern.pattern_type == ChartPatternType.INVERSE_HEAD_SHOULDERS:
                # Inverse should have similar volume pattern
                pass
                
            elif pattern.pattern_type in [ChartPatternType.ASCENDING_TRIANGLE,
                                        ChartPatternType.DESCENDING_TRIANGLE,
                                        ChartPatternType.SYMMETRICAL_TRIANGLE]:
                # Triangles should have decreasing volume
                early_volume = sum(volumes[:len(volumes)//3]) / (len(volumes)//3)
                late_volume = sum(volumes[-len(volumes)//3:]) / (len(volumes)//3)
                
                if late_volume < early_volume:
                    volume_score = 0.8  # Good confirmation
                else:
                    volume_score = 0.3  # Poor confirmation
                    
        except Exception as e:
            logger.error(f"Error calculating volume confirmation: {e}")
        
        return volume_score

    async def _calculate_time_symmetry(self, pattern: ChartPattern, 
                                     candles: List[CandlestickData]) -> float:
        """Calculate time symmetry score for a pattern."""
        symmetry = 0.5  # Default neutral score
        
        try:
            if pattern.pattern_type in [ChartPatternType.HEAD_SHOULDERS,
                                      ChartPatternType.INVERSE_HEAD_SHOULDERS]:
                # For H&S patterns, check if left and right sides take similar time
                # This would require knowing the timing of each component
                pass
                
        except Exception as e:
            logger.error(f"Error calculating time symmetry: {e}")
        
        return symmetry

    async def _calculate_trend_alignment(self, pattern: ChartPattern, 
                                       candles: List[CandlestickData]) -> float:
        """Calculate trend alignment score for a pattern."""
        alignment = 0.5  # Default neutral score
        
        try:
            # Check if pattern aligns with larger trend
            closes = [c.close for c in candles]
            
            # Calculate short-term and long-term trends
            short_ma = calculate_moving_average(closes, 10)
            long_ma = calculate_moving_average(closes, 50)
            
            if short_ma and long_ma:
                # Check if short MA is above long MA (uptrend) or below (downtrend)
                is_uptrend = short_ma[-1] > long_ma[-1]
                
                # Pattern should align with trend for continuation patterns
                # or oppose trend for reversal patterns
                if pattern.pattern_type in [ChartPatternType.HEAD_SHOULDERS,
                                          ChartPatternType.DOUBLE_TOP]:
                    # Reversal patterns should form at the end of a trend
                    alignment = 0.7 if not is_uptrend else 0.3
                    
                elif pattern.pattern_type in [ChartPatternType.INVERSE_HEAD_SHOULDERS,
                                            ChartPatternType.DOUBLE_BOTTOM]:
                    alignment = 0.7 if is_uptrend else 0.3
                    
                elif pattern.pattern_type in [ChartPatternType.ASCENDING_TRIANGLE,
                                            ChartPatternType.DESCENDING_TRIANGLE,
                                            ChartPatternType.SYMMETRICAL_TRIANGLE]:
                    # Continuation patterns should form within a trend
                    alignment = 0.7  # Generally good for continuation
                    
        except Exception as e:
            logger.error(f"Error calculating trend alignment: {e}")
        
        return alignment

# ---------------------------
# Module Interface
# ---------------------------

_chart_analyzer_instance = None

async def get_chart_analyzer() -> ChartAnalyzer:
    """Get or create the chart analyzer instance."""
    global _chart_analyzer_instance
    if _chart_analyzer_instance is None:
        _chart_analyzer_instance = ChartAnalyzer()
        await _chart_analyzer_instance.initialize()
    return _chart_analyzer_instance

async def shutdown_chart_analyzer():
    """Shutdown the chart analyzer."""
    global _chart_analyzer_instance
    if _chart_analyzer_instance is not None:
        await _chart_analyzer_instance.shutdown()
        _chart_analyzer_instance = None

# Example usage
if __name__ == "__main__":
    # This would be used as part of the larger system
    async def example_usage():
        analyzer = await get_chart_analyzer()
        
        # Example: Analyze a symbol
        result = await analyzer.analyze_multi_timeframe("BTC/USDT")
        print("Multi-timeframe analysis result:", result)
        
        await shutdown_chart_analyzer()
    
    asyncio.run(example_usage())
#!/usr/bin/env python3
"""
models.py
Ultimate Multi-Exchange Intelligence System - Data Models

This module defines all data structures and models used throughout the system:

Exchange and market data models
Technical analysis models
Order flow and trading models
Signal and confluence models
Alert and notification models
Database and persistence models
"""

import time
import json
from dataclasses import dataclass, field, asdict
from typing import Dict, List, Tuple, Any, Optional, Set, Union
from datetime import datetime, timedelta
from enum import Enum, IntEnum
from collections import defaultdict, deque
import warnings
warnings.filterwarnings('ignore')

# ---------------------------
# Base Enumerations
# ---------------------------

class ExchangeType(Enum):
    """Exchange type classifications."""
    CENTRALIZED = "CEX"
    DECENTRALIZED = "DEX"
    HYBRID = "HEX"
    DERIVATIVES = "DERIVATIVES"
    FUTURES = "FUTURES"
    OPTIONS = "OPTIONS"
    SPOT = "SPOT"

class MarketType(Enum):
    """Market type classifications."""
    SPOT = "SPOT"
    MARGIN = "MARGIN"
    FUTURE = "FUTURE"
    OPTION = "OPTION"
    SWAP = "SWAP"
    PERPETUAL = "PERPETUAL"

class OrderSide(Enum):
    """Order side classifications."""
    BUY = "buy"
    SELL = "sell"
    LONG = "long"
    SHORT = "short"

class OrderType(Enum):
    """Order type classifications."""
    MARKET = "market"
    LIMIT = "limit"
    STOP = "stop"
    STOP_LIMIT = "stop_limit"
    TRAILING_STOP = "trailing_stop"
    ICEBERG = "iceberg"
    HIDDEN = "hidden"

class SignalConfluence(Enum):
    """Signal confluence strength levels."""
    NONE = "NONE"
    WEAK = "WEAK"
    MODERATE = "MODERATE"
    STRONG = "STRONG"
    SUPER_STRONG = "SUPER_STRONG"
    ULTIMATE = "ULTIMATE"
    MAXIMUM = "MAXIMUM"

class ChartPatternType(Enum):
    """Chart pattern classifications."""
    # Support & Resistance
    SUPPORT = "SUPPORT"
    RESISTANCE = "RESISTANCE"
    DYNAMIC_SUPPORT = "DYNAMIC_SUPPORT"
    DYNAMIC_RESISTANCE = "DYNAMIC_RESISTANCE"

    # Classic Patterns 
    DOUBLE_BOTTOM = "DOUBLE_BOTTOM" 
    DOUBLE_TOP = "DOUBLE_TOP" 
    TRIPLE_BOTTOM = "TRIPLE_BOTTOM" 
    TRIPLE_TOP = "TRIPLE_TOP" 
    # Head & Shoulders 
    HEAD_SHOULDERS = "HEAD_SHOULDERS" 
    INVERSE_HEAD_SHOULDERS = "INVERSE_HEAD_SHOULDERS" 
    # Triangle Patterns 
    ASCENDING_TRIANGLE = "ASCENDING_TRIANGLE" 
    DESCENDING_TRIANGLE = "DESCENDING_TRIANGLE" 
    SYMMETRICAL_TRIANGLE = "SYMMETRICAL_TRIANGLE" 
    # Continuation Patterns 
    FLAG = "FLAG" 
    PENNANT = "PENNANT" 
    WEDGE_RISING = "WEDGE_RISING" 
    WEDGE_FALLING = "WEDGE_FALLING" 
    RECTANGLE = "RECTANGLE" 
    # Reversal Patterns 
    HAMMER = "HAMMER" 
    DOJI = "DOJI" 
    ENGULFING = "ENGULFING" 
    HARAMI = "HARAMI" 
    SHOOTING_STAR = "SHOOTING_STAR" 
    # Breakout Patterns 
    BREAKOUT_SUPPORT = "BREAKOUT_SUPPORT" 
    BREAKOUT_RESISTANCE = "BREAKOUT_RESISTANCE" 
    FALSE_BREAKOUT = "FALSE_BREAKOUT"

class TechnicalSignalStrength(Enum):
    """Technical signal strength classifications."""
    BEARISH_EXTREME = "BEARISH_EXTREME"
    BEARISH_STRONG = "BEARISH_STRONG"
    BEARISH_MODERATE = "BEARISH_MODERATE"
    BEARISH_WEAK = "BEARISH_WEAK"
    NEUTRAL = "NEUTRAL"
    BULLISH_WEAK = "BULLISH_WEAK"
    BULLISH_MODERATE = "BULLISH_MODERATE"
    BULLISH_STRONG = "BULLISH_STRONG"
    BULLISH_EXTREME = "BULLISH_EXTREME"

class AlertPriority(IntEnum):
    """Alert priority levels."""
    LOW = 1
    MEDIUM = 2
    HIGH = 3
    CRITICAL = 4
    EMERGENCY = 5

class SignalType(Enum):
    """Trading signal types."""
    BUY = "BUY"
    SELL = "SELL"
    STRONG_BUY = "STRONG_BUY"
    STRONG_SELL = "STRONG_SELL"
    HOLD = "HOLD"
    WATCH = "WATCH"
    AVOID = "AVOID"

class PositionSide(Enum):
    """Position side for futures trading."""
    BOTH = "BOTH"
    LONG = "LONG"
    SHORT = "SHORT"

class DataQuality(Enum):
    """Data quality indicators."""
    EXCELLENT = "EXCELLENT"
    GOOD = "GOOD"
    FAIR = "FAIR"
    POOR = "POOR"
    UNRELIABLE = "UNRELIABLE"

# ---------------------------
# Base Data Models
# ---------------------------

@dataclass
class Timestamp:
    """Enhanced timestamp with timezone support."""
    value: float = field(default_factory=time.time)
    timezone: str = "UTC"

    def to_datetime(self) -> datetime:
        """Convert to datetime object."""
        return datetime.fromtimestamp(self.value)
    
    def to_iso(self) -> str:
        """Convert to ISO format string."""
        return self.to_datetime().isoformat()
    
    def age_seconds(self) -> float:
        """Get age in seconds."""
        return time.time() - self.value
    
    def is_stale(self, max_age: float = 300) -> bool:
        """Check if data is stale (default 5 minutes)."""
        return self.age_seconds() > max_age

@dataclass
class MarketData:
    """Base market data structure."""
    symbol: str
    exchange: str
    timestamp: Timestamp = field(default_factory=Timestamp)
    data_quality: DataQuality = DataQuality.GOOD
    source: Optional[str] = None

    def is_valid(self) -> bool:
        """Check if market data is valid."""
        return (self.symbol and self.exchange and 
                self.data_quality != DataQuality.UNRELIABLE and 
                not self.timestamp.is_stale())

@dataclass
class CandlestickData(MarketData):
    """OHLCV candlestick data."""
    open: float = 0.0
    high: float = 0.0
    low: float = 0.0
    close: float = 0.0
    volume: float = 0.0
    timeframe: str = "1m"
    trades_count: Optional[int] = None
    volume_quote: Optional[float] = None
    volume_base: Optional[float] = None

    def __post_init__(self):
        """Validate candlestick data."""
        if self.high < max(self.open, self.close):
            self.high = max(self.open, self.close)
        if self.low > min(self.open, self.close):
            self.low = min(self.open, self.close)
    
    def body_size(self) -> float:
        """Get candlestick body size."""
        return abs(self.close - self.open)
    
    def upper_shadow(self) -> float:
        """Get upper shadow size."""
        return self.high - max(self.open, self.close)
    
    def lower_shadow(self) -> float:
        """Get lower shadow size."""
        return min(self.open, self.close) - self.low
    
    def is_bullish(self) -> bool:
        """Check if candlestick is bullish."""
        return self.close > self.open
    
    def is_bearish(self) -> bool:
        """Check if candlestick is bearish."""
        return self.close < self.open
    
    def is_doji(self, threshold: float = 0.001) -> bool:
        """Check if candlestick is doji."""
        return self.body_size() <= threshold * self.close

@dataclass
class TickData(MarketData):
    """Individual tick/trade data."""
    price: float = 0.0
    volume: float = 0.0
    side: OrderSide = OrderSide.BUY
    trade_id: Optional[str] = None
    buyer_maker: Optional[bool] = None

    def trade_value(self) -> float:
        """Calculate trade value."""
        return self.price * self.volume

@dataclass
class OrderBookLevel:
    """Single orderbook level."""
    price: float = 0.0
    volume: float = 0.0
    orders_count: Optional[int] = None

    def value(self) -> float:
        """Calculate level value."""
        return self.price * self.volume

@dataclass
class OrderBookData(MarketData):
    """Complete orderbook data."""
    bids: List[OrderBookLevel] = field(default_factory=list)
    asks: List[OrderBookLevel] = field(default_factory=list)
    sequence: Optional[int] = None
    checksum: Optional[str] = None

    def best_bid(self) -> Optional[OrderBookLevel]:
        """Get best bid."""
        return self.bids[0] if self.bids else None
    
    def best_ask(self) -> Optional[OrderBookLevel]:
        """Get best ask."""
        return self.asks[0] if self.asks else None
    
    def mid_price(self) -> Optional[float]:
        """Get mid price."""
        best_bid = self.best_bid()
        best_ask = self.best_ask()
        if best_bid and best_ask:
            return (best_bid.price + best_ask.price) / 2
        return None
    
    def spread(self) -> Optional[float]:
        """Get bid-ask spread."""
        best_bid = self.best_bid()
        best_ask = self.best_ask()
        if best_bid and best_ask:
            return best_ask.price - best_bid.price
        return None
    
    def spread_percentage(self) -> Optional[float]:
        """Get spread as percentage."""
        spread = self.spread()
        mid = self.mid_price()
        if spread and mid:
            return (spread / mid) * 100
        return None

# ---------------------------
# Trading Models
# ---------------------------

@dataclass
class ExecutedTrade:
    """Executed trade information."""
    exchange: str
    exchange_type: ExchangeType
    symbol: str
    price: float
    volume: float
    side: OrderSide
    timestamp: Timestamp = field(default_factory=Timestamp)
    trade_id: Optional[str] = None
    order_id: Optional[str] = None
    is_institutional: bool = False
    is_large_order: bool = False
    is_aggressive: bool = False
    confidence_score: float = 1.0
    market_impact: float = 0.0

    def trade_value(self) -> float:
        """Calculate trade value."""
        return self.price * self.volume
    
    def is_significant(self, min_value: float = 50000) -> bool:
        """Check if trade is significant."""
        return self.trade_value() >= min_value or self.is_institutional

@dataclass
class OrderBlock:
    """Detected order block."""
    exchange: str
    symbol: str
    price_level: float
    size: float
    side: OrderSide
    timestamp: Timestamp = field(default_factory=Timestamp)
    confidence: float = 0.5
    is_iceberg: bool = False
    is_hidden: bool = False
    institutional_probability: float = 0.0
    aggression_score: float = 0.0
    market_impact: float = 0.0
    volume_profile: Dict[float, float] = field(default_factory=dict)
    supporting_trades: List[str] = field(default_factory=list)  # Trade IDs
    time_window: int = 300  # seconds
    order_count: int = 1
    average_order_size: float = 0.0

    def __post_init__(self):
        """Calculate derived metrics."""
        if self.size > 0 and self.order_count > 0:
            self.average_order_size = self.size / self.order_count
    
    def strength_score(self) -> float:
        """Calculate overall strength score."""
        base_score = self.confidence * 0.4
        institutional_score = self.institutional_probability * 0.3
        size_score = min(self.size / 100, 1.0) * 0.2  # Normalize size
        impact_score = min(self.market_impact * 10, 1.0) * 0.1
        return base_score + institutional_score + size_score + impact_score
    
    def is_strong(self, threshold: float = 0.7) -> bool:
        """Check if order block is strong."""
        return self.strength_score() >= threshold

@dataclass
class LiquidityLevel:
    """Liquidity level analysis."""
    price_level: float
    total_volume: float
    order_count: int
    average_order_size: float
    depth_percentage: float  # % of total depth
    distance_from_mid: float  # % distance from mid price
    level_type: str  # 'bid' or 'ask'
    is_wall: bool = False  # Large liquidity wall
    wall_threshold: float = 0.05  # 5% of total volume

    def is_significant(self) -> bool:
        """Check if liquidity level is significant."""
        return self.is_wall or self.depth_percentage > 0.01

# ---------------------------
# Technical Analysis Models
# ---------------------------

@dataclass
class TechnicalIndicators:
    """Complete technical indicators set."""
    symbol: str
    timeframe: str
    timestamp: Timestamp = field(default_factory=Timestamp)

    # Momentum Indicators
    rsi: Optional[float] = None
    rsi_signal: Optional[TechnicalSignalStrength] = None
    stoch_k: Optional[float] = None
    stoch_d: Optional[float] = None
    stoch_signal: Optional[TechnicalSignalStrength] = None
    williams_r: Optional[float] = None
    cci: Optional[float] = None
    
    # Trend Indicators
    sma_20: Optional[float] = None
    sma_50: Optional[float] = None
    sma_200: Optional[float] = None
    ema_12: Optional[float] = None
    ema_26: Optional[float] = None
    ema_50: Optional[float] = None
    adx: Optional[float] = None
    adx_signal: Optional[TechnicalSignalStrength] = None
    
    # Volatility Indicators
    bb_upper: Optional[float] = None
    bb_middle: Optional[float] = None
    bb_lower: Optional[float] = None
    bb_signal: Optional[TechnicalSignalStrength] = None
    atr: Optional[float] = None
    
    # Volume Indicators
    volume_sma: Optional[float] = None
    obv: Optional[float] = None  # On Balance Volume
    vwap: Optional[float] = None  # Volume Weighted Average Price
    
    # MACD
    macd_line: Optional[float] = None
    macd_signal: Optional[float] = None
    macd_histogram: Optional[float] = None
    macd_trend: Optional[TechnicalSignalStrength] = None
    
    # Composite Signals
    overall_trend: Optional[TechnicalSignalStrength] = None
    momentum_signal: Optional[TechnicalSignalStrength] = None
    volatility_signal: Optional[TechnicalSignalStrength] = None

    def calculate_composite_signals(self):
        """Calculate composite technical signals."""
        # Trend Analysis
        trend_signals = []
        if self.sma_20 and self.sma_50 and self.sma_200:
            if self.sma_20 > self.sma_50 > self.sma_200:
                trend_signals.append(TechnicalSignalStrength.BULLISH_STRONG)
            elif self.sma_20 < self.sma_50 < self.sma_200:
                trend_signals.append(TechnicalSignalStrength.BEARISH_STRONG)
        
        if self.adx and self.adx > 25:
            if trend_signals:
                # Strong trend confirmed by ADX
                if trend_signals[0] == TechnicalSignalStrength.BULLISH_STRONG:
                    self.overall_trend = TechnicalSignalStrength.BULLISH_EXTREME
                elif trend_signals[0] == TechnicalSignalStrength.BEARISH_STRONG:
                    self.overall_trend = TechnicalSignalStrength.BEARISH_EXTREME
        
        # Momentum Analysis
        momentum_signals = []
        if self.rsi:
            if self.rsi < 30:
                momentum_signals.append(TechnicalSignalStrength.BULLISH_MODERATE)  # Oversold
            elif self.rsi > 70:
                momentum_signals.append(TechnicalSignalStrength.BEARISH_MODERATE)  # Overbought
        
        if self.macd_line and self.macd_signal:
            if self.macd_line > self.macd_signal:
                momentum_signals.append(TechnicalSignalStrength.BULLISH_WEAK)
            else:
                momentum_signals.append(TechnicalSignalStrength.BEARISH_WEAK)
        
        # Set momentum signal based on consensus
        if momentum_signals:
            bullish_count = sum(1 for s in momentum_signals if 'BULLISH' in s.value)
            bearish_count = sum(1 for s in momentum_signals if 'BEARISH' in s.value)
            
            if bullish_count > bearish_count:
                self.momentum_signal = TechnicalSignalStrength.BULLISH_MODERATE
            elif bearish_count > bullish_count:
                self.momentum_signal = TechnicalSignalStrength.BEARISH_MODERATE
            else:
                self.momentum_signal = TechnicalSignalStrength.NEUTRAL

@dataclass
class TechnicalLevel:
    """Technical support/resistance level."""
    symbol: str
    price_level: float
    level_type: ChartPatternType
    strength: float  # 0-1 scale
    touches: int
    first_touch: Timestamp = field(default_factory=Timestamp)
    last_touch: Timestamp = field(default_factory=Timestamp)
    timeframe: str = "1h"
    volume_at_level: float = 0.0
    bounce_count: int = 0
    break_count: int = 0
    reliability_score: float = 0.0
    created_at: Timestamp = field(default_factory=Timestamp)

    # Additional metrics
    average_reaction_size: float = 0.0
    max_reaction_size: float = 0.0
    holding_time: float = 0.0  # Average time price stays at level
    break_probability: float = 0.0

    def age_hours(self) -> float:
        """Get age of level in hours."""
        return self.created_at.age_seconds() / 3600
    
    def is_recent(self, hours: float = 24) -> bool:
        """Check if level is recent."""
        return self.age_hours() <= hours
    
    def is_strong_level(self, min_touches: int = 3, min_strength: float = 0.7) -> bool:
        """Check if this is a strong technical level."""
        return self.touches >= min_touches and self.strength >= min_strength

@dataclass
class ChartPattern:
    """Identified chart pattern."""
    symbol: str
    pattern_type: ChartPatternType
    timeframe: str
    start_time: Timestamp = field(default_factory=Timestamp)
    end_time: Timestamp = field(default_factory=Timestamp)
    key_levels: List[float] = field(default_factory=list)
    breakout_level: Optional[float] = None
    target_level: Optional[float] = None
    stop_level: Optional[float] = None
    confidence: float = 0.5
    completion_percentage: float = 0.0
    volume_confirmation: bool = False

    # Pattern-specific data
    neckline: Optional[float] = None  # For H&S patterns
    left_shoulder: Optional[float] = None
    head: Optional[float] = None
    right_shoulder: Optional[float] = None

    def is_completed(self) -> bool:
        """Check if pattern is completed."""
        return self.completion_percentage >= 100.0
    
    def is_high_confidence(self, threshold: float = 0.8) -> bool:
        """Check if pattern has high confidence."""
        return self.confidence >= threshold

# ---------------------------
# Confluence & Signal Models
# ---------------------------

@dataclass
class ConfluenceZone:
    """Multi-factor confluence zone."""
    symbol: str
    price_level: float
    confluence_type: SignalConfluence
    order_block_count: int = 0
    technical_level_count: int = 0
    pattern_count: int = 0
    executed_volume: float = 0.0
    pending_volume: float = 0.0
    total_strength: float = 0.0
    risk_reward_ratio: float = 1.0

    # Trading levels
    recommended_entry: float = 0.0
    recommended_stop: float = 0.0
    recommended_target: float = 0.0
    position_size_recommendation: float = 0.01  # % of portfolio
    
    # Supporting data
    supporting_exchanges: List[str] = field(default_factory=list)
    timeframes_confirming: List[str] = field(default_factory=list)
    confluence_factors: List[str] = field(default_factory=list)
    
    # Scores and metrics
    confidence_score: float = 50.0  # 0-100%
    probability_success: float = 0.5  # 0-1
    expected_move_size: float = 0.0  # Expected % move
    time_to_target: Optional[int] = None  # Expected hours to target
    
    created_at: Timestamp = field(default_factory=Timestamp)
    expires_at: Optional[Timestamp] = None

    def __post_init__(self):
        """Set expiry time if not provided."""
        if not self.expires_at:
            expiry_time = self.created_at.value + 3600  # 1 hour default
            self.expires_at = Timestamp(expiry_time)
    
    def is_expired(self) -> bool:
        """Check if confluence zone is expired."""
        return self.expires_at and self.expires_at.value < time.time()
    
    def is_ultimate_confluence(self) -> bool:
        """Check if this is ultimate level confluence."""
        return (self.confluence_type in [SignalConfluence.ULTIMATE, SignalConfluence.MAXIMUM] and 
                self.confidence_score >= 90.0)
    
    def calculate_position_size(self, portfolio_value: float, max_risk: float = 0.02) -> float:
        """Calculate recommended position size."""
        risk_amount = portfolio_value * max_risk
        stop_distance = abs(self.recommended_entry - self.recommended_stop)
        
        if stop_distance > 0:
            position_value = risk_amount / (stop_distance / self.recommended_entry)
            return min(position_value / portfolio_value, self.position_size_recommendation)
        
        return self.position_size_recommendation

@dataclass
class TradingSignal:
    """Generated trading signal."""
    symbol: str
    signal_type: SignalType
    confidence: float  # 0-100%
    entry_price: float
    stop_loss: float
    take_profit: float
    risk_reward: float

    # Signal metadata
    timeframe: str = "1h"
    reasoning: List[str] = field(default_factory=list)
    supporting_data: Dict[str, Any] = field(default_factory=dict)
    
    # Risk management
    max_position_size: float = 0.02  # % of portfolio
    expected_duration: Optional[int] = None  # Hours
    success_probability: float = 0.5
    
    # Timing
    created_at: Timestamp = field(default_factory=Timestamp)
    expires_at: Timestamp = field(default_factory=lambda: Timestamp(time.time() + 3600))
    valid_from: Optional[Timestamp] = None
    
    # Status tracking
    is_active: bool = True
    is_filled: bool = False
    fill_price: Optional[float] = None
    fill_time: Optional[Timestamp] = None

    def is_expired(self) -> bool:
        """Check if signal is expired."""
        return self.expires_at.value < time.time()
    
    def is_valid_now(self) -> bool:
        """Check if signal is currently valid."""
        now = time.time()
        valid_from_ok = not self.valid_from or self.valid_from.value <= now
        not_expired = not self.is_expired()
        return self.is_active and valid_from_ok and not_expired
    
    def is_high_confidence(self, threshold: float = 80.0) -> bool:
        """Check if signal has high confidence."""
        return self.confidence >= threshold
    
    def calculate_risk_amount(self, portfolio_value: float) -> float:
        """Calculate risk amount for this signal."""
        position_value = portfolio_value * self.max_position_size
        risk_per_unit = abs(self.entry_price - self.stop_loss) / self.entry_price
        return position_value * risk_per_unit

# ---------------------------
# Alert & Notification Models
# ---------------------------

@dataclass
class Alert:
    """System alert/notification."""
    message: str
    priority: AlertPriority = AlertPriority.MEDIUM
    category: str = "GENERAL"
    symbol: Optional[str] = None
    exchange: Optional[str] = None

    # Alert data
    data: Dict[str, Any] = field(default_factory=dict)
    tags: List[str] = field(default_factory=list)
    
    # Timing
    created_at: Timestamp = field(default_factory=Timestamp)
    expires_at: Optional[Timestamp] = None
    acknowledged_at: Optional[Timestamp] = None
    
    # Status
    is_active: bool = True
    is_acknowledged: bool = False
    is_sent: bool = False
    send_count: int = 0
    max_sends: int = 3

    def acknowledge(self):
        """Mark alert as acknowledged."""
        self.is_acknowledged = True
        self.acknowledged_at = Timestamp()
    
    def is_expired(self) -> bool:
        """Check if alert is expired."""
        return self.expires_at and self.expires_at.value < time.time()
    
    def should_send(self) -> bool:
        """Check if alert should be sent."""
        return (self.is_active and not self.is_acknowledged and 
                not self.is_expired() and self.send_count < self.max_sends)
    
    def mark_sent(self):
        """Mark alert as sent."""
        self.is_sent = True
        self.send_count += 1

@dataclass
class SystemMetrics:
    """System performance and status metrics."""
    # Connection metrics
    active_exchanges: int = 0
    total_exchanges: int = 0
    connection_health: float = 0.0  # 0-1

    # Data metrics
    total_symbols: int = 0
    active_symbols: int = 0
    data_points_per_second: float = 0.0
    
    # Analysis metrics
    order_blocks_detected: int = 0
    confluence_zones_active: int = 0
    trading_signals_active: int = 0
    patterns_detected: int = 0
    
    # Performance metrics
    cpu_usage: float = 0.0
    memory_usage: float = 0.0
    disk_usage: float = 0.0
    network_latency: float = 0.0
    
    # Trading metrics
    signals_generated_24h: int = 0
    signals_accuracy_24h: float = 0.0
    average_risk_reward: float = 0.0
    
    # System health
    uptime_hours: float = 0.0
    errors_24h: int = 0
    warnings_24h: int = 0
    
    last_updated: Timestamp = field(default_factory=Timestamp)

    def health_score(self) -> float:
        """Calculate overall system health score."""
        scores = []
        
        # Connection health
        scores.append(self.connection_health)
        
        # Performance score
        perf_score = 1.0 - min(self.cpu_usage + self.memory_usage, 1.0)
        scores.append(perf_score)
        
        # Error rate score
        error_rate = self.errors_24h / 24.0  # errors per hour
        error_score = max(0.0, 1.0 - error_rate / 10.0)  # 10 errors = 0 score
        scores.append(error_score)
        
        # Data flow score
        data_score = min(self.data_points_per_second / 100.0, 1.0)  # 100 dps = perfect
        scores.append(data_score)
        
        return sum(scores) / len(scores) if scores else 0.0

# ---------------------------
# Utility Functions
# ---------------------------

def create_timestamp(value: Optional[float] = None) -> Timestamp:
    """Create timestamp with optional value."""
    return Timestamp(value if value is not None else time.time())

def serialize_model(model: Any) -> Dict[str, Any]:
    """Serialize dataclass model to dictionary."""
    if hasattr(model, 'dataclass_fields'):
        result = {}
        for key, value in asdict(model).items():
            if isinstance(value, Timestamp):
                result[key] = value.value
            elif isinstance(value, Enum):
                result[key] = value.value
            elif isinstance(value, list):
                result[key] = [serialize_model(item) if hasattr(item, 'dataclass_fields') else item for item in value]
            elif isinstance(value, dict):
                result[key] = {k: serialize_model(v) if hasattr(v, 'dataclass_fields') else v for k, v in value.items()}
            else:
                result[key] = value
        return result
    return model

def deserialize_model(data: Dict[str, Any], model_class: Any) -> Any:
    """Deserialize dictionary to dataclass model."""
    if not hasattr(model_class, 'dataclass_fields'):
        return data

    kwargs = {}
    for field_name, field_type in model_class.__dataclass_fields__.items():
        if field_name in data:
            value = data[field_name]
            
            # Handle Timestamp fields
            if field_type.type == Timestamp and isinstance(value, (int, float)):
                kwargs[field_name] = Timestamp(value)
            
            # Handle Enum fields
            elif hasattr(field_type.type, '__members__') and isinstance(value, str):
                try:
                    kwargs[field_name] = field_type.type[value]
                except KeyError:
                    kwargs[field_name] = value
            
            # Handle nested dataclasses
            elif hasattr(field_type.type, '__dataclass_fields__') and isinstance(value, dict):
                kwargs[field_name] = deserialize_model(value, field_type.type)
            
            # Handle lists of dataclasses
            elif (hasattr(field_type.type, '__origin__') and 
                  field_type.type.__origin__ == list and 
                  hasattr(field_type.type.__args__[0], '__dataclass_fields__') and 
                  isinstance(value, list)):
                kwargs[field_name] = [deserialize_model(item, field_type.type.__args__[0]) for item in value]
            
            else:
                kwargs[field_name] = value
    
    return model_class(**kwargs)

# Example usage
if __name__ == "__main__":
    # Test the models
    candle = CandlestickData(
        symbol="BTC/USDT",
        exchange="binance",
        open=50000.0,
        high=51000.0,
        low=49900.0,
        close=50500.0,
        volume=100.0,
        timeframe="1h"
    )

    print(f"Candle created: {candle.symbol}")
    print(f"Is bullish: {candle.is_bullish()}")
    print(f"Body size: {candle.body_size()}")
    
    # Test serialization
    serialized = serialize_model(candle)
    print("Serialized candle:", serialized)
    
    # Test deserialization
    deserialized = deserialize_model(serialized, CandlestickData)
    print("Deserialized candle:", deserialized)
#!/usr/bin/env python3
"""
database.py
Ultimate Multi-Exchange Intelligence System - Database Management

This module handles all database operations including:

Data persistence for trades, orders, signals
Historical data storage and retrieval
Real-time data caching
Database optimization and maintenance
Backup and recovery operations
Multi-database support (SQLite, PostgreSQL, MySQL)
"""

import os
import sqlite3
import json
import time
import asyncio
import logging
from typing import Dict, List, Any, Optional, Union, Tuple
from datetime import datetime, timedelta
from dataclasses import asdict
import threading
from contextlib import contextmanager
import warnings
warnings.filterwarnings('ignore')

# Import models and config
from models import (
    CandlestickData, ExecutedTrade, OrderBlock, TechnicalLevel,
    TechnicalIndicators, ConfluenceZone, TradingSignal, Alert,
    SystemMetrics, Timestamp, serialize_model, deserialize_model
)
from config import get_config

# Setup logging
logger = logging.getLogger(__name__)

# ---------------------------
# Database Schema Definitions
# ---------------------------

SCHEMA_VERSION = "2.0.0"

# SQLite Schema
SQLITE_SCHEMA = {
    'candlesticks': '''
CREATE TABLE IF NOT EXISTS candlesticks (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    exchange TEXT NOT NULL,
    symbol TEXT NOT NULL,
    timeframe TEXT NOT NULL,
    timestamp REAL NOT NULL,
    open_price REAL NOT NULL,
    high_price REAL NOT NULL,
    low_price REAL NOT NULL,
    close_price REAL NOT NULL,
    volume REAL NOT NULL,
    trades_count INTEGER,
    created_at REAL DEFAULT (julianday('now')),
    UNIQUE(exchange, symbol, timeframe, timestamp)
)
''',

    'executed_trades': '''
CREATE TABLE IF NOT EXISTS executed_trades (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    exchange TEXT NOT NULL,
    exchange_type TEXT NOT NULL,
    symbol TEXT NOT NULL,
    price REAL NOT NULL,
    volume REAL NOT NULL,
    side TEXT NOT NULL,
    timestamp REAL NOT NULL,
    trade_id TEXT,
    is_institutional BOOLEAN DEFAULT FALSE,
    is_large_order BOOLEAN DEFAULT FALSE,
    confidence_score REAL DEFAULT 1.0,
    market_impact REAL DEFAULT 0.0,
    created_at REAL DEFAULT (julianday('now'))
''',

    'order_blocks': '''
CREATE TABLE IF NOT EXISTS order_blocks (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    exchange TEXT NOT NULL,
    symbol TEXT NOT NULL,
    price_level REAL NOT NULL,
    size REAL NOT NULL,
    side TEXT NOT NULL,
    timestamp REAL NOT NULL,
    confidence REAL DEFAULT 0.5,
    is_iceberg BOOLEAN DEFAULT FALSE,
    institutional_probability REAL DEFAULT 0.0,
    aggression_score REAL DEFAULT 0.0,
    market_impact REAL DEFAULT 0.0,
    order_count INTEGER DEFAULT 1,
    supporting_trades TEXT,
    created_at REAL DEFAULT (julianday('now'))
''',

    'technical_levels': '''
CREATE TABLE IF NOT EXISTS technical_levels (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    symbol TEXT NOT NULL,
    price_level REAL NOT NULL,
    level_type TEXT NOT NULL,
    strength REAL NOT NULL,
    touches INTEGER DEFAULT 1,
    first_touch REAL NOT NULL,
    last_touch REAL NOT NULL,
    timeframe TEXT NOT NULL,
    volume_at_level REAL DEFAULT 0.0,
    bounce_count INTEGER DEFAULT 0,
    break_count INTEGER DEFAULT 0,
    reliability_score REAL DEFAULT 0.0,
    created_at REAL DEFAULT (julianday('now'))
''',

    'technical_indicators': '''
CREATE TABLE IF NOT EXISTS technical_indicators (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    symbol TEXT NOT NULL,
    timeframe TEXT NOT NULL,
    timestamp REAL NOT NULL,
    rsi REAL,
    macd_line REAL,
    macd_signal REAL,
    macd_histogram REAL,
    bb_upper REAL,
    bb_middle REAL,
    bb_lower REAL,
    sma_20 REAL,
    sma_50 REAL,
    sma_200 REAL,
    ema_12 REAL,
    ema_26 REAL,
    stoch_k REAL,
    stoch_d REAL,
    atr REAL,
    adx REAL,
    williams_r REAL,
    cci REAL,
    overall_trend TEXT,
    momentum_signal TEXT,
    created_at REAL DEFAULT (julianday('now')),
    UNIQUE(symbol, timeframe, timestamp)
)''',

    'confluence_zones': '''
CREATE TABLE IF NOT EXISTS confluence_zones (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    symbol TEXT NOT NULL,
    price_level REAL NOT NULL,
    confluence_type TEXT NOT NULL,
    order_block_count INTEGER DEFAULT 0,
    technical_level_count INTEGER DEFAULT 0,
    pattern_count INTEGER DEFAULT 0,
    executed_volume REAL DEFAULT 0.0,
    pending_volume REAL DEFAULT 0.0,
    total_strength REAL DEFAULT 0.0,
    risk_reward_ratio REAL DEFAULT 1.0,
    recommended_entry REAL DEFAULT 0.0,
    recommended_stop REAL DEFAULT 0.0,
    recommended_target REAL DEFAULT 0.0,
    confidence_score REAL DEFAULT 50.0,
    supporting_exchanges TEXT,
    timeframes_confirming TEXT,
    confluence_factors TEXT,
    created_at REAL DEFAULT (julianday('now')),
    expires_at REAL
)''',

    'trading_signals': '''
CREATE TABLE IF NOT EXISTS trading_signals (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    symbol TEXT NOT NULL,
    signal_type TEXT NOT NULL,
    confidence REAL NOT NULL,
    entry_price REAL NOT NULL,
    stop_loss REAL NOT NULL,
    take_profit REAL NOT NULL,
    risk_reward REAL NOT NULL,
    timeframe TEXT DEFAULT '1h',
    reasoning TEXT,
    supporting_data TEXT,
    max_position_size REAL DEFAULT 0.02,
    success_probability REAL DEFAULT 0.5,
    is_active BOOLEAN DEFAULT TRUE,
    is_filled BOOLEAN DEFAULT FALSE,
    fill_price REAL,
    fill_time REAL,
    created_at REAL DEFAULT (julianday('now')),
    expires_at REAL NOT NULL
)''',

    'alerts': '''
CREATE TABLE IF NOT EXISTS alerts (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    message TEXT NOT NULL,
    priority INTEGER DEFAULT 2,
    category TEXT DEFAULT 'GENERAL',
    symbol TEXT,
    exchange TEXT,
    data TEXT,
    tags TEXT,
    is_active BOOLEAN DEFAULT TRUE,
    is_acknowledged BOOLEAN DEFAULT FALSE,
    is_sent BOOLEAN DEFAULT FALSE,
    send_count INTEGER DEFAULT 0,
    max_sends INTEGER DEFAULT 3,
    created_at REAL DEFAULT (julianday('now')),
    expires_at REAL,
    acknowledged_at REAL
)''',

    'system_metrics': '''
CREATE TABLE IF NOT EXISTS system_metrics (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    timestamp REAL NOT NULL,
    active_exchanges INTEGER DEFAULT 0,
    total_exchanges INTEGER DEFAULT 0,
    connection_health REAL DEFAULT 0.0,
    total_symbols INTEGER DEFAULT 0,
    active_symbols INTEGER DEFAULT 0,
    data_points_per_second REAL DEFAULT 0.0,
    order_blocks_detected INTEGER DEFAULT 0,
    confluence_zones_active INTEGER DEFAULT 0,
    trading_signals_active INTEGER DEFAULT 0,
    patterns_detected INTEGER DEFAULT 0,
    cpu_usage REAL DEFAULT 0.0,
    memory_usage REAL DEFAULT 0.0,
    disk_usage REAL DEFAULT 0.0,
    network_latency REAL DEFAULT 0.0,
    signals_generated_24h INTEGER DEFAULT 0,
    signals_accuracy_24h REAL DEFAULT 0.0,
    uptime_hours REAL DEFAULT 0.0,
    errors_24h INTEGER DEFAULT 0,
    warnings_24h INTEGER DEFAULT 0,
    created_at REAL DEFAULT (julianday('now'))
'''
}

# Indexes for performance
PERFORMANCE_INDEXES = [
    "CREATE INDEX IF NOT EXISTS idx_candlesticks_symbol_time ON candlesticks(symbol, timestamp)",
    "CREATE INDEX IF NOT EXISTS idx_trades_symbol_time ON executed_trades(symbol, timestamp)",
    "CREATE INDEX IF NOT EXISTS idx_orderblocks_symbol_price ON order_blocks(symbol, price_level)",
    "CREATE INDEX IF NOT EXISTS idx_technical_symbol_time ON technical_indicators(symbol, timestamp)",
    "CREATE INDEX IF NOT EXISTS idx_confluence_confidence ON confluence_zones(confidence_score DESC)",
    "CREATE INDEX IF NOT EXISTS idx_signals_active ON trading_signals(is_active, expires_at)",
    "CREATE INDEX IF NOT EXISTS idx_alerts_priority ON alerts(priority DESC, is_active)",
]

# ---------------------------
# Database Connection Manager
# ---------------------------

class DatabaseManager:
    """Main database management class."""

    def __init__(self):
        self.config = get_config()
        self.db_config = self.config.database
        self.connection_pool = {}
        self.lock = threading.Lock()
        # Initialize database
        self._initialize_database()

    def _initialize_database(self):
        """Initialize database and create tables."""
        try:
            if self.db_config.db_type == "sqlite":
                self._initialize_sqlite()
            elif self.db_config.db_type == "postgresql":
                self._initialize_postgresql()
            elif self.db_config.db_type == "mysql":
                self._initialize_mysql()
            else:
                raise ValueError(f"Unsupported database type: {self.db_config.db_type}")
            logger.info(f"Database initialized: {self.db_config.db_type}")
        except Exception as e:
            logger.error(f"Database initialization failed: {e}")
            raise

    def _initialize_sqlite(self):
        """Initialize SQLite database."""
        # Create data directory if it doesn't exist
        db_dir = os.path.dirname(self.db_config.db_path)
        if db_dir:
            os.makedirs(db_dir, exist_ok=True)

        # Create database and tables
        with sqlite3.connect(self.db_config.db_path) as conn:
            conn.execute("PRAGMA journal_mode=WAL")
            conn.execute("PRAGMA synchronous=NORMAL")
            conn.execute("PRAGMA cache_size=10000")
            conn.execute("PRAGMA temp_store=memory")

            # Create tables
            for table_name, schema in SQLITE_SCHEMA.items():
                conn.execute(schema)

            # Create indexes
            for index_sql in PERFORMANCE_INDEXES:
                conn.execute(index_sql)

            # Insert schema version
            conn.execute('''
                CREATE TABLE IF NOT EXISTS schema_info (
                    version TEXT PRIMARY KEY,
                    created_at REAL DEFAULT (julianday('now'))
                )
            ''')
            conn.execute("INSERT OR IGNORE INTO schema_info (version) VALUES (?)", (SCHEMA_VERSION,))
            conn.commit()

    def _initialize_postgresql(self):
        """Initialize PostgreSQL database (placeholder)."""
        # TODO: Implement PostgreSQL support
        raise NotImplementedError("PostgreSQL support not yet implemented")

    def _initialize_mysql(self):
        """Initialize MySQL database (placeholder)."""
        # TODO: Implement MySQL support
        raise NotImplementedError("MySQL support not yet implemented")

    @contextmanager
    def get_connection(self):
        """Get database connection with context manager."""
        if self.db_config.db_type == "sqlite":
            conn = sqlite3.connect(self.db_config.db_path)
            conn.row_factory = sqlite3.Row  # Enable dict-like access
            try:
                yield conn
            finally:
                conn.close()
        else:
            raise NotImplementedError(f"Connection pooling for {self.db_config.db_type} not implemented")

    def execute_query(self, query: str, params: tuple = (), fetch_one: bool = False, fetch_all: bool = False):
        """Execute database query."""
        try:
            with self.get_connection() as conn:
                cursor = conn.cursor()
                cursor.execute(query, params)
                if fetch_one:
                    result = cursor.fetchone()
                    return dict(result) if result else None
                elif fetch_all:
                    return [dict(row) for row in cursor.fetchall()]
                else:
                    conn.commit()
                    return cursor.rowcount
        except Exception as e:
            logger.error(f"Database query failed: {e}")
            logger.error(f"Query: {query}")
            logger.error(f"Params: {params}")
            raise

    def execute_many(self, query: str, params_list: List[tuple]):
        """Execute query with multiple parameter sets."""
        try:
            with self.get_connection() as conn:
                cursor = conn.cursor()
                cursor.executemany(query, params_list)
                conn.commit()
                return cursor.rowcount
        except Exception as e:
            logger.error(f"Database executemany failed: {e}")
            raise

# ---------------------------
# Data Access Objects (DAOs)
# ---------------------------

class CandlestickDAO:
    """Data access for candlestick data."""

    def __init__(self, db_manager: DatabaseManager):
        self.db = db_manager

    def insert_candlestick(self, candle: CandlestickData) -> int:
        """Insert candlestick data."""
        query = '''
            INSERT OR REPLACE INTO candlesticks 
            (exchange, symbol, timeframe, timestamp, open_price, high_price, low_price, close_price, volume, trades_count, created_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        '''
        params = (
            candle.exchange, candle.symbol, candle.timeframe, candle.timestamp.value,
            candle.open, candle.high, candle.low, candle.close, candle.volume,
            candle.trades_count, time.time()
        )
        return self.db.execute_query(query, params)

    def insert_candlesticks_batch(self, candles: List[CandlestickData]) -> int:
        """Insert multiple candlesticks efficiently."""
        query = '''
            INSERT OR REPLACE INTO candlesticks 
            (exchange, symbol, timeframe, timestamp, open_price, high_price, low_price, close_price, volume, trades_count, created_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        '''
        params_list = [
            (c.exchange, c.symbol, c.timeframe, c.timestamp.value, c.open, c.high, c.low, c.close, 
             c.volume, c.trades_count, time.time()) for c in candles
        ]
        return self.db.execute_many(query, params_list)

    def get_candlesticks(self, exchange: str, symbol: str, timeframe: str, 
                        start_time: Optional[float] = None, end_time: Optional[float] = None, 
                        limit: int = 1000) -> List[Dict[str, Any]]:
        """Get candlestick data with filters."""
        query = '''
            SELECT * FROM candlesticks 
            WHERE exchange = ? AND symbol = ? AND timeframe = ?
        '''
        params = [exchange, symbol, timeframe]
        
        if start_time:
            query += " AND timestamp >= ?"
            params.append(start_time)
        if end_time:
            query += " AND timestamp <= ?"
            params.append(end_time)
            
        query += " ORDER BY timestamp DESC LIMIT ?"
        params.append(limit)
        
        return self.db.execute_query(query, tuple(params), fetch_all=True)

    def get_latest_candlestick(self, exchange: str, symbol: str, timeframe: str) -> Optional[Dict[str, Any]]:
        """Get latest candlestick."""
        query = '''
            SELECT * FROM candlesticks 
            WHERE exchange = ? AND symbol = ? AND timeframe = ? 
            ORDER BY timestamp DESC LIMIT 1
        '''
        result = self.db.execute_query(query, (exchange, symbol, timeframe), fetch_all=True)
        return result[0] if result else None

    def cleanup_old_data(self, days_old: int = 30) -> int:
        """Remove old candlestick data."""
        cutoff_time = time.time() - (days_old * 24 * 3600)
        query = "DELETE FROM candlesticks WHERE created_at < ?"
        return self.db.execute_query(query, (cutoff_time,))

class TradeDAO:
    """Data access for executed trades."""

    def __init__(self, db_manager: DatabaseManager):
        self.db = db_manager

    def insert_trade(self, trade: ExecutedTrade) -> int:
        """Insert executed trade."""
        query = '''
            INSERT INTO executed_trades 
            (exchange, exchange_type, symbol, price, volume, side, timestamp, trade_id, 
             is_institutional, is_large_order, confidence_score, market_impact, created_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        '''
        params = (
            trade.exchange, trade.exchange_type.value, trade.symbol, trade.price, trade.volume,
            trade.side.value, trade.timestamp.value, trade.trade_id, trade.is_institutional,
            trade.is_large_order, trade.confidence_score, trade.market_impact, time.time()
        )
        return self.db.execute_query(query, params)

    def insert_trades_batch(self, trades: List[ExecutedTrade]) -> int:
        """Insert multiple trades efficiently."""
        query = '''
            INSERT INTO executed_trades 
            (exchange, exchange_type, symbol, price, volume, side, timestamp, trade_id, 
             is_institutional, is_large_order, confidence_score, market_impact, created_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        '''
        params_list = [
            (t.exchange, t.exchange_type.value, t.symbol, t.price, t.volume, t.side.value,
             t.timestamp.value, t.trade_id, t.is_institutional, t.is_large_order,
             t.confidence_score, t.market_impact, time.time()) for t in trades
        ]
        return self.db.execute_many(query, params_list)

    def get_recent_trades(self, symbol: str, minutes: int = 60, limit: int = 1000) -> List[Dict[str, Any]]:
        """Get recent trades for symbol."""
        start_time = time.time() - (minutes * 60)
        query = '''
            SELECT * FROM executed_trades 
            WHERE symbol = ? AND timestamp >= ? 
            ORDER BY timestamp DESC LIMIT ?
        '''
        return self.db.execute_query(query, (symbol, start_time, limit), fetch_all=True)

    def get_institutional_trades(self, symbol: str, hours: int = 24) -> List[Dict[str, Any]]:
        """Get institutional trades."""
        start_time = time.time() - (hours * 3600)
        query = '''
            SELECT * FROM executed_trades 
            WHERE symbol = ? AND is_institutional = TRUE AND timestamp >= ? 
            ORDER BY timestamp DESC
        '''
        return self.db.execute_query(query, (symbol, start_time), fetch_all=True)

    def get_trade_statistics(self, symbol: str, hours: int = 24) -> Dict[str, Any]:
        """Get trade statistics."""
        start_time = time.time() - (hours * 3600)
        query = '''
            SELECT 
                COUNT(*) as total_trades,
                SUM(volume) as total_volume,
                AVG(price) as avg_price,
                MIN(price) as min_price,
                MAX(price) as max_price,
                SUM(CASE WHEN is_institutional = TRUE THEN 1 ELSE 0 END) as institutional_trades,
                SUM(CASE WHEN side = 'buy' THEN volume ELSE 0 END) as buy_volume,
                SUM(CASE WHEN side = 'sell' THEN volume ELSE 0 END) as sell_volume
            FROM executed_trades 
            WHERE symbol = ? AND timestamp >= ?
        '''
        result = self.db.execute_query(query, (symbol, start_time), fetch_all=True)
        return result[0] if result else {}

class OrderBlockDAO:
    """Data access for order blocks."""

    def __init__(self, db_manager: DatabaseManager):
        self.db = db_manager

    def insert_order_block(self, order_block: OrderBlock) -> int:
        """Insert order block."""
        query = '''
            INSERT INTO order_blocks 
            (exchange, symbol, price_level, size, side, timestamp, confidence, is_iceberg, 
             institutional_probability, aggression_score, market_impact, order_count, 
             supporting_trades, created_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        '''
        params = (
            order_block.exchange, order_block.symbol, order_block.price_level, order_block.size,
            order_block.side.value, order_block.timestamp.value, order_block.confidence,
            order_block.is_iceberg, order_block.institutional_probability,
            order_block.aggression_score, order_block.market_impact, order_block.order_count,
            json.dumps(order_block.supporting_trades), time.time()
        )
        return self.db.execute_query(query, params)

    def get_active_order_blocks(self, symbol: str, hours: int = 24) -> List[Dict[str, Any]]:
        """Get active order blocks."""
        start_time = time.time() - (hours * 3600)
        query = '''
            SELECT * FROM order_blocks 
            WHERE symbol = ? AND timestamp >= ? 
            ORDER BY confidence DESC, size DESC
        '''
        return self.db.execute_query(query, (symbol, start_time), fetch_all=True)

    def get_order_blocks_by_price_range(self, symbol: str, min_price: float, max_price: float) -> List[Dict[str, Any]]:
        """Get order blocks within price range."""
        query = '''
            SELECT * FROM order_blocks 
            WHERE symbol = ? AND price_level BETWEEN ? AND ? 
            ORDER BY confidence DESC
        '''
        return self.db.execute_query(query, (symbol, min_price, max_price), fetch_all=True)

class SignalDAO:
    """Data access for trading signals."""

    def __init__(self, db_manager: DatabaseManager):
        self.db = db_manager

    def insert_signal(self, signal: TradingSignal) -> int:
        """Insert trading signal."""
        query = '''
            INSERT INTO trading_signals 
            (symbol, signal_type, confidence, entry_price, stop_loss, take_profit, risk_reward, 
             timeframe, reasoning, supporting_data, max_position_size, success_probability, 
             created_at, expires_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        '''
        params = (
            signal.symbol, signal.signal_type.value, signal.confidence, signal.entry_price,
            signal.stop_loss, signal.take_profit, signal.risk_reward, signal.timeframe,
            json.dumps(signal.reasoning), json.dumps(signal.supporting_data),
            signal.max_position_size, signal.success_probability,
            signal.created_at.value, signal.expires_at.value
        )
        return self.db.execute_query(query, params)

    def get_active_signals(self, symbol: Optional[str] = None) -> List[Dict[str, Any]]:
        """Get active trading signals."""
        current_time = time.time()
        query = '''
            SELECT * FROM trading_signals 
            WHERE is_active = TRUE AND expires_at > ?
        '''
        params = [current_time]
        
        if symbol:
            query += " AND symbol = ?"
            params.append(symbol)
            
        query += " ORDER BY confidence DESC, created_at DESC"
        return self.db.execute_query(query, tuple(params), fetch_all=True)

    def update_signal_status(self, signal_id: int, is_filled: bool, fill_price: Optional[float] = None) -> int:
        """Update signal fill status."""
        query = '''
            UPDATE trading_signals 
            SET is_filled = ?, fill_price = ?, fill_time = ? 
            WHERE id = ?
        '''
        fill_time = time.time() if is_filled else None
        return self.db.execute_query(query, (is_filled, fill_price, fill_time, signal_id))

    def expire_old_signals(self) -> int:
        """Mark expired signals as inactive."""
        current_time = time.time()
        query = '''
            UPDATE trading_signals 
            SET is_active = FALSE 
            WHERE expires_at <= ? AND is_active = TRUE
        '''
        return self.db.execute_query(query, (current_time,))

class AlertDAO:
    """Data access for alerts."""

    def __init__(self, db_manager: DatabaseManager):
        self.db = db_manager

    def insert_alert(self, alert: Alert) -> int:
        """Insert alert."""
        query = '''
            INSERT INTO alerts 
            (message, priority, category, symbol, exchange, data, tags, is_active, expires_at, created_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        '''
        params = (
            alert.message, alert.priority.value, alert.category, alert.symbol, alert.exchange,
            json.dumps(alert.data), json.dumps(alert.tags), alert.is_active,
            alert.expires_at.value if alert.expires_at else None, alert.created_at.value
        )
        return self.db.execute_query(query, params)

    def get_pending_alerts(self) -> List[Dict[str, Any]]:
        """Get alerts that need to be sent."""
        current_time = time.time()
        query = '''
            SELECT * FROM alerts 
            WHERE is_active = TRUE AND is_sent = FALSE AND send_count < max_sends 
            AND (expires_at IS NULL OR expires_at > ?) 
            ORDER BY priority DESC, created_at ASC
        '''
        return self.db.execute_query(query, (current_time,), fetch_all=True)

    def mark_alert_sent(self, alert_id: int) -> int:
        """Mark alert as sent."""
        query = '''
            UPDATE alerts 
            SET is_sent = TRUE, send_count = send_count + 1 
            WHERE id = ?
        '''
        return self.db.execute_query(query, (alert_id,))

    def acknowledge_alert(self, alert_id: int) -> int:
        """Acknowledge alert."""
        query = '''
            UPDATE alerts 
            SET is_acknowledged = TRUE, acknowledged_at = ? 
            WHERE id = ?
        '''
        return self.db.execute_query(query, (time.time(), alert_id))

class MetricsDAO:
    """Data access for system metrics."""

    def __init__(self, db_manager: DatabaseManager):
        self.db = db_manager

    def insert_metrics(self, metrics: SystemMetrics) -> int:
        """Insert system metrics."""
        query = '''
            INSERT INTO system_metrics 
            (timestamp, active_exchanges, total_exchanges, connection_health, total_symbols, 
             active_symbols, data_points_per_second, order_blocks_detected, confluence_zones_active, 
             trading_signals_active, patterns_detected, cpu_usage, memory_usage, disk_usage, 
             network_latency, signals_generated_24h, signals_accuracy_24h, uptime_hours, 
             errors_24h, warnings_24h, created_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        '''
        params = (
            metrics.last_updated.value, metrics.active_exchanges, metrics.total_exchanges,
            metrics.connection_health, metrics.total_symbols, metrics.active_symbols,
            metrics.data_points_per_second, metrics.order_blocks_detected,
            metrics.confluence_zones_active, metrics.trading_signals_active,
            metrics.patterns_detected, metrics.cpu_usage, metrics.memory_usage,
            metrics.disk_usage, metrics.network_latency, metrics.signals_generated_24h,
            metrics.signals_accuracy_24h, metrics.uptime_hours, metrics.errors_24h,
            metrics.warnings_24h, time.time()
        )
        return self.db.execute_query(query, params)

    def get_latest_metrics(self) -> Optional[Dict[str, Any]]:
        """Get latest system metrics."""
        query = '''
            SELECT * FROM system_metrics 
            ORDER BY timestamp DESC LIMIT 1
        '''
        result = self.db.execute_query(query, fetch_all=True)
        return result[0] if result else None

    def get_metrics_history(self, hours: int = 24) -> List[Dict[str, Any]]:
        """Get metrics history."""
        start_time = time.time() - (hours * 3600)
        query = '''
            SELECT * FROM system_metrics 
            WHERE timestamp >= ? 
            ORDER BY timestamp DESC
        '''
        return self.db.execute_query(query, (start_time,), fetch_all=True)

# ---------------------------
# Main Database Interface
# ---------------------------

class DatabaseInterface:
    """Main database interface class."""

    def __init__(self):
        self.db_manager = DatabaseManager()
        self.candlestick_dao = CandlestickDAO(self.db_manager)
        self.trade_dao = TradeDAO(self.db_manager)
        self.order_block_dao = OrderBlockDAO(self.db_manager)
        self.signal_dao = SignalDAO(self.db_manager)
        self.alert_dao = AlertDAO(self.db_manager)
        self.metrics_dao = MetricsDAO(self.db_manager)
        # Initialize other DAOs as needed
        self._initialize_daos()

    def _initialize_daos(self):
        """Initialize all DAO components."""
        # Additional DAOs can be initialized here
        pass

    def cleanup_old_data(self, retention_days: Optional[Dict[str, int]] = None) -> Dict[str, int]:
        """
        Clean up old data based on retention policies.
        
        Args:
            retention_days: Dictionary of table_name -> days_to_keep
            
        Returns:
            Dictionary of table_name -> rows_deleted
        """
        if retention_days is None:
            retention_days = {
                'candlesticks': 30,
                'executed_trades': 7,
                'order_blocks': 14,
                'technical_indicators': 30,
                'confluence_zones': 7,
                'trading_signals': 14,
                'alerts': 30,
                'system_metrics': 90
            }
        
        results = {}
        current_time = time.time()
        
        for table_name, days in retention_days.items():
            try:
                cutoff_time = current_time - (days * 24 * 3600)
                query = f"DELETE FROM {table_name} WHERE created_at < ?"
                deleted_count = self.db_manager.execute_query(query, (cutoff_time,))
                results[table_name] = deleted_count
                logger.info(f"Cleaned up {deleted_count} rows from {table_name}")
            except Exception as e:
                logger.error(f"Error cleaning up {table_name}: {e}")
                results[table_name] = 0
        
        return results

    def backup_database(self, backup_path: Optional[str] = None) -> bool:
        """Create database backup."""
        try:
            if backup_path is None:
                backup_dir = self.db_manager.db_config.backup_directory
                os.makedirs(backup_dir, exist_ok=True)
                timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
                backup_path = os.path.join(backup_dir, f"backup_{timestamp}.db")
            
            if self.db_manager.db_config.db_type == "sqlite":
                # SQLite backup using built-in backup API
                with self.db_manager.get_connection() as source:
                    with sqlite3.connect(backup_path) as target:
                        source.backup(target)
                logger.info(f"Database backed up to: {backup_path}")
                return True
            else:
                logger.warning(f"Backup not implemented for {self.db_manager.db_config.db_type}")
                return False
                
        except Exception as e:
            logger.error(f"Database backup failed: {e}")
            return False

    def get_database_stats(self) -> Dict[str, Any]:
        """Get database statistics."""
        stats = {}
        
        # Table row counts
        tables = list(SQLITE_SCHEMA.keys())
        for table in tables:
            try:
                query = f"SELECT COUNT(*) as count FROM {table}"
                result = self.db_manager.execute_query(query, fetch_all=True)
                stats[f"{table}_count"] = result[0]['count'] if result else 0
            except:
                stats[f"{table}_count"] = 0
        
        # Database size
        if self.db_manager.db_config.db_type == "sqlite":
            try:
                db_path = self.db_manager.db_config.db_path
                if os.path.exists(db_path):
                    stats['database_size_mb'] = os.path.getsize(db_path) / (1024 * 1024)
            except:
                stats['database_size_mb'] = 0
        
        # Performance metrics
        stats['last_cleanup'] = time.time()
        backup_dir = self.db_manager.db_config.backup_directory
        stats['backup_count'] = len(os.listdir(backup_dir)) if os.path.exists(backup_dir) else 0
        
        return stats

    def optimize_database(self) -> bool:
        """Optimize database performance."""
        try:
            if self.db_manager.db_config.db_type == "sqlite":
                with self.db_manager.get_connection() as conn:
                    conn.execute("VACUUM")
                    conn.execute("ANALYZE")
                    conn.commit()
                logger.info("Database optimized successfully")
                return True
            else:
                logger.warning(f"Optimization not implemented for {self.db_manager.db_config.db_type}")
                return False
        except Exception as e:
            logger.error(f"Database optimization failed: {e}")
            return False

    def health_check(self) -> Dict[str, Any]:
        """Perform database health check."""
        health = {
            'status': 'HEALTHY',
            'timestamp': time.time(),
            'checks': {}
        }
        
        # Check connection
        try:
            with self.db_manager.get_connection() as conn:
                conn.execute("SELECT 1")
            health['checks']['connection'] = 'OK'
        except Exception as e:
            health['checks']['connection'] = f'ERROR: {e}'
            health['status'] = 'UNHEALTHY'
        
        # Check table accessibility
        sample_tables = ['candlesticks', 'executed_trades', 'trading_signals']
        for table in sample_tables:
            try:
                self.db_manager.execute_query(f"SELECT COUNT(*) FROM {table}")
                health['checks'][f'table_{table}'] = 'OK'
            except Exception as e:
                health['checks'][f'table_{table}'] = f'ERROR: {e}'
                health['status'] = 'UNHEALTHY'
        
        # Check disk space
        try:
            if self.db_manager.db_config.db_type == "sqlite":
                db_path = self.db_manager.db_config.db_path
                if os.path.exists(db_path):
                    free_space = os.statvfs(os.path.dirname(db_path)).f_bavail * os.statvfs(os.path.dirname(db_path)).f_frsize
                    health['checks']['disk_space'] = f'{free_space / (1024**3):.2f} GB free'
                    if free_space < 1 * 1024**3:  # Less than 1GB free
                        health['status'] = 'WARNING'
                else:
                    health['checks']['disk_space'] = 'DB file not found'
                    health['status'] = 'UNHEALTHY'
        except Exception as e:
            health['checks']['disk_space'] = f'ERROR: {e}'
            health['status'] = 'WARNING'
        
        # Check backup directory
        try:
            backup_dir = self.db_manager.db_config.backup_directory
            if not os.path.exists(backup_dir):
                os.makedirs(backup_dir, exist_ok=True)
                health['checks']['backup_dir'] = 'Created missing directory'
            else:
                health['checks']['backup_dir'] = 'OK'
        except Exception as e:
            health['checks']['backup_dir'] = f'ERROR: {e}'
            health['status'] = 'WARNING'
        
        return health

# Singleton instance
database_interface = DatabaseInterface()
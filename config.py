#!/usr/bin/env python3
"""
config.py
Ultimate Multi-Exchange Intelligence System - Configuration Management

This module handles all system configurations including:

Exchange API credentials and settings
Symbol and timeframe configurations
Analysis parameters and thresholds
System settings and logging
Environment management
Risk management parameters
"""

import os
import json
import logging
from typing import Dict, List, Any, Optional
from dataclasses import dataclass, field, asdict
from enum import Enum
import warnings
warnings.filterwarnings('ignore')

class LogLevel(Enum):
    """Logging level enumeration."""
    DEBUG = "DEBUG"
    INFO = "INFO"
    WARNING = "WARNING"
    ERROR = "ERROR"
    CRITICAL = "CRITICAL"

class ExchangeType(Enum):
    """Exchange type classifications."""
    CENTRALIZED = "CEX"
    DECENTRALIZED = "DEX"
    DERIVATIVES = "DERIVATIVES"
    HYBRID = "HYBRID"

@dataclass
class ExchangeConfig:
    """Exchange configuration settings."""
    name: str
    exchange_type: ExchangeType
    enabled: bool = True
    api_key: Optional[str] = None
    secret: Optional[str] = None
    password: Optional[str] = None
    sandbox: bool = False
    rate_limit: int = 1200
    timeout: int = 30000
    supports_orderbook: bool = True
    supports_trades: bool = True
    supports_ohlcv: bool = True
    supports_websocket: bool = True
    fee_rate: float = 0.001
    min_order_size: float = 0.001
    max_order_size: float = 10000.0
    precision: int = 8

@dataclass
class SymbolConfig:
    """Symbol-specific configuration."""
    symbol: str
    base_asset: str
    quote_asset: str
    enabled: bool = True
    min_price: float = 0.0001
    max_price: float = 100000.0
    min_volume: float = 0.001
    max_volume: float = 1000000.0
    tick_size: float = 0.0001
    lot_size: float = 0.001
    priority: int = 1  # 1=High, 2=Medium, 3=Low

@dataclass
class TechnicalAnalysisConfig:
    """Technical analysis parameters."""
    # RSI Settings
    rsi_period: int = 14
    rsi_oversold: float = 30.0
    rsi_overbought: float = 70.0

    # MACD Settings 
    macd_fast: int = 12
    macd_slow: int = 26
    macd_signal: int = 9
    
    # Moving Average Settings 
    sma_short: int = 20
    sma_medium: int = 50
    sma_long: int = 200
    ema_short: int = 12
    ema_long: int = 26
    
    # Bollinger Bands 
    bb_period: int = 20
    bb_std_dev: float = 2.0
    
    # ATR Settings 
    atr_period: int = 14
    
    # ADX Settings 
    adx_period: int = 14
    adx_trending: float = 25.0
    
    # Stochastic Settings 
    stoch_k_period: int = 14
    stoch_d_period: int = 3
    stoch_oversold: float = 20.0
    stoch_overbought: float = 80.0
    
    # Williams %R Settings 
    williams_period: int = 14
    
    # CCI Settings 
    cci_period: int = 14
    cci_oversold: float = -100.0
    cci_overbought: float = 100.0

@dataclass
class OrderBlockConfig:
    """Order block detection parameters."""
    min_volume_threshold: float = 50.0
    min_price_impact: float = 0.001  # 0.1%
    institutional_volume_threshold: float = 100000.0  # $100k
    confidence_threshold: float = 0.6
    iceberg_detection_threshold: int = 5  # minimum orders
    time_window: int = 300  # 5 minutes
    max_blocks_per_symbol: int = 10
    volume_clustering_tolerance: float = 0.002  # 0.2%
    price_level_tolerance: float = 0.001  # 0.1%

@dataclass
class ConfluenceConfig:
    """Confluence detection parameters."""
    price_tolerance: float = 0.002  # 0.2% price tolerance for grouping levels
    min_confirmations: int = 2
    max_confluence_zones: int = 15

    # Confluence strength thresholds 
    weak_threshold: float = 1.0
    moderate_threshold: float = 1.5
    strong_threshold: float = 2.0
    super_strong_threshold: float = 3.0
    ultimate_threshold: float = 4.0
    
    # Confidence scoring weights 
    order_block_weight: float = 15.0
    technical_level_weight: float = 10.0
    strength_weight: float = 25.0
    base_confidence: float = 50.0

@dataclass
class RiskManagementConfig:
    """Risk management parameters."""
    max_risk_per_trade: float = 0.02  # 2% max risk
    min_risk_reward_ratio: float = 1.5
    max_risk_reward_ratio: float = 10.0
    stop_loss_buffer: float = 0.005  # 0.5% buffer
    take_profit_multiplier: float = 2.0
    max_open_positions: int = 5
    max_daily_trades: int = 20
    max_portfolio_risk: float = 0.10  # 10% total portfolio risk

@dataclass
class SignalConfig:
    """Signal generation parameters."""
    min_confidence: float = 70.0
    signal_expiry: int = 300  # 5 minutes
    max_signals_per_symbol: int = 3

    # Signal strength thresholds 
    weak_signal_threshold: float = 60.0
    moderate_signal_threshold: float = 70.0
    strong_signal_threshold: float = 80.0
    super_strong_signal_threshold: float = 90.0

@dataclass
class AlertConfig:
    """Alert system configuration."""
    enabled: bool = True
    max_alerts_per_minute: int = 10
    alert_expiry: int = 600  # 10 minutes

    # Alert priorities 
    critical_alerts: bool = True
    high_alerts: bool = True
    medium_alerts: bool = True
    low_alerts: bool = False
    
    # Notification channels 
    console_alerts: bool = True
    file_alerts: bool = True
    webhook_url: Optional[str] = None
    email_alerts: bool = False
    telegram_alerts: bool = False

@dataclass
class DisplayConfig:
    """Display system configuration."""
    refresh_rate: float = 2.0  # seconds
    max_table_rows: int = 15
    show_colors: bool = True
    compact_mode: bool = False
    auto_resize: bool = True

    # Table configurations 
    show_exchange_status: bool = True
    show_market_overview: bool = True
    show_confluence_zones: bool = True
    show_trading_signals: bool = True
    show_order_blocks: bool = True
    show_technical_analysis: bool = True
    show_pattern_analysis: bool = True

@dataclass
class DatabaseConfig:
    """Database configuration."""
    enabled: bool = True
    db_type: str = "sqlite"  # sqlite, postgresql, mysql
    db_path: str = "data/intelligence_system.db"
    backup_enabled: bool = True
    backup_interval: int = 3600  # 1 hour
    max_backup_files: int = 10

    # Data retention 
    trades_retention_days: int = 30
    orderbook_retention_days: int = 7
    signals_retention_days: int = 14
    patterns_retention_days: int = 30

class UltimateConfig:
    """Main configuration class for Ultimate Multi-Exchange Intelligence System."""

    def __init__(self, config_file: str = "ultimate_config.json"):
        self.config_file = config_file
        self.logger = self._setup_logging()
        
        # Initialize configurations
        self.system = self._init_system_config()
        self.exchanges = self._init_exchange_configs()
        self.symbols = self._init_symbol_configs()
        self.timeframes = self._init_timeframe_configs()
        self.technical_analysis = TechnicalAnalysisConfig()
        self.order_blocks = OrderBlockConfig()
        self.confluence = ConfluenceConfig()
        self.risk_management = RiskManagementConfig()
        self.signals = SignalConfig()
        self.alerts = AlertConfig()
        self.display = DisplayConfig()
        self.database = DatabaseConfig()
        
        # Load or create configuration file
        self._load_or_create_config()

    def _setup_logging(self) -> logging.Logger:
        """Setup logging configuration."""
        # Create logs directory if it doesn't exist
        os.makedirs("logs", exist_ok=True)
        
        # Configure logging
        logging.basicConfig(
            level=logging.INFO,
            format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
            handlers=[
                logging.FileHandler('logs/ultimate_intelligence.log'),
                logging.StreamHandler()
            ]
        )
        return logging.getLogger(__name__)

    def _init_system_config(self) -> Dict[str, Any]:
        """Initialize system-wide configuration."""
        return {
            "name": "Ultimate Multi-Exchange Intelligence System",
            "version": "2.0.0",
            "author": "Advanced Trading Systems",
            "description": "Multi-exchange trading intelligence with advanced chart analysis",
            
            # System settings
            "debug_mode": False,
            "log_level": LogLevel.INFO.value,
            "max_memory_usage": 2048,  # MB
            "max_cpu_usage": 80,  # %
            
            # Performance settings
            "async_workers": 10,
            "thread_pool_size": 20,
            "connection_pool_size": 50,
            
            # Update intervals
            "data_update_interval": 1.0,  # seconds
            "analysis_update_interval": 5.0,  # seconds
            "display_update_interval": 2.0,  # seconds
            
            # Directories
            "data_directory": "data",
            "logs_directory": "logs",
            "backup_directory": "backups",
            "cache_directory": "cache",
            
            # Cache settings
            "enable_caching": True,
            "cache_expiry": 300,  # 5 minutes
            "max_cache_size": 1000,  # items
        }

    def _init_exchange_configs(self) -> Dict[str, ExchangeConfig]:
        """Initialize exchange configurations."""
        exchanges = {
            "binance": ExchangeConfig(
                name="binance",
                exchange_type=ExchangeType.CENTRALIZED,
                rate_limit=1200,
                timeout=30000,
                fee_rate=0.001,
                precision=8
            ),
            "bybit": ExchangeConfig(
                name="bybit",
                exchange_type=ExchangeType.CENTRALIZED,
                rate_limit=600,
                timeout=30000,
                fee_rate=0.001,
                precision=6
            ),
            "okx": ExchangeConfig(
                name="okx",
                exchange_type=ExchangeType.CENTRALIZED,
                rate_limit=600,
                timeout=30000,
                fee_rate=0.001,
                precision=8
            ),
            "bitmex": ExchangeConfig(
                name="bitmex",
                exchange_type=ExchangeType.DERIVATIVES,
                rate_limit=300,
                timeout=30000,
                fee_rate=0.00075,
                precision=6
            ),
            "deribit": ExchangeConfig(
                name="deribit",
                exchange_type=ExchangeType.DERIVATIVES,
                rate_limit=300,
                timeout=30000,
                fee_rate=0.0005,
                precision=4
            ),
            "kraken": ExchangeConfig(
                name="kraken",
                exchange_type=ExchangeType.CENTRALIZED,
                rate_limit=120,
                timeout=30000,
                fee_rate=0.0016,
                precision=8,
                enabled=False  # Disabled by default
            ),
            "coinbase": ExchangeConfig(
                name="coinbase",
                exchange_type=ExchangeType.CENTRALIZED,
                rate_limit=10,
                timeout=30000,
                fee_rate=0.005,
                precision=8,
                enabled=False  # Disabled by default
            )
        }
        
        # Load API credentials from environment variables
        for exchange_name, config in exchanges.items():
            api_key_env = f"{exchange_name.upper()}_API_KEY"
            secret_env = f"{exchange_name.upper()}_SECRET"
            password_env = f"{exchange_name.upper()}_PASSWORD"
            
            config.api_key = os.getenv(api_key_env)
            config.secret = os.getenv(secret_env)
            config.password = os.getenv(password_env)
            
            # Disable exchange if no API credentials
            if not config.api_key and not config.secret:
                self.logger.warning(f"No API credentials for {exchange_name}, running in read-only mode")
                
        return exchanges

    def _init_symbol_configs(self) -> Dict[str, SymbolConfig]:
        """Initialize symbol configurations."""
        return {
            "BTC/USDT": SymbolConfig(
                symbol="BTC/USDT",
                base_asset="BTC",
                quote_asset="USDT",
                priority=1,
                min_price=1000.0,
                max_price=200000.0,
                min_volume=0.001,
                max_volume=100.0,
                tick_size=0.01,
                lot_size=0.001
            ),
            "ETH/USDT": SymbolConfig(
                symbol="ETH/USDT",
                base_asset="ETH",
                quote_asset="USDT",
                priority=1,
                min_price=100.0,
                max_price=10000.0,
                min_volume=0.01,
                max_volume=1000.0,
                tick_size=0.01,
                lot_size=0.01
            ),
            "SOL/USDT": SymbolConfig(
                symbol="SOL/USDT",
                base_asset="SOL",
                quote_asset="USDT",
                priority=2,
                min_price=10.0,
                max_price=1000.0,
                min_volume=0.1,
                max_volume=10000.0,
                tick_size=0.001,
                lot_size=0.1
            ),
            "DOGE/USDT": SymbolConfig(
                symbol="DOGE/USDT",
                base_asset="DOGE",
                quote_asset="USDT",
                priority=2,
                min_price=0.01,
                max_price=10.0,
                min_volume=1.0,
                max_volume=100000.0,
                tick_size=0.00001,
                lot_size=1.0
            ),
            "ADA/USDT": SymbolConfig(
                symbol="ADA/USDT",
                base_asset="ADA",
                quote_asset="USDT",
                priority=2,
                min_price=0.1,
                max_price=10.0,
                min_volume=1.0,
                max_volume=50000.0,
                tick_size=0.0001,
                lot_size=1.0
            ),
            "MATIC/USDT": SymbolConfig(
                symbol="MATIC/USDT",
                base_asset="MATIC",
                quote_asset="USDT",
                priority=3,
                min_price=0.1,
                max_price=10.0,
                min_volume=1.0,
                max_volume=100000.0,
                tick_size=0.0001,
                lot_size=1.0,
                enabled=False  # Disabled by default
            )
        }

    def _init_timeframe_configs(self) -> Dict[str, Dict[str, Any]]:
        """Initialize timeframe configurations."""
        return {
            "1m": {
                "name": "1 Minute",
                "seconds": 60,
                "enabled": False,  # High frequency, disabled by default
                "priority": 3,
                "max_candles": 1000
            },
            "5m": {
                "name": "5 Minutes",
                "seconds": 300,
                "enabled": True,
                "priority": 1,
                "max_candles": 500
            },
            "15m": {
                "name": "15 Minutes",
                "seconds": 900,
                "enabled": True,
                "priority": 1,
                "max_candles": 500
            },
            "30m": {
                "name": "30 Minutes",
                "seconds": 1800,
                "enabled": True,
                "priority": 2,
                "max_candles": 400
            },
            "1h": {
                "name": "1 Hour",
                "seconds": 3600,
                "enabled": True,
                "priority": 1,
                "max_candles": 500
            },
            "4h": {
                "name": "4 Hours",
                "seconds": 14400,
                "enabled": True,
                "priority": 1,
                "max_candles": 300
            },
            "1d": {
                "name": "1 Day",
                "seconds": 86400,
                "enabled": True,
                "priority": 1,
                "max_candles": 200
            },
            "1w": {
                "name": "1 Week",
                "seconds": 604800,
                "enabled": False,  # Long term, disabled by default
                "priority": 3,
                "max_candles": 100
            }
        }

    def _load_or_create_config(self):
        """Load existing config or create default one."""
        try:
            if os.path.exists(self.config_file):
                self.logger.info(f"Loading configuration from {self.config_file}")
                self._load_config()
            else:
                self.logger.info(f"Creating default configuration file: {self.config_file}")
                self._create_default_config()
        except Exception as e:
            self.logger.error(f"Error with configuration file: {e}")
            self.logger.info("Using default configuration")

    def _load_config(self):
        """Load configuration from file."""
        try:
            with open(self.config_file, 'r', encoding='utf-8') as f:
                config_data = json.load(f)
            
            # Update configurations from loaded data
            if "system" in config_data:
                self.system.update(config_data["system"])
                
            if "technical_analysis" in config_data:
                for key, value in config_data["technical_analysis"].items():
                    if hasattr(self.technical_analysis, key):
                        setattr(self.technical_analysis, key, value)
                        
            if "order_blocks" in config_data:
                for key, value in config_data["order_blocks"].items():
                    if hasattr(self.order_blocks, key):
                        setattr(self.order_blocks, key, value)
                        
            if "confluence" in config_data:
                for key, value in config_data["confluence"].items():
                    if hasattr(self.confluence, key):
                        setattr(self.confluence, key, value)
                        
            if "risk_management" in config_data:
                for key, value in config_data["risk_management"].items():
                    if hasattr(self.risk_management, key):
                        setattr(self.risk_management, key, value)
                        
            if "signals" in config_data:
                for key, value in config_data["signals"].items():
                    if hasattr(self.signals, key):
                        setattr(self.signals, key, value)
                        
            if "alerts" in config_data:
                for key, value in config_data["alerts"].items():
                    if hasattr(self.alerts, key):
                        setattr(self.alerts, key, value)
                        
            if "display" in config_data:
                for key, value in config_data["display"].items():
                    if hasattr(self.display, key):
                        setattr(self.display, key, value)
                        
            if "database" in config_data:
                for key, value in config_data["database"].items():
                    if hasattr(self.database, key):
                        setattr(self.database, key, value)
            
            # Update symbol and timeframe enabled status
            if "enabled_symbols" in config_data:
                for symbol in config_data["enabled_symbols"]:
                    if symbol in self.symbols:
                        self.symbols[symbol].enabled = True
                        
            if "enabled_timeframes" in config_data:
                for timeframe in config_data["enabled_timeframes"]:
                    if timeframe in self.timeframes:
                        self.timeframes[timeframe]["enabled"] = True
                        
            if "enabled_exchanges" in config_data:
                for exchange in config_data["enabled_exchanges"]:
                    if exchange in self.exchanges:
                        self.exchanges[exchange].enabled = True
                        
            self.logger.info("Configuration loaded successfully")
            
        except Exception as e:
            self.logger.error(f"Error loading configuration: {e}")
            raise

    def _create_default_config(self):
        """Create default configuration file."""
        try:
            config_data = {
                "system": self.system,
                "technical_analysis": asdict(self.technical_analysis),
                "order_blocks": asdict(self.order_blocks),
                "confluence": asdict(self.confluence),
                "risk_management": asdict(self.risk_management),
                "signals": asdict(self.signals),
                "alerts": asdict(self.alerts),
                "display": asdict(self.display),
                "database": asdict(self.database),
                "enabled_symbols": [symbol for symbol, config in self.symbols.items() if config.enabled],
                "enabled_timeframes": [tf for tf, config in self.timeframes.items() if config["enabled"]],
                "enabled_exchanges": [ex for ex, config in self.exchanges.items() if config.enabled],
                "_metadata": {
                    "created": "2024",
                    "version": "2.0.0",
                    "description": "Ultimate Multi-Exchange Intelligence System Configuration",
                    "note": "Modify this file to customize system behavior"
                }
            }
            
            # Create directory if it doesn't exist
            os.makedirs(os.path.dirname(self.config_file) if os.path.dirname(self.config_file) else '.', exist_ok=True)
            
            with open(self.config_file, 'w', encoding='utf-8') as f:
                json.dump(config_data, f, indent=4, ensure_ascii=False)
                
            self.logger.info(f"Default configuration created: {self.config_file}")
            
        except Exception as e:
            self.logger.error(f"Error creating default configuration: {e}")
            raise

    def save_config(self):
        """Save current configuration to file."""
        try:
            self._create_default_config()
            self.logger.info("Configuration saved successfully")
        except Exception as e:
            self.logger.error(f"Error saving configuration: {e}")
            raise

    def get_enabled_symbols(self) -> List[str]:
        """Get list of enabled symbols."""
        return [symbol for symbol, config in self.symbols.items() if config.enabled]

    def get_enabled_timeframes(self) -> List[str]:
        """Get list of enabled timeframes."""
        return [tf for tf, config in self.timeframes.items() if config["enabled"]]

    def get_enabled_exchanges(self) -> List[str]:
        """Get list of enabled exchanges."""
        return [exchange for exchange, config in self.exchanges.items() if config.enabled]

    def get_exchange_config(self, exchange_name: str) -> Optional[ExchangeConfig]:
        """Get configuration for specific exchange."""
        return self.exchanges.get(exchange_name)

    def get_symbol_config(self, symbol: str) -> Optional[SymbolConfig]:
        """Get configuration for specific symbol."""
        return self.symbols.get(symbol)

    def get_timeframe_config(self, timeframe: str) -> Optional[Dict[str, Any]]:
        """Get configuration for specific timeframe."""
        return self.timeframes.get(timeframe)

    def enable_exchange(self, exchange_name: str):
        """Enable specific exchange."""
        if exchange_name in self.exchanges:
            self.exchanges[exchange_name].enabled = True
            self.logger.info(f"Exchange {exchange_name} enabled")
        else:
            self.logger.warning(f"Exchange {exchange_name} not found")

    def disable_exchange(self, exchange_name: str):
        """Disable specific exchange."""
        if exchange_name in self.exchanges:
            self.exchanges[exchange_name].enabled = False
            self.logger.info(f"Exchange {exchange_name} disabled")
        else:
            self.logger.warning(f"Exchange {exchange_name} not found")

    def enable_symbol(self, symbol: str):
        """Enable specific symbol."""
        if symbol in self.symbols:
            self.symbols[symbol].enabled = True
            self.logger.info(f"Symbol {symbol} enabled")
        else:
            self.logger.warning(f"Symbol {symbol} not found")

    def disable_symbol(self, symbol: str):
        """Disable specific symbol."""
        if symbol in self.symbols:
            self.symbols[symbol].enabled = False
            self.logger.info(f"Symbol {symbol} disabled")
        else:
            self.logger.warning(f"Symbol {symbol} not found")

    def enable_timeframe(self, timeframe: str):
        """Enable specific timeframe."""
        if timeframe in self.timeframes:
            self.timeframes[timeframe]["enabled"] = True
            self.logger.info(f"Timeframe {timeframe} enabled")
        else:
            self.logger.warning(f"Timeframe {timeframe} not found")

    def disable_timeframe(self, timeframe: str):
        """Disable specific timeframe."""
        if timeframe in self.timeframes:
            self.timeframes[timeframe]["enabled"] = False
            self.logger.info(f"Timeframe {timeframe} disabled")
        else:
            self.logger.warning(f"Timeframe {timeframe} not found")

    def validate_config(self) -> List[str]:
        """Validate configuration and return list of issues."""
        issues = []
        
        # Check if at least one exchange is enabled
        if not self.get_enabled_exchanges():
            issues.append("No exchanges are enabled")
            
        # Check if at least one symbol is enabled
        if not self.get_enabled_symbols():
            issues.append("No symbols are enabled")
            
        # Check if at least one timeframe is enabled
        if not self.get_enabled_timeframes():
            issues.append("No timeframes are enabled")
            
        # Validate risk management settings
        if self.risk_management.max_risk_per_trade <= 0 or self.risk_management.max_risk_per_trade > 0.1:
            issues.append("Max risk per trade should be between 0 and 10%")
            
        if self.risk_management.min_risk_reward_ratio < 1.0:
            issues.append("Minimum risk/reward ratio should be at least 1.0")
            
        # Validate technical analysis settings
        if self.technical_analysis.rsi_period < 2 or self.technical_analysis.rsi_period > 50:
            issues.append("RSI period should be between 2 and 50")
            
        if self.technical_analysis.rsi_oversold >= self.technical_analysis.rsi_overbought:
            issues.append("RSI oversold level should be less than overbought level")
            
        # Validate order block settings
        if self.order_blocks.min_volume_threshold <= 0:
            issues.append("Minimum volume threshold should be greater than 0")
            
        if self.order_blocks.confidence_threshold < 0.1 or self.order_blocks.confidence_threshold > 1.0:
            issues.append("Order block confidence threshold should be between 0.1 and 1.0")
            
        # Validate confluence settings
        if self.confluence.min_confirmations < 2:
            issues.append("Minimum confirmations should be at least 2")
            
        if self.confluence.price_tolerance <= 0 or self.confluence.price_tolerance > 0.01:
            issues.append("Price tolerance should be between 0 and 1%")
            
        # Create necessary directories
        directories = [
            self.system["data_directory"],
            self.system["logs_directory"],
            self.system["backup_directory"],
            self.system["cache_directory"]
        ]
        
        for directory in directories:
            try:
                os.makedirs(directory, exist_ok=True)
            except Exception as e:
                issues.append(f"Cannot create directory {directory}: {e}")
                
        if issues:
            for issue in issues:
                self.logger.warning(f"Configuration issue: {issue}")
        else:
            self.logger.info("Configuration validation passed")
            
        return issues

    def get_status(self) -> Dict[str, Any]:
        """Get system configuration status."""
        return {
            "system": {
                "name": self.system["name"],
                "version": self.system["version"],
                "debug_mode": self.system["debug_mode"],
                "log_level": self.system["log_level"]
            },
            "exchanges": {
                "total": len(self.exchanges),
                "enabled": len(self.get_enabled_exchanges()),
                "with_credentials": len([e for e in self.exchanges.values() if e.api_key and e.secret])
            },
            "symbols": {
                "total": len(self.symbols),
                "enabled": len(self.get_enabled_symbols())
            },
            "timeframes": {
                "total": len(self.timeframes),
                "enabled": len(self.get_enabled_timeframes())
            },
            "features": {
                "order_blocks": True,
                "confluence_detection": True,
                "technical_analysis": True,
                "signal_generation": True,
                "risk_management": True,
                "alerts": self.alerts.enabled,
                "database": self.database.enabled
            }
        }


# Global configuration instance
_config_instance = None

def get_config(config_file: str = "ultimate_config.json") -> UltimateConfig:
    """Get or create the global configuration instance."""
    global _config_instance
    if _config_instance is None:
        _config_instance = UltimateConfig(config_file)
    return _config_instance


# Example usage and testing
if __name__ == "__main__":
    # Test the configuration system
    cfg = get_config()

    # Print system status
    status = cfg.get_status()
    print("System Status:")
    print(json.dumps(status, indent=2))
    
    # Validate configuration
    issues = cfg.validate_config()
    if issues:
        print("\nConfiguration Issues:")
        for issue in issues:
            print(f" - {issue}")
    else:
        print("\nConfiguration is valid!")
        
    # Show enabled components
    print(f"\nEnabled Exchanges: {cfg.get_enabled_exchanges()}")
    print(f"Enabled Symbols: {cfg.get_enabled_symbols()}")
    print(f"Enabled Timeframes: {cfg.get_enabled_timeframes()}")
    
    # Example of modifying and saving configuration
    cfg.enable_symbol("MATIC/USDT")
    cfg.disable_timeframe("1m")
    cfg.save_config()
    
    print("\nConfiguration test completed successfully!")
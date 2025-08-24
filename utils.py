#!/usr/bin/env python3
"""
utils.py
Ultimate Multi-Exchange Intelligence System - Utility Functions

This module contains shared utility functions used throughout the system:

Mathematical and statistical calculations
Data validation and sanitization
Time and date utilities
Performance monitoring
Logging utilities
File operations
Network utilities
Encryption and security
Cache management
"""

import os
import sys
import time
import json
import hashlib
import hmac
import base64
import math
import statistics
import psutil
import asyncio
import decimal
import re
import glob
import secrets
import string
import threading
import socket
import requests
from typing import Dict, List, Any, Optional, Union, Tuple, Callable
from datetime import datetime, timedelta, timezone
from decimal import Decimal, ROUND_HALF_UP
from functools import wraps, lru_cache
from pathlib import Path
import logging
import traceback
import warnings
import concurrent.futures
from collections import defaultdict, deque
from urllib.parse import urlparse

# Suppress warnings
warnings.filterwarnings('ignore')

# Setup module logger
logger = logging.getLogger(__name__)

# ---------------------------
# Mathematical Utilities
# ---------------------------

def safe_divide(numerator: float, denominator: float, default: float = 0.0) -> float:
    """Safe division with default value for zero denominator."""
    try:
        return numerator / denominator if denominator != 0 else default
    except (TypeError, ValueError):
        return default

def calculate_percentage_change(old_value: float, new_value: float) -> float:
    """Calculate percentage change between two values."""
    if old_value == 0:
        return 0.0
    try:
        return ((new_value - old_value) / old_value) * 100
    except (TypeError, ValueError, ZeroDivisionError):
        return 0.0

def calculate_moving_average(values: List[float], window: int) -> List[float]:
    """Calculate moving average for a list of values."""
    if len(values) < window or window <= 0:
        return values

    result = []
    for i in range(len(values)):
        if i < window - 1:
            result.append(values[i])
        else:
            avg = sum(values[i - window + 1:i + 1]) / window
            result.append(avg)
    return result

def calculate_exponential_moving_average(values: List[float], alpha: float = 0.1) -> List[float]:
    """Calculate exponential moving average."""
    if not values:
        return []

    result = [values[0]]
    for i in range(1, len(values)):
        ema = alpha * values[i] + (1 - alpha) * result[-1]
        result.append(ema)
    return result

def calculate_standard_deviation(values: List[float]) -> float:
    """Calculate standard deviation."""
    try:
        return statistics.stdev(values) if len(values) > 1 else 0.0
    except (statistics.StatisticsError, ValueError):
        return 0.0

def calculate_correlation(x: List[float], y: List[float]) -> float:
    """Calculate Pearson correlation coefficient."""
    try:
        if len(x) != len(y) or len(x) < 2:
            return 0.0

        n = len(x)
        sum_x = sum(x)
        sum_y = sum(y)
        sum_xy = sum(x[i] * y[i] for i in range(n))
        sum_x2 = sum(xi ** 2 for xi in x)
        sum_y2 = sum(yi ** 2 for yi in y)
        numerator = n * sum_xy - sum_x * sum_y
        denominator = math.sqrt((n * sum_x2 - sum_x ** 2) * (n * sum_y2 - sum_y ** 2))
        return numerator / denominator if denominator != 0 else 0.0
    except (ValueError, ZeroDivisionError, TypeError):
        return 0.0

def normalize_value(value: float, min_val: float, max_val: float) -> float:
    """Normalize value to range [0, 1]."""
    try:
        if max_val == min_val:
            return 0.0
        return (value - min_val) / (max_val - min_val)
    except (TypeError, ValueError):
        return 0.0

def clamp_value(value: float, min_val: float, max_val: float) -> float:
    """Clamp value to specified range."""
    return max(min_val, min(value, max_val))

def round_to_precision(value: float, precision: int = 8) -> float:
    """Round value to specified decimal precision."""
    try:
        decimal_value = Decimal(str(value))
        rounded = decimal_value.quantize(
            Decimal('0.' + '0' * (precision - 1) + '1'),
            rounding=ROUND_HALF_UP
        )
        return float(rounded)
    except (ValueError, TypeError, decimal.InvalidOperation):
        return value

def calculate_compound_growth_rate(initial: float, final: float, periods: int) -> float:
    """Calculate compound annual growth rate."""
    try:
        if initial <= 0 or final <= 0 or periods <= 0:
            return 0.0
        return (pow(final / initial, 1.0 / periods) - 1.0) * 100
    except (ValueError, ZeroDivisionError, TypeError):
        return 0.0

def calculate_sharpe_ratio(returns: List[float], risk_free_rate: float = 0.02) -> float:
    """Calculate Sharpe ratio for a series of returns."""
    try:
        if len(returns) < 2:
            return 0.0

        mean_return = statistics.mean(returns)
        std_return = statistics.stdev(returns)
        if std_return == 0:
            return 0.0
        excess_return = mean_return - risk_free_rate
        return excess_return / std_return
    except (statistics.StatisticsError, ValueError):
        return 0.0

# ---------------------------
# Data Validation Utilities
# ---------------------------

def validate_number(value: Any, min_val: Optional[float] = None,
                   max_val: Optional[float] = None) -> bool:
    """Validate if value is a valid number within optional range."""
    try:
        num_val = float(value)

        if math.isnan(num_val) or math.isinf(num_val):
            return False
        if min_val is not None and num_val < min_val:
            return False
        if max_val is not None and num_val > max_val:
            return False
        return True
    except (ValueError, TypeError):
        return False

def validate_price(price: Any, min_price: float = 0.0001) -> bool:
    """Validate price data."""
    return validate_number(price, min_val=min_price, max_val=10**10)

def validate_volume(volume: Any, min_volume: float = 0.0) -> bool:
    """Validate volume data."""
    return validate_number(volume, min_val=min_volume, max_val=10**12)

def validate_percentage(value: Any, allow_negative: bool = True) -> bool:
    """Validate percentage value."""
    min_val = -100.0 if allow_negative else 0.0
    return validate_number(value, min_val=min_val, max_val=100.0)

def validate_symbol(symbol: str) -> bool:
    """Validate trading symbol format."""
    if not isinstance(symbol, str):
        return False

    # Basic validation: should contain / and be reasonable length
    if '/' not in symbol or len(symbol) < 3 or len(symbol) > 20:
        return False
    parts = symbol.split('/')
    if len(parts) != 2:
        return False
    base, quote = parts
    if not base or not quote or len(base) > 10 or len(quote) > 10:
        return False
    return True

def validate_timeframe(timeframe: str) -> bool:
    """Validate timeframe format."""
    valid_timeframes = [
        '1m', '3m', '5m', '15m', '30m',
        '1h', '2h', '4h', '6h', '8h', '12h',
        '1d', '3d', '1w', '1M'
    ]
    return timeframe in valid_timeframes

def sanitize_string(text: str, max_length: int = 1000) -> str:
    """Sanitize string input."""
    if not isinstance(text, str):
        return ""

    # Remove control characters
    sanitized = ''.join(char for char in text if ord(char) >= 32 or char in '\n\r\t')
    # Truncate to max length
    return sanitized[:max_length]

def validate_json(json_str: str) -> bool:
    """Validate JSON string."""
    try:
        json.loads(json_str)
        return True
    except (ValueError, TypeError):
        return False

def validate_email(email: str) -> bool:
    """Basic email validation."""
    if not isinstance(email, str):
        return False

    pattern = r'^[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}$'
    return bool(re.match(pattern, email))

def validate_url(url: str) -> bool:
    """Validate URL format."""
    try:
        result = urlparse(url)
        return all([result.scheme, result.netloc])
    except:
        return False

# ---------------------------
# Time and Date Utilities
# ---------------------------

def get_current_timestamp() -> float:
    """Get current timestamp in seconds."""
    return time.time()

def get_current_timestamp_ms() -> int:
    """Get current timestamp in milliseconds."""
    return int(time.time() * 1000)

def timestamp_to_datetime(timestamp: float, tz: Optional[timezone] = None) -> datetime:
    """Convert timestamp to datetime object."""
    return datetime.fromtimestamp(timestamp, tz=tz or timezone.utc)

def datetime_to_timestamp(dt: datetime) -> float:
    """Convert datetime to timestamp."""
    return dt.timestamp()

def format_timestamp(timestamp: float, format_str: str = "%Y-%m-%d %H:%M:%S") -> str:
    """Format timestamp as string."""
    try:
        dt = timestamp_to_datetime(timestamp)
        return dt.strftime(format_str)
    except (ValueError, OSError):
        return "Invalid timestamp"

def parse_timeframe_to_seconds(timeframe: str) -> int:
    """Convert timeframe string to seconds."""
    timeframe_map = {
        '1m': 60, '3m': 180, '5m': 300, '15m': 900, '30m': 1800,
        '1h': 3600, '2h': 7200, '4h': 14400, '6h': 21600,
        '8h': 28800, '12h': 43200, '1d': 86400, '3d': 259200,
        '1w': 604800, '1M': 2592000
    }
    return timeframe_map.get(timeframe, 3600)  # Default to 1 hour

def get_timeframe_start(timestamp: float, timeframe: str) -> float:
    """Get the start timestamp for a timeframe period."""
    seconds = parse_timeframe_to_seconds(timeframe)
    return math.floor(timestamp / seconds) * seconds

def is_market_hours(timestamp: Optional[float] = None, timezone_name: str = "UTC") -> bool:
    """Check if timestamp falls within market hours (simplified)."""
    if timestamp is None:
        timestamp = time.time()

    # Simplified: assume crypto markets are always open
    # For traditional markets, you would check actual trading hours
    return True

def get_age_in_seconds(timestamp: float) -> float:
    """Get age of timestamp in seconds."""
    return time.time() - timestamp

def get_age_description(timestamp: float) -> str:
    """Get human-readable age description."""
    age = get_age_in_seconds(timestamp)

    if age < 60:
        return f"{int(age)} seconds ago"
    elif age < 3600:
        return f"{int(age / 60)} minutes ago"
    elif age < 86400:
        return f"{int(age / 3600)} hours ago"
    else:
        return f"{int(age / 86400)} days ago"

def is_stale_data(timestamp: float, max_age_seconds: float = 300) -> bool:
    """Check if data is stale (older than max_age)."""
    return get_age_in_seconds(timestamp) > max_age_seconds

# ---------------------------
# Performance Monitoring
# ---------------------------

class PerformanceMonitor:
    """Performance monitoring utility."""

    def __init__(self):
        self.metrics = defaultdict(list)
        self.counters = defaultdict(int)
        self.timers = {}

    def start_timer(self, name: str):
        """Start a named timer."""
        self.timers[name] = time.time()

    def end_timer(self, name: str) -> float:
        """End a named timer and return duration."""
        if name in self.timers:
            duration = time.time() - self.timers[name]
            self.metrics[f"{name}_duration"].append(duration)
            del self.timers[name]
            return duration
        return 0.0

    def increment_counter(self, name: str, value: int = 1):
        """Increment a counter."""
        self.counters[name] += value

    def record_metric(self, name: str, value: float):
        """Record a metric value."""
        self.metrics[name].append(value)

    def get_stats(self) -> Dict[str, Any]:
        """Get performance statistics."""
        stats = {}
        # Process metrics
        for name, values in self.metrics.items():
            if values:
                stats[name] = {
                    'count': len(values),
                    'min': min(values),
                    'max': max(values),
                    'avg': sum(values) / len(values),
                    'latest': values[-1]
                }
        # Add counters
        stats['counters'] = dict(self.counters)
        return stats

    def reset(self):
        """Reset all metrics."""
        self.metrics.clear()
        self.counters.clear()
        self.timers.clear()

# Global performance monitor
performance_monitor = PerformanceMonitor()

def timer(func_or_name: Union[Callable, str]):
    """Decorator to time function execution."""
    def decorator(func: Callable):
        @wraps(func)
        def wrapper(*args, **kwargs):
            name = func_or_name if isinstance(func_or_name, str) else func.__name__

            start_time = time.time()
            try:
                result = func(*args, **kwargs)
                return result
            finally:
                duration = time.time() - start_time
                performance_monitor.record_metric(f"{name}_execution_time", duration)
        return wrapper
    
    if callable(func_or_name):
        return decorator(func_or_name)
    else:
        return decorator

def get_system_metrics() -> Dict[str, float]:
    """Get current system performance metrics."""
    try:
        cpu_percent = psutil.cpu_percent(interval=0.1)
        memory = psutil.virtual_memory()
        disk = psutil.disk_usage('/')

        return {
            'cpu_usage': cpu_percent,
            'memory_usage': memory.percent,
            'memory_available_mb': memory.available / (1024 * 1024),
            'disk_usage': disk.percent,
            'disk_free_gb': disk.free / (1024 * 1024 * 1024)
        }
    except Exception as e:
        logger.error(f"Error getting system metrics: {e}")
        return {}

# ---------------------------
# Logging Utilities
# ---------------------------

class ColoredFormatter(logging.Formatter):
    """Colored log formatter."""

    COLORS = {
        'DEBUG': '\033[36m',    # Cyan
        'INFO': '\033[32m',     # Green
        'WARNING': '\033[33m',  # Yellow
        'ERROR': '\033[31m',    # Red
        'CRITICAL': '\033[35m'  # Magenta
    }
    RESET = '\033[0m'

    def format(self, record):
        log_color = self.COLORS.get(record.levelname, '')
        record.levelname = f"{log_color}{record.levelname}{self.RESET}"
        return super().format(record)

def setup_logger(name: str, level: str = "INFO",
                 colored: bool = True, file_path: Optional[str] = None) -> logging.Logger:
    """Setup a logger with optional colored output and file logging."""
    logger = logging.getLogger(name)
    logger.setLevel(getattr(logging, level.upper()))

    # Clear existing handlers
    logger.handlers.clear()

    # Console handler
    console_handler = logging.StreamHandler()
    formatter_class = ColoredFormatter if colored else logging.Formatter
    console_formatter = formatter_class(
        '%(asctime)s - %(name)s - %(levelname)s - %(message)s'
    )
    console_handler.setFormatter(console_formatter)
    logger.addHandler(console_handler)

    # File handler
    if file_path:
        os.makedirs(os.path.dirname(file_path), exist_ok=True)
        file_handler = logging.FileHandler(file_path)
        file_formatter = logging.Formatter(
            '%(asctime)s - %(name)s - %(levelname)s - %(message)s'
        )
        file_handler.setFormatter(file_formatter)
        logger.addHandler(file_handler)

    return logger

def log_exception(logger: logging.Logger, message: str = "Exception occurred"):
    """Log exception with full traceback."""
    logger.error(f"{message}: {traceback.format_exc()}")

def log_performance(func: Callable):
    """Decorator to log function performance."""
    @wraps(func)
    def wrapper(*args, **kwargs):
        start_time = time.time()
        func_name = func.__name__

        try:
            result = func(*args, **kwargs)
            duration = time.time() - start_time
            logger.debug(f"{func_name} completed in {duration:.4f}s")
            return result
        except Exception as e:
            duration = time.time() - start_time
            logger.error(f"{func_name} failed after {duration:.4f}s: {e}")
            raise
    return wrapper

# ---------------------------
# File and Directory Utilities
# ---------------------------

def ensure_directory(path: str) -> bool:
    """Ensure directory exists, create if it doesn't."""
    try:
        os.makedirs(path, exist_ok=True)
        return True
    except Exception as e:
        logger.error(f"Failed to create directory {path}: {e}")
        return False

def safe_write_file(filepath: str, content: str, encoding: str = 'utf-8') -> bool:
    """Safely write content to file with error handling."""
    try:
        # Ensure directory exists
        directory = os.path.dirname(filepath)
        if directory:
            ensure_directory(directory)

        # Write to temporary file first
        temp_filepath = f"{filepath}.tmp"
        with open(temp_filepath, 'w', encoding=encoding) as f:
            f.write(content)

        # Atomic move to final location
        os.replace(temp_filepath, filepath)
        return True
    except Exception as e:
        logger.error(f"Failed to write file {filepath}: {e}")
        return False

def safe_read_file(filepath: str, encoding: str = 'utf-8') -> Optional[str]:
    """Safely read file content with error handling."""
    try:
        if not os.path.exists(filepath):
            return None

        with open(filepath, 'r', encoding=encoding) as f:
            return f.read()
    except Exception as e:
        logger.error(f"Failed to read file {filepath}: {e}")
        return None

def get_file_size(filepath: str) -> int:
    """Get file size in bytes."""
    try:
        return os.path.getsize(filepath)
    except Exception:
        return 0

def get_file_age(filepath: str) -> float:
    """Get file age in seconds."""
    try:
        mtime = os.path.getmtime(filepath)
        return time.time() - mtime
    except Exception:
        return float('inf')

def cleanup_old_files(directory: str, max_age_days: int = 7,
                      pattern: str = "*") -> int:
    """Clean up old files in directory."""
    try:
        max_age_seconds = max_age_days * 24 * 3600
        pattern_path = os.path.join(directory, pattern)
        files = glob.glob(pattern_path)
        removed_count = 0

        for filepath in files:
            try:
                if get_file_age(filepath) > max_age_seconds:
                    os.remove(filepath)
                    removed_count += 1
            except Exception as e:
                logger.warning(f"Failed to remove old file {filepath}: {e}")

        return removed_count
    except Exception as e:
        logger.error(f"Error during file cleanup: {e}")
        return 0

# ---------------------------
# Network Utilities
# ---------------------------

def check_internet_connection(timeout: float = 5.0) -> bool:
    """Check if internet connection is available."""
    try:
        response = requests.get('https://httpbin.org/status/200', timeout=timeout)
        return response.status_code == 200
    except:
        return False

def get_local_ip() -> str:
    """Get local IP address."""
    try:
        # Connect to a remote address to determine local IP
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
            s.connect(('8.8.8.8', 80))
            return s.getsockname()[0]
    except:
        return '127.0.0.1'

def ping_host(host: str, timeout: float = 5.0) -> Tuple[bool, float]:
    """Ping a host and return success status and response time."""
    try:
        start_time = time.time()
        response = requests.get(f'http://{host}', timeout=timeout)
        response_time = (time.time() - start_time) * 1000  # ms
        return response.status_code < 400, response_time
    except:
        return False, float('inf')

def download_file(url: str, filepath: str, timeout: float = 30.0) -> bool:
    """Download file from URL."""
    try:
        response = requests.get(url, timeout=timeout, stream=True)
        response.raise_for_status()

        # Ensure directory exists
        directory = os.path.dirname(filepath)
        if directory:
            ensure_directory(directory)

        with open(filepath, 'wb') as f:
            for chunk in response.iter_content(chunk_size=8192):
                f.write(chunk)

        return True
    except Exception as e:
        logger.error(f"Failed to download {url}: {e}")
        return False

# ---------------------------
# Encryption and Security
# ---------------------------

def generate_hmac_signature(message: str, secret: str, algorithm: str = 'sha256') -> str:
    """Generate HMAC signature."""
    try:
        hash_func = getattr(hashlib, algorithm)
        signature = hmac.new(
            secret.encode('utf-8'),
            message.encode('utf-8'),
            hash_func
        ).hexdigest()
        return signature
    except Exception as e:
        logger.error(f"HMAC signature generation failed: {e}")
        return ""

def generate_hash(data: str, algorithm: str = 'sha256') -> str:
    """Generate hash of data."""
    try:
        hash_func = getattr(hashlib, algorithm)
        return hash_func(data.encode('utf-8')).hexdigest()
    except Exception as e:
        logger.error(f"Hash generation failed: {e}")
        return ""

def encode_base64(data: str) -> str:
    """Encode string to base64."""
    try:
        return base64.b64encode(data.encode('utf-8')).decode('utf-8')
    except Exception as e:
        logger.error(f"Base64 encoding failed: {e}")
        return ""

def decode_base64(encoded: str) -> str:
    """Decode base64 string."""
    try:
        return base64.b64decode(encoded.encode('utf-8')).decode('utf-8')
    except Exception as e:
        logger.error(f"Base64 decoding failed: {e}")
        return ""

def generate_nonce(length: int = 16) -> str:
    """Generate random nonce string."""
    alphabet = string.ascii_letters + string.digits
    return ''.join(secrets.choice(alphabet) for _ in range(length))

# ---------------------------
# Cache Management
# ---------------------------

class LRUCache:
    """Simple LRU (Least Recently Used) cache implementation."""

    def __init__(self, max_size: int = 1000):
        self.max_size = max_size
        self.cache = {}
        self.access_order = deque()
        self.lock = threading.Lock()

    def get(self, key: str) -> Optional[Any]:
        """Get value from cache."""
        with self.lock:
            if key in self.cache:
                # Move to end (most recently used)
                self.access_order.remove(key)
                self.access_order.append(key)
                return self.cache[key]
        return None

    def put(self, key: str, value: Any, ttl: Optional[float] = None):
        """Put value in cache with optional TTL."""
        with self.lock:
            # Add expiration time if TTL specified
            if ttl:
                expiry_time = time.time() + ttl
                value = {'data': value, 'expires': expiry_time}

            if key in self.cache:
                # Update existing key
                self.cache[key] = value
                self.access_order.remove(key)
                self.access_order.append(key)
            else:
                # Add new key
                if len(self.cache) >= self.max_size:
                    # Remove least recently used
                    oldest_key = self.access_order.popleft()
                    del self.cache[oldest_key]

                self.cache[key] = value
                self.access_order.append(key)

    def remove(self, key: str):
        """Remove key from cache."""
        with self.lock:
            if key in self.cache:
                del self.cache[key]
                self.access_order.remove(key)

    def clear(self):
        """Clear all cache entries."""
        with self.lock:
            self.cache.clear()
            self.access_order.clear()

    def cleanup_expired(self):
        """Remove expired entries."""
        with self.lock:
            current_time = time.time()
            expired_keys = []
            for key, value in self.cache.items():
                if isinstance(value, dict) and 'expires' in value:
                    if current_time > value['expires']:
                        expired_keys.append(key)

            for key in expired_keys:
                self.remove(key)

    def size(self) -> int:
        """Get cache size."""
        return len(self.cache)

    def get_stats(self) -> Dict[str, Any]:
        """Get cache statistics."""
        with self.lock:
            return {
                'size': len(self.cache),
                'max_size': self.max_size,
                'utilization': len(self.cache) / self.max_size
            }

# Global cache instance
global_cache = LRUCache(max_size=10000)

def cached(ttl: Optional[float] = 300):
    """Decorator for caching function results."""
    def decorator(func: Callable):
        @wraps(func)
        def wrapper(*args, **kwargs):
            # Create cache key from function name and arguments
            key = f"{func.__name__}:{hash(str(args) + str(sorted(kwargs.items())))}"

            # Check cache first
            cached_result = global_cache.get(key)
            if cached_result is not None:
                if isinstance(cached_result, dict) and 'data' in cached_result:
                    return cached_result['data']
                return cached_result

            # Execute function and cache result
            result = func(*args, **kwargs)
            global_cache.put(key, result, ttl)
            return result
        return wrapper
    return decorator

# ---------------------------
# Retry and Circuit Breaker
# ---------------------------

def retry(max_attempts: int = 3, delay: float = 1.0, backoff: float = 2.0,
          exceptions: Tuple = (Exception,)):
    """Decorator for retrying failed function calls."""
    def decorator(func: Callable):
        @wraps(func)
        def wrapper(*args, **kwargs):
            attempts = 0
            current_delay = delay

            while attempts < max_attempts:
                try:
                    return func(*args, **kwargs)
                except exceptions as e:
                    attempts += 1
                    if attempts >= max_attempts:
                        raise e
                    logger.warning(f"Attempt {attempts} failed for {func.__name__}: {e}")
                    time.sleep(current_delay)
                    current_delay *= backoff
            return None
        return wrapper
    return decorator

class CircuitBreaker:
    """Circuit breaker pattern implementation."""

    def __init__(self, failure_threshold: int = 5, recovery_timeout: float = 60.0):
        self.failure_threshold = failure_threshold
        self.recovery_timeout = recovery_timeout
        self.failure_count = 0
        self.last_failure_time = None
        self.state = 'CLOSED'  # CLOSED, OPEN, HALF_OPEN
        self.lock = threading.Lock()

    def call(self, func: Callable, *args, **kwargs):
        """Execute function through circuit breaker."""
        with self.lock:
            if self.state == 'OPEN':
                if time.time() - self.last_failure_time > self.recovery_timeout:
                    self.state = 'HALF_OPEN'
                else:
                    raise CircuitBreakerOpenError("Circuit breaker is open")

        try:
            result = func(*args, **kwargs)
            # Success - reset failure count if half-open
            if self.state == 'HALF_OPEN':
                self.state = 'CLOSED'
                self.failure_count = 0
            return result
        except Exception as e:
            self._record_failure()
            raise e

    def _record_failure(self):
        """Record a failure and update circuit state."""
        self.failure_count += 1
        self.last_failure_time = time.time()
        if self.failure_count >= self.failure_threshold:
            self.state = 'OPEN'

    def get_state(self) -> str:
        """Get current circuit breaker state."""
        return self.state

    def reset(self):
        """Reset circuit breaker to closed state."""
        with self.lock:
            self.state = 'CLOSED'
            self.failure_count = 0
            self.last_failure_time = None

class CircuitBreakerOpenError(Exception):
    """Exception raised when circuit breaker is open."""
    pass

# ---------------------------
# Async Utilities
# ---------------------------

async def async_retry(max_attempts: int = 3, delay: float = 1.0, backoff: float = 2.0,
                      exceptions: Tuple = (Exception,)):
    """Async decorator for retrying failed function calls."""
    def decorator(func: Callable):
        @wraps(func)
        async def wrapper(*args, **kwargs):
            attempts = 0
            current_delay = delay

            while attempts < max_attempts:
                try:
                    return await func(*args, **kwargs)
                except exceptions as e:
                    attempts += 1
                    if attempts >= max_attempts:
                        raise e
                    logger.warning(f"Async attempt {attempts} failed for {func.__name__}: {e}")
                    await asyncio.sleep(current_delay)
                    current_delay *= backoff
            return None
        return wrapper
    return decorator

async def run_in_threadpool(func: Callable, *args, **kwargs) -> Any:
    """Run synchronous function in thread pool."""
    loop = asyncio.get_event_loop()
    return await loop.run_in_executor(None, lambda: func(*args, **kwargs))

async def gather_with_concurrency(n: int, *coroutines):
    """Run coroutines with limited concurrency."""
    semaphore = asyncio.Semaphore(n)

    async def sem_coro(coro):
        async with semaphore:
            return await coro

    return await asyncio.gather(*(sem_coro(c) for c in coroutines))

# ---------------------------
# Data Processing Utilities
# ---------------------------

def chunk_list(data: List[Any], chunk_size: int) -> List[List[Any]]:
    """Split list into chunks of specified size."""
    return [data[i:i + chunk_size] for i in range(0, len(data), chunk_size)]

def flatten_list(nested_list: List[List[Any]]) -> List[Any]:
    """Flatten a nested list."""
    return [item for sublist in nested_list for item in sublist]

def remove_duplicates(data: List[Any], key: Optional[Callable] = None) -> List[Any]:
    """Remove duplicates from list while preserving order."""
    seen = set()
    result = []

    for item in data:
        item_key = key(item) if key else item
        if item_key not in seen:
            seen.add(item_key)
            result.append(item)
    return result

def sort_dict_by_value(d: Dict[Any, Any], reverse: bool = False) -> Dict[Any, Any]:
    """Sort dictionary by values."""
    return {k: v for k, v in sorted(d.items(), key=lambda item: item[1], reverse=reverse)}

def filter_dict(d: Dict[Any, Any], condition: Callable) -> Dict[Any, Any]:
    """Filter dictionary by condition."""
    return {k: v for k, v in d.items() if condition(k, v)}

# ---------------------------
# Financial Utilities
# ---------------------------

def calculate_position_size(account_balance: float, risk_per_trade: float,
                           entry_price: float, stop_loss: float) -> float:
    """Calculate position size based on risk management."""
    try:
        risk_amount = account_balance * risk_per_trade
        risk_per_share = abs(entry_price - stop_loss)

        if risk_per_share <= 0:
            return 0.0
        position_size = risk_amount / risk_per_share
        return position_size
    except (ValueError, ZeroDivisionError):
        return 0.0
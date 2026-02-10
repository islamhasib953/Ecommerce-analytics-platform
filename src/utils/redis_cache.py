"""
Redis Cache Utility for E-commerce Analytics
Caches Snowflake query results to improve dashboard performance
"""

import hashlib
import json
from functools import wraps
from typing import Any, Callable, Optional

import pandas as pd
import redis
from loguru import logger


class RedisCache:
    """Redis cache manager for query results"""
    
    def __init__(self, host='localhost', port=6379, db=0, default_ttl=300):
        """
        Initialize Redis cache
        
        Args:
            host: Redis host
            port: Redis port
            db: Redis database number
            default_ttl: Default time-to-live in seconds (5 minutes)
        """
        self.client = redis.Redis(
            host=host,
            port=port,
            db=db,
            decode_responses=False  # We'll handle encoding/decoding
        )
        self.default_ttl = default_ttl
        logger.info(f"Redis cache initialized: {host}:{port}")
        
    def _generate_key(self, query: str, params: dict = None) -> str:
        """Generate cache key from query and parameters"""
        key_data = query
        if params:
            key_data += json.dumps(params, sort_keys=True)
        
        key_hash = hashlib.md5(key_data.encode()).hexdigest()
        return f"analytics:query:{key_hash}"
    
    def get(self, query: str, params: dict = None) -> Optional[pd.DataFrame]:
        """
        Get cached query result
        
        Args:
            query: SQL query string
            params: Query parameters
            
        Returns:
            Cached DataFrame or None if not found
        """
        key = self._generate_key(query, params)
        
        try:
            cached_data = self.client.get(key)
            if cached_data:
                logger.info(f"Cache HIT for key: {key[:16]}...")
                # Deserialize DataFrame
                df = pd.read_json(cached_data, orient='split')
                return df
            else:
                logger.info(f"Cache MISS for key: {key[:16]}...")
                return None
        except Exception as e:
            logger.error(f"Error reading from cache: {e}")
            return None
    
    def set(self, query: str, data: pd.DataFrame, params: dict = None, ttl: int = None) -> bool:
        """
        Cache query result
        
        Args:
            query: SQL query string
            data: DataFrame to cache
            params: Query parameters
            ttl: Time-to-live in seconds (overrides default)
            
        Returns:
            Success boolean
        """
        key = self._generate_key(query, params)
        ttl = ttl or self.default_ttl
        
        try:
            # Serialize DataFrame
            serialized_data = data.to_json(orient='split')
            self.client.setex(key, ttl, serialized_data)
            logger.info(f"Cached data for key: {key[:16]}... (TTL: {ttl}s)")
            return True
        except Exception as e:
            logger.error(f"Error writing to cache: {e}")
            return False
    
    def invalidate(self, query: str, params: dict = None) -> bool:
        """
        Invalidate specific cache entry
        
        Args:
            query: SQL query string
            params: Query parameters
            
        Returns:
            Success boolean
        """
        key = self._generate_key(query, params)
        
        try:
            deleted = self.client.delete(key)
            if deleted:
                logger.info(f"Invalidated cache for key: {key[:16]}...")
            return bool(deleted)
        except Exception as e:
            logger.error(f"Error invalidating cache: {e}")
            return False
    
    def invalidate_pattern(self, pattern: str = "analytics:*") -> int:
        """
        Invalidate all cache entries matching pattern
        
        Args:
            pattern: Redis key pattern
            
        Returns:
            Number of keys deleted
        """
        try:
            keys = self.client.keys(pattern)
            if keys:
                deleted = self.client.delete(*keys)
                logger.info(f"Invalidated {deleted} cache entries matching pattern: {pattern}")
                return deleted
            return 0
        except Exception as e:
            logger.error(f"Error invalidating cache pattern: {e}")
            return 0
    
    def get_stats(self) -> dict:
        """Get cache statistics"""
        try:
            info = self.client.info()
            keys_count = len(self.client.keys("analytics:*"))
            
            return {
                "connected": True,
                "keys_count": keys_count,
                "used_memory": info.get("used_memory_human", "N/A"),
                "connected_clients": info.get("connected_clients", 0),
                "total_commands": info.get("total_commands_processed", 0),
                "hit_rate": self._calculate_hit_rate(info)
            }
        except Exception as e:
            logger.error(f"Error getting cache stats: {e}")
            return {"connected": False, "error": str(e)}
    
    def _calculate_hit_rate(self, info: dict) -> str:
        """Calculate cache hit rate percentage"""
        hits = info.get("keyspace_hits", 0)
        misses = info.get("keyspace_misses", 0)
        total = hits + misses
        
        if total == 0:
            return "N/A"
        
        hit_rate = (hits / total) * 100
        return f"{hit_rate:.2f}%"
    
    def flush_all(self) -> bool:
        """Clear entire cache (use with caution!)"""
        try:
            self.client.flushdb()
            logger.warning("Flushed entire Redis cache!")
            return True
        except Exception as e:
            logger.error(f"Error flushing cache: {e}")
            return False


def cache_query(ttl: int = 300, cache_instance: Optional[RedisCache] = None):
    """
    Decorator to cache function results
    
    Args:
        ttl: Time-to-live in seconds
        cache_instance: RedisCache instance to use
        
    Usage:
        @cache_query(ttl=600)
        def get_daily_sales(date):
            # Query Snowflake
            return df
    """
    def decorator(func: Callable) -> Callable:
        @wraps(func)
        def wrapper(*args, **kwargs):
            # Use provided cache or create new one
            cache = cache_instance or RedisCache()
            
            # Generate cache key from function name and arguments
            key_data = f"{func.__name__}:{args}:{kwargs}"
            key = f"func:{hashlib.md5(key_data.encode()).hexdigest()}"
            
            # Try to get from cache
            try:
                cached = cache.client.get(key)
                if cached:
                    logger.info(f"Cache HIT for function: {func.__name__}")
                    return pd.read_json(cached, orient='split')
            except Exception as e:
                logger.warning(f"Cache read error: {e}")
            
            # Execute function
            logger.info(f"Cache MISS for function: {func.__name__}, executing...")
            result = func(*args, **kwargs)
            
            # Cache result if it's a DataFrame
            if isinstance(result, pd.DataFrame):
                try:
                    serialized = result.to_json(orient='split')
                    cache.client.setex(key, ttl, serialized)
                    logger.info(f"Cached result for function: {func.__name__} (TTL: {ttl}s)")
                except Exception as e:
                    logger.warning(f"Cache write error: {e}")
            
            return result
        
        return wrapper
    return decorator


# Predefined cache TTLs for different query types
CACHE_TTL = {
    "realtime": 60,          # 1 minute - for real-time dashboards
    "short": 300,            # 5 minutes - for frequently updated data
    "medium": 900,           # 15 minutes - for moderately changing data
    "long": 3600,            # 1 hour - for slowly changing data
    "daily": 86400,          # 24 hours - for daily aggregates
}


if __name__ == "__main__":
    # Test the cache
    cache = RedisCache()
    
    # Test data
    test_df = pd.DataFrame({
        'date': ['2026-02-08', '2026-02-07'],
        'revenue': [10000, 9500],
        'orders': [100, 95]
    })
    
    # Test set
    query = "SELECT * FROM daily_sales WHERE date = :date"
    params = {"date": "2026-02-08"}
    
    cache.set(query, test_df, params, ttl=300)
    
    # Test get
    cached_df = cache.get(query, params)
    print("Cached data:")
    print(cached_df)
    
    # Test stats
    stats = cache.get_stats()
    print("\nCache stats:")
    print(json.dumps(stats, indent=2))

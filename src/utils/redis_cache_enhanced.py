"""
Enhanced Redis Cache Utility with Advanced Features
- Query result caching with TTL
- Pattern-based invalidation
- Cache statistics and monitoring
- Automatic serialization/deserialization
- Compression support
"""

import hashlib
import json
import pickle
import zlib
from functools import wraps
from typing import Any, Callable, Dict, Optional

import pandas as pd
import redis
from loguru import logger

# Cache TTL configurations (in seconds)
CACHE_TTL = {
    'realtime': 10,      # 10 seconds for real-time metrics
    'short': 60,         # 1 minute for fast-changing data
    'medium': 300,       # 5 minutes for moderate updates
    'long': 1800,        # 30 minutes for slow-changing data
    'daily': 86400,      # 24 hours for daily aggregations
}


class RedisCache:
    """Redis cache manager for query results and analytics"""
    
    def __init__(self, host='localhost', port=6379, db=0, default_ttl=300, use_compression=True):
        """
        Initialize Redis cache
        
        Args:
            host: Redis host
            port: Redis port
            db: Redis database number
            default_ttl: Default time-to-live in seconds
            use_compression: Use zlib compression for large data
        """
        try:
            self.client = redis.Redis(
                host=host,
                port=port,
                db=db,
                decode_responses=False,  # Handle binary data
                socket_connect_timeout=5,
                socket_timeout=5
            )
            # Test connection
            self.client.ping()
            self.connected = True
            logger.info(f"✅ Redis cache connected: {host}:{port}")
        except (redis.ConnectionError, redis.TimeoutError) as e:
            self.connected = False
            self.client = None
            logger.warning(f"⚠️  Redis connection failed: {e}")
        
        self.default_ttl = default_ttl
        self.use_compression = use_compression
        self.hit_count = 0
        self.miss_count = 0
        
    def _generate_key(self, query: str, params: Dict = None) -> str:
        """Generate cache key from query and parameters"""
        key_data = query
        if params:
            key_data += json.dumps(params, sort_keys=True)
        
        key_hash = hashlib.md5(key_data.encode()).hexdigest()
        return f"analytics:query:{key_hash}"
    
    def _serialize(self, data: Any) -> bytes:
        """Serialize data for storage"""
        try:
            # Use pickle for pandas DataFrames and complex objects
            serialized = pickle.dumps(data)
            
            # Compress if enabled and data is large
            if self.use_compression and len(serialized) > 1024:  # > 1KB
                compressed = zlib.compress(serialized)
                # Add compression flag
                return b'COMPRESSED:' + compressed
            
            return serialized
        except Exception as e:
            logger.error(f"Serialization error: {e}")
            return None
    
    def _deserialize(self, data: bytes) -> Any:
        """Deserialize data from storage"""
        try:
            # Check for compression flag
            if data.startswith(b'COMPRESSED:'):
                data = zlib.decompress(data[11:])  # Remove flag and decompress
            
            return pickle.loads(data)
        except Exception as e:
            logger.error(f"Deserialization error: {e}")
            return None
    
    def get(self, query: str, params: Dict = None) -> Optional[pd.DataFrame]:
        """
        Get cached query result
        
        Args:
            query: SQL query or identifier
            params: Optional query parameters
            
        Returns:
            Cached DataFrame or None if not found
        """
        if not self.connected:
            return None
            
        try:
            key = self._generate_key(query, params)
            cached_data = self.client.get(key)
            
            if cached_data:
                self.hit_count += 1
                result = self._deserialize(cached_data)
                logger.debug(f"✅ Cache HIT: {key[:20]}...")
                return result
            else:
                self.miss_count += 1
                logger.debug(f"❌ Cache MISS: {key[:20]}...")
                return None
        except Exception as e:
            logger.error(f"Cache get error: {e}")
            return None
    
    def set(self, query: str, data: Any, params: Dict = None, ttl: int = None) -> bool:
        """
        Cache query result
        
        Args:
            query: SQL query or identifier
            data: Data to cache (DataFrame, dict, etc.)
            params: Optional query parameters
            ttl: Time-to-live in seconds (uses default if None)
            
        Returns:
            True if successful, False otherwise
        """
        if not self.connected:
            return False
            
        try:
            key = self._generate_key(query, params)
            serialized = self._serialize(data)
            
            if serialized is None:
                return False
            
            ttl = ttl or self.default_ttl
            self.client.setex(key, ttl, serialized)
            
            logger.debug(f"💾 Cached: {key[:20]}... (TTL: {ttl}s)")
            return True
        except Exception as e:
            logger.error(f"Cache set error: {e}")
            return False
    
    def invalidate(self, query: str, params: Dict = None) -> bool:
        """
        Invalidate specific cache entry
        
        Args:
            query: Query identifier
            params: Optional parameters
            
        Returns:
            True if deleted, False otherwise
        """
        if not self.connected:
            return False
            
        try:
            key = self._generate_key(query, params)
            deleted = self.client.delete(key)
            
            if deleted:
                logger.info(f"🗑️  Invalidated cache: {key[:20]}...")
            
            return bool(deleted)
        except Exception as e:
            logger.error(f"Cache invalidation error: {e}")
            return False
    
    def invalidate_pattern(self, pattern: str) -> int:
        """
        Invalidate all cache entries matching pattern
        
        Args:
            pattern: Redis key pattern (e.g., "analytics:*")
            
        Returns:
            Number of keys deleted
        """
        if not self.connected:
            return 0
            
        try:
            keys = self.client.keys(pattern)
            if keys:
                deleted = self.client.delete(*keys)
                logger.info(f"🗑️  Invalidated {deleted} cache entries matching '{pattern}'")
                return deleted
            return 0
        except Exception as e:
            logger.error(f"Pattern invalidation error: {e}")
            return 0
    
    def clear_all(self) -> bool:
        """
        Clear all cache entries in current database
        
        Returns:
            True if successful
        """
        if not self.connected:
            return False
            
        try:
            self.client.flushdb()
            logger.warning("🗑️  Cleared ALL cache entries!")
            return True
        except Exception as e:
            logger.error(f"Cache clear error: {e}")
            return False
    
    def get_stats(self) -> Dict[str, Any]:
        """
        Get cache statistics
        
        Returns:
            Dictionary with cache stats
        """
        if not self.connected:
            return {
                'connected': False,
                'error': 'Redis not connected'
            }
        
        try:
            info = self.client.info('stats')
            keys_count = self.client.dbsize()
            
            hit_rate = 0
            if self.hit_count + self.miss_count > 0:
                hit_rate = (self.hit_count / (self.hit_count + self.miss_count)) * 100
            
            return {
                'connected': True,
                'keys_count': keys_count,
                'hit_count': self.hit_count,
                'miss_count': self.miss_count,
                'hit_rate': f"{hit_rate:.1f}%",
                'used_memory': info.get('used_memory_human', 'N/A'),
                'total_connections': info.get('total_connections_received', 0),
            }
        except Exception as e:
            logger.error(f"Stats error: {e}")
            return {
                'connected': False,
                'error': str(e)
            }
    
    def cache_decorator(self, ttl: int = None, key_prefix: str = ""):
        """
        Decorator for caching function results
        
        Args:
            ttl: Time-to-live in seconds
            key_prefix: Prefix for cache key
            
        Usage:
            @cache.cache_decorator(ttl=300, key_prefix="user_data")
            def get_user_data(user_id):
                return expensive_query(user_id)
        """
        def decorator(func: Callable) -> Callable:
            @wraps(func)
            def wrapper(*args, **kwargs):
                if not self.connected:
                    return func(*args, **kwargs)
                
                # Generate cache key from function name and arguments
                key_parts = [key_prefix or func.__name__]
                key_parts.extend(str(arg) for arg in args)
                key_parts.extend(f"{k}={v}" for k, v in sorted(kwargs.items()))
                cache_key = ":".join(key_parts)
                
                # Try to get from cache
                cached = self.get(cache_key)
                if cached is not None:
                    return cached
                
                # Execute function and cache result
                result = func(*args, **kwargs)
                self.set(cache_key, result, ttl=ttl)
                
                return result
            
            return wrapper
        return decorator


# Global cache instance (singleton pattern)
_cache_instance: Optional[RedisCache] = None


def get_redis_cache(
    host='localhost',
    port=6379,
    db=0,
    default_ttl=300
) -> RedisCache:
    """
    Get or create global Redis cache instance
    
    Args:
        host: Redis host
        port: Redis port  
        db: Redis database
        default_ttl: Default TTL in seconds
        
    Returns:
        RedisCache instance
    """
    global _cache_instance
    
    if _cache_instance is None:
        _cache_instance = RedisCache(
            host=host,
            port=port,
            db=db,
            default_ttl=default_ttl
        )
    
    return _cache_instance

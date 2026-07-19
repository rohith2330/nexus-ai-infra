import time
import threading
import redis

class DistributedLock:
    def __init__(self, redis_client: redis.Redis, key: str, ttl_seconds: int = 60):
        self.r = redis_client
        self.key = key
        self.ttl = ttl_seconds
        self.stop_event = threading.Event()

    def acquire(self) -> bool:
        """Attempts to acquire the lock using SETNX."""
        return self.r.set(self.key, "processing", nx=True, ex=self.ttl)

    def release(self):
        """Stops the watchdog and deletes the lock."""
        self.stop_event.set()
        self.r.delete(self.key)

    def start_watchdog(self):
        """Spawns a background thread to renew the lock TTL."""
        def renew_loop():
            renewal_interval = self.ttl / 3
            while not self.stop_event.is_set():
                time.sleep(renewal_interval)
                if not self.stop_event.is_set():
                    self.r.expire(self.key, self.ttl)
                    print(f"  🔄 [Watchdog] Renewed lock for {self.key}")
        
        watchdog = threading.Thread(target=renew_loop, daemon=True)
        watchdog.start()
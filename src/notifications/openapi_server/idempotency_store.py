import time
import threading
from collections import OrderedDict
from typing import Optional

class TTLCache:
    # Thread-safe idempotency store met TTL en max size
    # steps:
    #   - checkt of key bestaat en niet verlopen is -> geen registratie
    #   - registreert key met TTL na correcte verwerking
    #   - optioneel: manueel verwijderen

    def __init__(self, maxsize: int = 100_000, ttl_seconds: int = 24 * 3600, cleanup_interval: float = 30.0) -> None:
        self.maxsize = int(maxsize)
        self.ttl_seconds = float(ttl_seconds)
        self.cleanup_interval = float(cleanup_interval)
        self._store: "OrderedDict[str, float]" = OrderedDict()
        self._lock = threading.RLock()
        self._last_cleanup = time.monotonic()

    def _now(self) -> float:
        return time.monotonic()
    
    
    def _cleanup(self, force: bool = False) -> None:
        now = self._now()
        if force or (now - self._last_cleanup) >= self.cleanup_interval:
            for k, expires_at in list(self._store.items()):
                if expires_at <= now:
                    self._store.pop(k, None)
            self._last_cleanup = now
 
    
    def contains(self, key: Optional[str]) -> bool:
        #True: key aanwezig en niet verlopen
        # Geen registratie -> retries na fouten niet gedropt.
        
        if not key:
            return False
        with self._lock:
            self._cleanup()
            expires_at = self._store.get(key)
            if expires_at is None:
                return False
            now = self._now()
            if expires_at <= now:
                # Verlopen -> verwijderen en False
                self._store.pop(key, None)
                return False
            self._store.move_to_end(key, last=True)
            return True


    def remember(self, key: Optional[str]) -> None:
        """Markeer key als verwerkt with new TTL (na succes)."""
        if not key:
            return
        with self._lock:
            self._cleanup()
            self._store[key] = self._now() + self.ttl_seconds
            self._store.move_to_end(key, last=True)
            while len(self._store) > self.maxsize:
                # LRU-evictie
                self._store.popitem(last=False)


    def forget(self, key: Optional[str]) -> None:
        if not key:
            return
        with self._lock:
            self._store.pop(key, None)

    def __len__(self) -> int:
        with self._lock:
            self._cleanup()
            return len(self._store)

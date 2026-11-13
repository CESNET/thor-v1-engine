import time
import logging
import threading
from typing import Optional
from .adapter import FactStoreAdapter

logger = logging.getLogger("thor_store.evictor")

class StaleDomainEvictor:
    
    def __init__(self, adapter: FactStoreAdapter, ttl: float, check_interval: float = 1.0):
        self.adapter = adapter
        self.ttl = ttl
        self.check_interval = check_interval
        self._stop_event = threading.Event()
        self._thread: Optional[threading.Thread] = None

    def start(self) -> None:
        if self._thread is not None:
            return
        self._stop_event.clear()
        self._thread = threading.Thread(target=self._run, daemon=True, name="StaleDomainEvictor")
        self._thread.start()
        logger.info(f"StaleDomainEvictor started (TTL={self.ttl}s, interval={self.check_interval}s)")

    def stop(self) -> None:
        if self._thread is None:
            return
        self._stop_event.set()
        self._thread.join()
        self._thread = None
        logger.info("StaleDomainEvictor stopped")

    def _run(self) -> None:
        while not self._stop_event.is_set():
            try:
                now = time.time()
                expired = self.adapter.get_expired_domains(now, self.ttl)
                for dn in expired:
                    logger.info(f"Evicting stale domain: {dn}")
                    self.adapter.evict_domain(dn)
            except Exception as e:
                logger.error(f"Error in StaleDomainEvictor: {e}", exc_info=True)
            self._stop_event.wait(self.check_interval)
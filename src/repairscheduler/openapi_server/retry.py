import random
import time
import functools

def retry_with_backoff(max_retries=5, base_delay=1, exceptions=(Exception,)):
    """
    Decorator voor exponential backoff met jitter.
    - max_retries: aantal pogingen
    - base_delay: startvertraging in seconden
    - exceptions: tuple van exception types waarop gere‑tried wordt
    """
    def decorator(func):
        @functools.wraps(func)
        def wrapper(*args, **kwargs):
            for attempt in range(max_retries):
                try:
                    return func(*args, **kwargs)
                except exceptions as e:
                    sleep_time = base_delay * (2 ** attempt)
                    # jitter: random factor tussen 0.5x en 1.5x
                    sleep_time *= random.uniform(0.5, 1.5)
                    print(f"[retry] Attempt {attempt+1} failed: {e}. Sleeping {sleep_time:.2f}s")
                    time.sleep(sleep_time)
            raise Exception(f"All {max_retries} retries failed for {func.__name__}")
        return wrapper
    return decorator

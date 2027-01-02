"""Small, bounded snapshots for expensive read-only dashboard queries."""
from functools import wraps
from threading import Lock
from time import monotonic


def snapshot(seconds, capacity=1):
    def decorate(fn):
        values = {}
        lock = Lock()

        @wraps(fn)
        def read(*args, **kwargs):
            key = args, tuple(sorted(kwargs.items()))
            with lock:
                item = values.get(key)
                if item and monotonic() < item[0]:
                    return item[1]
                result = fn(*args, **kwargs)
                if len(values) >= capacity and key not in values:
                    del values[next(iter(values))]
                values[key] = monotonic() + seconds, result
                return result

        def clear():
            with lock:
                values.clear()

        read.cache_clear = clear
        return read
    return decorate

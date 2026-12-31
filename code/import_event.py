"""One local download notification. No browser, scheduler, or persistent watcher."""
import sys
import time


def handle(kind):
    if kind == "chips":
        import chips_tick
        return not chips_tick.tick()["errors"]
    if kind != "tx":
        raise ValueError("Unrecognized import")
    import tx_inbox
    folder = tx_inbox.FOLDER
    # Chrome's completion event can precede the existing three-second stability check.
    time.sleep(3.2)
    if not (next(tx_inbox.downloads(folder), None) or next(tx_inbox.daily_files(folder), None)):
        return True  # A concurrent batch already collected the file.
    import tx_worker
    for delay in (0, 3, 8):
        if delay:
            time.sleep(delay)
        result = tx_worker.drain()
        if result != "busy":
            import tx_chart_store
            tx_chart_store.after_import()
            return result not in ("retry", "blocked")
    return False


if __name__ == "__main__":
    sys.exit(0 if handle(sys.argv[1]) else 1)

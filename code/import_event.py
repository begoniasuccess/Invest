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
    import tx_worker
    progress = tx_worker.pending_progress()
    if progress is None and not (next(tx_inbox.downloads(folder), None)
                                 or next(tx_inbox.daily_files(folder), None)):
        return True
    while True:
        for delay in (0, 3, 8):
            if delay:
                time.sleep(delay)
            result = tx_worker.drain()
            if result != "busy":
                break
        else:
            return False
        import tx_chart_store
        tx_chart_store.after_import()
        if result != "pending":
            return result not in ("retry", "blocked")
        # The worker releases its lock between bounded activations. No polling
        # when waiting for a missing source, a conflict review or a retry.
        current = tx_worker.pending_progress()
        if current is None or current == progress:
            return False
        progress = current
        time.sleep(1)


if __name__ == "__main__":
    sys.exit(0 if handle(sys.argv[1]) else 1)

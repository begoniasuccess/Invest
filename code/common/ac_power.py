"""Fail closed for scheduled jobs. Manual requests keep their own context."""
import ctypes
from contextvars import ContextVar

automatic = ContextVar("automatic", default=False)


def plugged_in():
    # SYSTEM_POWER_STATUS is four BYTEs followed by two DWORDs.
    status = (ctypes.c_uint32 * 3)()
    try:
        return bool(ctypes.windll.kernel32.GetSystemPowerStatus(ctypes.byref(status))
                    and bytes(status)[0] == 1)
    except (AttributeError, OSError):
        return False


class PowerPause(BaseException):
    """Escape provider retry/fallback handlers without interrupting a transaction."""


def checkpoint():
    if automatic.get() and not plugged_in():
        raise PowerPause()


if __name__ == "__main__":
    print("AC" if plugged_in() else "STOP")

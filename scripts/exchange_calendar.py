"""Independent exchange-session evidence; never infer holidays from NAV gaps.

Keep the bounded Sina history reader. Extend its verified year-end boundary
with the published SSE/SZSE 2027 exchange schedule.
No market prices, strategy state, or credentials are written by this module.
"""
from __future__ import annotations

import json
import subprocess
import sys
from datetime import date, datetime, time, timedelta
from functools import lru_cache
from contextlib import contextmanager
from threading import RLock
import uuid
from zoneinfo import ZoneInfo

BJ = ZoneInfo("Asia/Shanghai")
CLOSE_CONFIRMED = time(15, 0)  # Existing Top100 CN_CLOSE_CONFIRM_TIME.
CALENDAR_TIMEOUT_SECONDS = 30
SOURCE = "akshare.tool_trade_date_hist_sina + SSE/SZSE 2027 (2026-12-23)"
# SSE letter 4229 and the SZSE Stock Market Holiday Schedule, checked 2026-12-26.
# https://www.sse.com.cn/disclosure/announcement/general/c/c_20261223_10841920.shtml
# https://www.szse.cn/English/services/trading/calendar/
# The seven [closed, reopen) intervals also include intervening weekends.
_CLOSURES_2027 = (
    (date(2027, 1, 1), date(2027, 1, 4)),
    (date(2027, 2, 5), date(2027, 2, 15)),
    (date(2027, 4, 3), date(2027, 4, 6)),
    (date(2027, 5, 1), date(2027, 5, 6)),
    (date(2027, 6, 9), date(2027, 6, 10)),
    (date(2027, 9, 15), date(2027, 9, 16)),
    (date(2027, 10, 1), date(2027, 10, 8)),
)
_EXCHANGE_2027 = tuple(
    d for d in (date(2027, 1, 1) + timedelta(days=i) for i in range(365))
    if d.weekday() < 5 and not any(begin <= d < end for begin, end in _CLOSURES_2027)
)
# December has no scheduled weekday closures in the 2026 notices.
# https://www.sse.com.cn/disclosure/announcement/general/c/c_20251222_10802507.shtml
# https://www.szse.cn/disclosure/notice/t20251222_618087.html
_DECEMBER_2026 = tuple(date(2026, 12, i) for i in (
    1, 2, 3, 4, 7, 8, 9, 10, 11, 14, 15, 16, 17, 18, 21, 22, 23, 24, 25, 28, 29, 30, 31,
))

# Static context for classifying outage notifications only. Actual session
# admission still requires sessions_for_day() and independent provider checks.
PUBLISHED_SESSIONS = _DECEMBER_2026 + _EXCHANGE_2027

_PREFLIGHT_REQUEST_GUARDS = {}
_PREFLIGHT_REQUEST_GUARDS_LOCK = RLock()


@contextmanager
def preflight_request_window(before_request):
    """Process-wide admission scope, including original validator workers.

    Each owner removes only its own token. All active intraday scopes apply;
    nesting, parallel scopes and an explicit request can only tighten a limit.
    Close-only readiness adds no process-wide intraday scope.
    """
    if getattr(before_request, "intraday_deadline", None) is None:
        yield
        return
    token = uuid.uuid4().hex
    with _PREFLIGHT_REQUEST_GUARDS_LOCK:
        _PREFLIGHT_REQUEST_GUARDS[token] = before_request
    try:
        yield
    finally:
        with _PREFLIGHT_REQUEST_GUARDS_LOCK:
            del _PREFLIGHT_REQUEST_GUARDS[token]


def _preflight_request_limit(explicit):
    with _PREFLIGHT_REQUEST_GUARDS_LOCK:
        guards = list(_PREFLIGHT_REQUEST_GUARDS.values())
    if explicit is not None:
        guards.append(explicit)
    deadlines = []
    for guard in guards:
        guard()
        deadline = getattr(guard, "intraday_deadline", None)
        if deadline is not None:
            if not isinstance(deadline, datetime) or deadline.tzinfo is None:
                raise ValueError("Calendar request deadline lacks timezone")
            deadlines.append(deadline)
    return min(deadlines) if deadlines else None


def before_network_request(explicit=None):
    """Apply every active native intraday admission scope to a transport."""
    _preflight_request_limit(explicit)


def intraday_request_window_active():
    """Native entrypoint capability, independent of removable report fields."""
    with _PREFLIGHT_REQUEST_GUARDS_LOCK:
        return bool(_PREFLIGHT_REQUEST_GUARDS)


def _extend_2027(sessions: tuple[date, ...]) -> tuple[date, ...]:
    """Append only a missing suffix. Never bridge a gap or overrule an observed session."""
    boundary = tuple(d for d in sessions if _DECEMBER_2026[0] <= d <= _DECEMBER_2026[-1])
    # A shortened response can also have an interior hole. Check what it
    # claims to cover before treating the remainder as an unknown suffix.
    if boundary != tuple(d for d in _DECEMBER_2026 if d <= sessions[-1]):
        raise ValueError("Incomplete December 2026 exchange boundary")
    if sessions[-1] < _DECEMBER_2026[-1]:
        return sessions
    observed = tuple(d for d in sessions if d.year == 2027)
    if observed != tuple(d for d in _EXCHANGE_2027 if d <= sessions[-1]):
        raise ValueError("Sina calendar conflicts with SSE/SZSE 2027")
    return sessions + _EXCHANGE_2027[len(observed):]


def checkpoint_successor(day: date, sessions) -> date | None:
    """Declare one checkpoint date without extending the feed or admitting a signal.

    Only within the reviewed December boundary, an exact prefix ending today
    can name the next published December date. The next run must independently
    verify both adjacent sessions before using the checkpoint.
    """
    following = next((d for d in sessions if d > day), None)
    if following is not None or not date(2026, 12, 24) <= day < _DECEMBER_2026[-1]:
        return following
    prefix = tuple(d for d in sessions if d >= _DECEMBER_2026[0])
    if not prefix or prefix[-1] != day or prefix != _DECEMBER_2026[:len(prefix)]:
        raise ValueError("Invalid December 2026 checkpoint prefix")
    return _DECEMBER_2026[len(prefix)]


@lru_cache(maxsize=32)
def sessions_for_day(day: date, *, before_request=None) -> tuple[date, ...]:
    code = ("import json,akshare as ak; "
            "print(json.dumps([str(d) for d in ak.tool_trade_date_hist_sina()['trade_date']]))")
    deadline = _preflight_request_limit(before_request)
    if deadline is not None:
        if not isinstance(deadline, datetime) or deadline.tzinfo is None:
            raise ValueError("Calendar request deadline lacks timezone")
        code = ("import json,akshare as ak\nfrom datetime import datetime,timezone\n"
                f"deadline=datetime.fromisoformat({deadline.isoformat()!r})\n"
                "if datetime.now(timezone.utc)>=deadline:\n"
                " raise RuntimeError('Preflight intraday request cutoff before calendar HTTP')\n"
                "print(json.dumps([str(d) for d in ak.tool_trade_date_hist_sina()['trade_date']]))")
    try:
        process = subprocess.run([sys.executable, "-X", "utf8", "-c", code],
                                 capture_output=True, text=True, encoding="utf-8",
                                 timeout=CALENDAR_TIMEOUT_SECONDS, check=True)
        values = json.loads(process.stdout)
        if not isinstance(values, list) or not values:
            raise ValueError("empty calendar")
        sessions = tuple(sorted({date.fromisoformat(value) for value in values}))
        if day >= date(2026, 12, 24):
            sessions = _extend_2027(sessions)
        if not sessions[0] <= day <= sessions[-1]:
            raise ValueError(f"calendar does not cover {day}")
        return sessions
    except (ValueError, TypeError, subprocess.SubprocessError, OSError) as exc:
        raise RuntimeError(f"Independent exchange calendar unavailable for {day}: {type(exc).__name__}") from exc


def latest_completed_session(now: datetime | None = None, *, before_request=None) -> date:
    current = datetime.now(BJ) if now is None else now
    current = current.replace(tzinfo=BJ) if current.tzinfo is None else current.astimezone(BJ)
    day = current.date()
    options = {"before_request": before_request} if before_request is not None else {}
    sessions = sessions_for_day(day, **options)
    completed = [value for value in sessions if value < day or (
        value == day and current.time().replace(tzinfo=None) >= CLOSE_CONFIRMED)]
    if not completed:
        raise RuntimeError(f"No completed exchange session before {current.isoformat()}")
    return completed[-1]


def is_trading_day(day: date) -> bool:
    return day in sessions_for_day(day)

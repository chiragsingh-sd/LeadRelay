import math
import random
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime

from app.config import settings


def parse_retry_after(
    header_value: str | None,
    *,
    now: datetime | None = None,
) -> float | None:
    """Parse an HTTP Retry-After header (seconds or HTTP-date) into non-negative seconds."""
    if header_value is None:
        return None
    cleaned = header_value.strip()
    if not cleaned:
        return None

    try:
        seconds = float(cleaned)
    except ValueError:
        seconds = None

    if seconds is not None:
        if not math.isfinite(seconds) or seconds < 0:
            return None
        return seconds

    try:
        retry_dt = parsedate_to_datetime(cleaned)
    except (TypeError, ValueError, OverflowError):
        return None

    if retry_dt is None:
        return None
    if retry_dt.tzinfo is None:
        retry_dt = retry_dt.replace(tzinfo=timezone.utc)

    reference = now if now is not None else datetime.now(timezone.utc)
    if reference.tzinfo is None:
        reference = reference.replace(tzinfo=timezone.utc)

    delta = (retry_dt - reference).total_seconds()
    return max(0.0, delta)


def compute_backoff_seconds(
    attempt: int,
    *,
    base_seconds: float | None = None,
    cap_seconds: float | None = None,
    retry_after: float | None = None,
    rng: random.Random | None = None,
) -> float:
    """Compute exponential backoff with full jitter, honouring Retry-After when present."""
    if attempt < 0:
        raise ValueError("attempt must be >= 0")

    base = settings.RETRY_BACKOFF_BASE_SECONDS if base_seconds is None else base_seconds
    cap = settings.RETRY_BACKOFF_CAP_SECONDS if cap_seconds is None else cap_seconds
    if base < 0 or cap < 0:
        raise ValueError("base_seconds and cap_seconds must be >= 0")

    if base == 0 or cap == 0:
        ceiling = 0.0
    else:
        try:
            exponent_delay = base * (2**attempt)
            ceiling = cap if not math.isfinite(exponent_delay) else min(cap, exponent_delay)
        except OverflowError:
            ceiling = cap

    jittered_delay = (
        rng.uniform(0.0, ceiling) if rng is not None else random.uniform(0.0, ceiling)
    )

    if retry_after is not None and math.isfinite(retry_after) and retry_after > 0:
        clamped_retry_after = min(float(retry_after), float(cap))
        return max(jittered_delay, clamped_retry_after)

    return jittered_delay

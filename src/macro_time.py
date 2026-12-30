"""Keep observation periods, announcements and effective dates separate."""
from datetime import date


def future_date(value, today):
    try:
        parsed = date.fromisoformat(value)
    except (ValueError, TypeError):
        return None
    return parsed.isoformat() if parsed >= today else None


def reference_period(observation_date, frequency='month'):
    try:
        d = date.fromisoformat(observation_date)
    except (ValueError, TypeError):
        return None
    if frequency == 'quarter':
        return f'{d.year}-Q{(d.month - 1) // 3 + 1}'
    return d.strftime('%Y-%m')


def policy_value(current, announcement, today):
    """An announced rate becomes current only on its explicit effective date."""
    if not announcement:
        return current
    try:
        effective = date.fromisoformat(announcement['effective_date'])
        announced = date.fromisoformat(announcement['announcement_date'])
    except (KeyError, ValueError, TypeError):
        return current
    if announced <= effective <= today:
        return announcement['value']
    return current


def describe_indicator(item, today):
    """Describe only dates supported by the source."""
    parts = []
    for key, label in (('reference_period', 'periodo di riferimento'),
                       ('release_date', 'pubblicazione'),
                       ('observed_on', 'osservato il'),
                       ('last_meeting_date', 'ultima riunione'),
                       ('effective_date', 'decorrenza')):
        if item.get(key):
            parts.append(f"{label} {item[key]}")
    announcement = item.get('announcement') or {}
    if isinstance(announcement, dict):
        for key, label in (('announcement_date', 'annuncio'),
                           ('effective_date', 'decorrenza annunciata'),
                           ('value', 'tasso annunciato')):
            if announcement.get(key):
                parts.append(f"{label} {announcement[key]}")
    for key, label in (('next_release', 'prossima pubblicazione'),
                       ('next_meeting', 'prossima riunione')):
        value = future_date(item.get(key), today)
        if value:
            parts.append(f'{label} {value}')
    return ', '.join(parts) or 'data non verificata'


def shift_month(day, delta):
    """Shift a monthly observation by an exact number of calendar months."""
    month = day.year * 12 + day.month - 1 + delta
    year, m = divmod(month, 12)
    return date(year, m + 1, 1)


def monthly_yoy(observations, observation_date):
    """Annual rates for the actual month and the preceding calendar month.

    A hole, nonfinite value, or contradictory duplicate is not silently
    replaced by the neighbouring observation.
    """
    import math
    try:
        current = date.fromisoformat(observation_date)
    except (TypeError, ValueError):
        return None, None
    if current.day != 1:
        return None, None
    values = {}
    seen = set()
    for row in observations:
        try:
            d = date.fromisoformat(row['date'])
            v = float(row['value'])
            if d.day != 1 or not math.isfinite(v) or v <= 0:
                v = None
        except (KeyError, TypeError, ValueError):
            try:
                d = date.fromisoformat(row['date'])
            except (KeyError, TypeError, ValueError):
                continue
            v = None
        if d in seen and values[d] != v:
            values[d] = None
        elif d not in seen:
            values[d] = v
        seen.add(d)

    def rate(d):
        a, b = values.get(d), values.get(shift_month(d, -12))
        return 100 * (a / b - 1) if a is not None and b is not None else None
    return rate(current), rate(shift_month(current, -1))

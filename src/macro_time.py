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

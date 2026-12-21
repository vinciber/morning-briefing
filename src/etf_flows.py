"""Read the explicitly labelled Farside total for a completed US ETF session."""
from datetime import datetime, date
from zoneinfo import ZoneInfo
import math
import re

from bs4 import BeautifulSoup

FARSIDE_URL = 'https://farside.co.uk/btc/'
BITBO_URL = 'https://bitbo.io/treasuries/etf-flows/'
SOURCE_COLUMNS = {FARSIDE_URL: 'Total', BITBO_URL: 'Totals'}
UNIT = 'USD million'
MAX_WEEKDAY_AGE = 3
NEW_YORK = ZoneInfo('America/New_York')


def _amount(cell):
    s = cell.strip().replace('\u2212', '-').replace(',', '')
    if s in ('', '-', '–', '—'):
        return None
    if re.fullmatch(r'\(\d+(?:\.\d+)?\)', s):
        s = '-' + s[1:-1]
    if not re.fullmatch(r'[+-]?\d+(?:\.\d+)?', s):
        return None
    value = float(s)
    return value if math.isfinite(value) else None


def _session_date(text):
    for fmt in ('%d %b %Y', '%d %B %Y', '%Y-%m-%d', '%b %d, %Y', '%B %d, %Y'):
        try:
            return datetime.strptime(text.strip(), fmt).date()
        except ValueError:
            pass
    return None


def _weekday_age(day, today):
    return sum(date.fromordinal(n).weekday() < 5
               for n in range(day.toordinal() + 1, today.toordinal() + 1))


def latest_total(html, now, source=FARSIDE_URL):
    """Return no result without an explicit total, date and complete table row.

    Exclude today's row before 18:00 New York to allow closing data to settle.
    Weekday age is a conservative approximation, without an exchange holiday calendar.
    """
    if now.tzinfo is None:
        raise ValueError('Timezone-aware clock required')
    if source not in SOURCE_COLUMNS:
        return None
    column = SOURCE_COLUMNS[source]
    heading = column.casefold()
    local = now.astimezone(NEW_YORK)
    candidates = []
    for table in BeautifulSoup(html, 'html.parser').find_all('table'):
        indices = None
        for row in table.find_all('tr'):
            cells = [c.get_text(' ', strip=True) for c in row.find_all(['td', 'th'], recursive=False)]
            lowered = [c.casefold() for c in cells]
            # Farside's first header row has an empty date heading,
            # fund logos and Total. The following row contains ticker names.
            if heading in lowered and ('date' in lowered or (len(lowered) >= 3 and lowered[0] == '')):
                if lowered.count(heading) != 1 or lowered.count('date') > 1:
                    indices = None
                else:
                    di = lowered.index('date') if 'date' in lowered else 0
                    indices = (di, lowered.index(heading), len(cells))
                continue
            if not indices:
                continue
            di, ti, width = indices
            if len(cells) != width:
                continue
            day = _session_date(cells[di])
            total = _amount(cells[ti])
            if not day or total is None or day.weekday() >= 5 or day > local.date():
                continue
            if day == local.date() and local.hour < 18:
                continue
            # A row of dashes can show a placeholder Total of 0.0.
            # Require all fund amounts to be present, including explicit zeros.
            funds = [c for i, c in enumerate(cells) if i not in (di, ti)]
            if not funds or any(_amount(c) is None for c in funds):
                continue
            if _weekday_age(day, local.date()) <= MAX_WEEKDAY_AGE:
                candidates.append((day, total))
    if not candidates:
        return None
    day = max(d for d, _ in candidates)
    values = {v for d, v in candidates if d == day}
    if len(values) != 1:
        return None
    return {'last_update': day.isoformat(), 'net_flow_usd_m': values.pop(),
            'source': source, 'unit': UNIT, 'column': column}


def verified_flow(data, today):
    """Reject legacy or stale cached values before building any narrative."""
    if not isinstance(data, dict) or data.get('source') not in SOURCE_COLUMNS or \
            data.get('unit') != UNIT or data.get('column') != SOURCE_COLUMNS[data['source']]:
        return None
    day = _session_date(str(data.get('last_update', '')))
    value = data.get('net_flow_usd_m')
    if not day or day.weekday() >= 5 or day > today or _weekday_age(day, today) > MAX_WEEKDAY_AGE:
        return None
    if isinstance(value, bool) or not isinstance(value, (float, int)) or not math.isfinite(value):
        return None
    return data


def flow_sentence(data, language, today):
    flow = verified_flow(data, today)
    if not flow:
        return ''
    value = flow['net_flow_usd_m']
    amount = f'{value:+.1f}'
    provider = 'Farside' if flow['source'] == FARSIDE_URL else 'Bitbo'
    if language == 'it':
        amount = amount.replace('.', ',')
        return f"Il flusso netto totale degli ETF Bitcoin per la seduta del {flow['last_update']} è stato di {amount} milioni di dollari, secondo {provider}."
    return f"The total net Bitcoin ETF flow for the {flow['last_update']} session was {amount} million dollars, according to {provider}."

"""Read the labelled net flow total of the last completed US ETF session.

Order: Farside recent page, Farside full history, then Bitbo as a reserve.
A number is used only when the whole row is coherent; otherwise the briefing
says the figure is not verified and omits it.
"""
from datetime import datetime, date, timedelta
from zoneinfo import ZoneInfo
import math
import re

from bs4 import BeautifulSoup

FARSIDE_URL = 'https://farside.co.uk/btc/'
FARSIDE_ALL_URL = 'https://farside.co.uk/bitcoin-etf-flow-all-data/'
BITBO_URL = 'https://bitbo.io/treasuries/etf-flows/'
SOURCE_COLUMNS = {FARSIDE_URL: 'Total', FARSIDE_ALL_URL: 'Total', BITBO_URL: 'Totals'}
SOURCE_CHAIN = (FARSIDE_URL, FARSIDE_ALL_URL, BITBO_URL)
UNIT = 'USD million'
NEW_YORK = ZoneInfo('America/New_York')

# NYSE calendar. Outside the listed years no session is assumed: add the next
# year before it starts (the figure is omitted until then).
HOLIDAYS = {date.fromisoformat(d) for d in (
    '2026-01-01 2026-01-19 2026-02-16 2026-04-03 2026-05-25 2026-06-19 2026-07-03 '
    '2026-09-07 2026-11-26 2026-12-25 '
    '2027-01-01 2027-01-18 2027-02-15 2027-03-26 2027-05-31 2027-06-18 2027-07-05 '
    '2027-09-06 2027-11-25 2027-12-24').split()}
EARLY_CLOSES = {date.fromisoformat(d) for d in '2026-11-27 2026-12-24 2027-11-26'.split()}
CALENDAR_YEARS = {d.year for d in HOLIDAYS}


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


def is_session(day):
    return day.year in CALENDAR_YEARS and day.weekday() < 5 and day not in HOLIDAYS


def expected_session(now):
    """Last completed session. Data settle until 18:00 New York (15:00 after an early close)."""
    if now.tzinfo is None:
        raise ValueError('Timezone-aware clock required')
    local = now.astimezone(NEW_YORK)
    day = local.date()
    if not (is_session(day) and local.hour >= (15 if day in EARLY_CLOSES else 18)):
        day -= timedelta(days=1)
    for _ in range(10):
        if is_session(day):
            return day
        day -= timedelta(days=1)
    return None


def _row_value(funds, total):
    """Return (value, None) for a coherent row, else (None, reason)."""
    amounts = [_amount(c) for c in funds]
    if total is None or not amounts or any(a is None for a in amounts):
        return None, 'incomplete_row'
    if total == 0 and all(a == 0 for a in amounts):
        return None, 'all_zero_placeholder'
    # Each published figure is rounded to one decimal.
    if abs(sum(amounts) - total) > 0.05 * len(amounts) + 0.1:
        return None, 'total_differs_from_funds'
    return total + 0.0 if total else 0.0, None


def read_session(html, day, source=FARSIDE_URL):
    """Return (flow, None) for the requested session, else (None, reason)."""
    if source not in SOURCE_COLUMNS:
        return None, 'unknown_source'
    column = SOURCE_COLUMNS[source]
    heading = column.casefold()
    values, reason = set(), 'session_missing'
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
                    indices = (di, lowered.index(heading), len(cells), cells)
                continue
            if not indices:
                continue
            di, ti, width, header = indices
            if len(cells) <= di or _session_date(cells[di]) != day:
                continue
            if len(cells) != width:
                reason = 'column_count_mismatch'
                continue
            # The reserve is accepted only when the two largest funds reported.
            if source == BITBO_URL:
                largest = [_amount(cells[i]) for i, name in enumerate(header)
                           if name.upper() in ('IBIT', 'FBTC')]
                if len(largest) == 2 and not any(largest):
                    reason = 'reserve_major_funds_not_reported'
                    continue
            value, problem = _row_value(
                [c for i, c in enumerate(cells) if i not in (di, ti)], _amount(cells[ti]))
            if problem:
                reason = problem
            else:
                values.add(value)
    if len(values) > 1:
        return None, 'conflicting_rows'
    if not values:
        return None, reason
    return {'last_update': day.isoformat(), 'net_flow_usd_m': values.pop(),
            'source': source, 'unit': UNIT, 'column': column,
            'status': 'verified_reserve' if source == BITBO_URL else 'verified_primary'}, None


def latest_total(html, now, source=FARSIDE_URL):
    day = expected_session(now)
    return read_session(html, day, source)[0] if day else None


def fetch_flow(fetch, now):
    """Walk the source chain once each. `fetch(url)` returns HTML or raises."""
    day = expected_session(now)
    failures = []
    for source in SOURCE_CHAIN:
        if not day:
            failures.append({'source': source, 'reason': 'calendar_not_covered'})
            break
        try:
            flow, reason = read_session(fetch(source), day, source)
        except Exception as error:
            flow, reason = None, type(error).__name__
        if flow:
            return dict(flow, fetched_at=now.isoformat(timespec='seconds'), fallbacks=failures)
        failures.append({'source': source, 'reason': reason})
    return {'status': 'unverified', 'session_date': day.isoformat() if day else None,
            'fetched_at': now.isoformat(timespec='seconds'), 'fallbacks': failures}


def verified_flow(data, today):
    """Reject legacy, unverified or stale cached values before building any narrative."""
    if not isinstance(data, dict) or data.get('source') not in SOURCE_COLUMNS or \
            data.get('unit') != UNIT or data.get('column') != SOURCE_COLUMNS[data['source']]:
        return None
    day = _session_date(str(data.get('last_update', '')))
    value = data.get('net_flow_usd_m')
    # Morning in Rome: the previous New York session is the last completed one.
    previous = expected_session(datetime(today.year, today.month, today.day, 6, tzinfo=NEW_YORK))
    if not day or not is_session(day) or day > today or not previous or day < previous:
        return None
    if isinstance(value, bool) or not isinstance(value, (float, int)) or not math.isfinite(value):
        return None
    return data


def provider_name(source):
    return 'Bitbo' if source == BITBO_URL else 'Farside'


def format_amount(value):
    rounded = round(value, 1)
    return f'{rounded:+.1f}' if rounded else '0.0'


def flow_card(data, today):
    flow = verified_flow(data, today)
    if not flow:
        return {'value': 'N/A', 'change': 'Dato ETF non verificato'}
    sign, amount = ('', format_amount(flow['net_flow_usd_m']))
    provider = provider_name(flow['source'])
    if flow['source'] == BITBO_URL:
        provider += ' (riserva)'
    return {'value': f'${amount}M', 'change': f"Seduta {flow['last_update']} · {provider}",
            'session_date': flow['last_update'], 'source': flow['source'], 'unit': flow['unit']}


def flow_sentence(data, language, today):
    flow = verified_flow(data, today)
    if not flow:
        return ''
    amount = format_amount(flow['net_flow_usd_m'])
    provider = provider_name(flow['source'])
    if language == 'it':
        amount = amount.replace('.', ',')
        return f"Il flusso netto totale degli ETF Bitcoin per la seduta del {flow['last_update']} è stato di {amount} milioni di dollari, secondo {provider}."
    return f"The total net Bitcoin ETF flow for the {flow['last_update']} session was {amount} million dollars, according to {provider}."

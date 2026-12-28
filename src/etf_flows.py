"""Read the labelled net flow total of the last completed US ETF session.

Order: Farside recent page, then Farside full history. A number is used only
when the whole row is coherent; otherwise the briefing says the figure is not
verified and omits it. Farside may refuse automated requests: never work around it.
Bitbo is not a source: its coherent rows disagreed with Farside (17, 18 and 21
December 2026), so they cannot be verified from the row alone.
"""
from datetime import datetime, date, timedelta
from zoneinfo import ZoneInfo
import math
import re
from decimal import Decimal

from bs4 import BeautifulSoup

FARSIDE_URL = 'https://farside.co.uk/btc/'
FARSIDE_ALL_URL = 'https://farside.co.uk/bitcoin-etf-flow-all-data/'
SOURCE_COLUMNS = {FARSIDE_URL: 'Total', FARSIDE_ALL_URL: 'Total'}
SOURCE_CHAIN = (FARSIDE_URL, FARSIDE_ALL_URL)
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
                    indices = (di, lowered.index(heading), len(cells))
                continue
            if not indices:
                continue
            di, ti, width = indices
            if len(cells) <= di or _session_date(cells[di]) != day:
                continue
            if len(cells) != width:
                reason = 'column_count_mismatch'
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
            'status': 'verified_primary'}, None


def latest_total(html, now, source=FARSIDE_URL):
    day = expected_session(now)
    return read_session(html, day, source)[0] if day else None


def _week_sessions(day):
    start = day - timedelta(days=day.weekday())
    weekdays = [start + timedelta(days=i) for i in range(5)]
    if any(d.year not in CALENDAR_YEARS for d in weekdays):
        return []
    return [d for d in weekdays if is_session(d)]


def _weekly_observations(html, day, source):
    current, previous = _week_sessions(day), _week_sessions(day - timedelta(days=7))
    values, conflicts = {}, False
    for session in current + previous:
        flow, reason = read_session(html, session, source)
        if flow:
            values[session] = flow['net_flow_usd_m']
        elif reason == 'conflicting_rows':
            conflicts = True
    return current, previous, values, conflicts


def _weekly_rows(html, day, source, observations=None):
    """Both complete calendar weeks from one Farside table, no partial sums."""
    current, previous, values, conflicts = observations or _weekly_observations(html, day, source)
    if conflicts or not current or not previous or current[-1] != day or not set(current + previous) <= values.keys():
        return None
    weeks = [[{'date': session.isoformat(), 'net_flow_usd_m': values[session]} for session in sessions]
             for sessions in (current, previous)]
    return {'status': 'verified_primary', 'source': source, 'unit': UNIT,
            'current_sessions': weeks[0], 'previous_sessions': weeks[1]}


def fetch_flow(fetch, now):
    """Walk the existing source chain once each; weekend compares complete weeks.

    Never combine partial series across providers or add extra source requests.
    Compare every overlapping valid session from both pages, not only the last.
    """
    day = expected_session(now)
    failures = []
    weekend = now.astimezone(ZoneInfo('Europe/Rome')).weekday() >= 5
    daily, previous_observed, weekly_conflict = None, {}, False
    for source in SOURCE_CHAIN:
        if not day:
            failures.append({'source': source, 'reason': 'calendar_not_covered'})
            break
        observations = None
        try:
            html = fetch(source)
            flow, reason = read_session(html, day, source)
            if weekend:
                observations = _weekly_observations(html, day, source)
                observed = observations[2]
                if observations[3] or any(value != previous_observed[session] for session,value in observed.items() if session in previous_observed):
                    weekly_conflict = True
                previous_observed.update(observed)
        except Exception as error:
            flow, reason = None, type(error).__name__
        if flow:
            if daily is None:
                daily = dict(flow, fetched_at=now.isoformat(timespec='seconds'), fallbacks=list(failures))
            if not weekend:
                return daily
            weekly = _weekly_rows(html, day, source, observations)
            if weekly and not weekly_conflict and flow['net_flow_usd_m'] == daily['net_flow_usd_m']:
                daily['weekly'] = weekly
                return daily
        else:
            failures.append({'source': source, 'reason': reason})
    if daily:
        daily['weekly'] = {'status': 'unverified', 'reason': 'conflicting_overlapping_sessions' if weekly_conflict else 'incomplete_weeks'}
        return daily
    return {'status': 'unverified', 'session_date': day.isoformat() if day else None,
            'fetched_at': now.isoformat(timespec='seconds'), 'fallbacks': failures}


def verified_weekly_flow(data, today):
    """Validate complete expected sessions and provenance again at consumption."""
    if today.weekday() < 5 or not verified_flow(data, today):
        return None
    week = data.get('weekly') or {}
    if (week.get('status') != 'verified_primary' or week.get('source') not in SOURCE_COLUMNS
            or week.get('unit') != UNIT):
        return None
    end = expected_session(datetime(today.year, today.month, today.day, 6, tzinfo=NEW_YORK))
    if end is None:
        return None
    current, previous = _week_sessions(end), _week_sessions(end - timedelta(days=7))
    if not current or not previous or current[-1] != end:
        return None
    totals = []
    for field, expected in (('current_sessions', current), ('previous_sessions', previous)):
        rows = week.get(field)
        if not isinstance(rows, list) or not all(isinstance(row, dict) for row in rows):
            return None
        if [row.get('date') for row in rows] != [d.isoformat() for d in expected]:
            return None
        values = [row.get('net_flow_usd_m') for row in rows]
        if any(isinstance(v, bool) or not isinstance(v, (int, float)) or not math.isfinite(v) for v in values):
            return None
        totals.append(float(sum(Decimal(str(v)) for v in values)))
        if field == 'current_sessions' and values[-1] != data['net_flow_usd_m']:
            return None
    return {'current_total': totals[0], 'previous_total': totals[1], 'source': week['source'],
            'current_start': current[0].isoformat(), 'current_end': current[-1].isoformat(),
            'previous_start': previous[0].isoformat(), 'previous_end': previous[-1].isoformat()}


def weekly_flow_sentence(data, language, today):
    weekly = verified_weekly_flow(data, today)
    if not weekly:
        return ''
    def amount(value):
        return format(abs(Decimal(str(round(value, 1)))).normalize(), 'f')
    def phrase(value):
        if language == 'it':
            if value == 0: return 'saldo netto pari a zero'
            return ('afflussi netti' if value > 0 else 'deflussi netti') + ' per ' + amount(value).replace('.', ',') + ' milioni di dollari'
        if value == 0: return 'zero net flow'
        return '$' + amount(value) + ' million in net ' + ('inflows' if value > 0 else 'outflows')
    if language == 'it':
        return f"Secondo Farside, gli ETF Bitcoin hanno registrato {phrase(weekly['current_total'])} nella settimana appena conclusa, rispetto a {phrase(weekly['previous_total'])} in quella precedente."
    return f"According to Farside, Bitcoin ETFs recorded {phrase(weekly['current_total'])} in the completed week, compared with {phrase(weekly['previous_total'])} the week before."


def verified_flow(data, today):
    """Reject legacy, unverified or stale cached values before building any narrative."""
    if not isinstance(data, dict) or data.get('status') != 'verified_primary' or \
            data.get('source') not in SOURCE_COLUMNS or \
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


def format_amount(value):
    rounded = round(value, 1)
    return f'{rounded:+.1f}' if rounded else '0.0'


def flow_card(data, today):
    flow = verified_flow(data, today)
    if not flow:
        return {'value': 'N/A', 'change': 'Dato ETF non verificato'}
    sign, amount = ('', format_amount(flow['net_flow_usd_m']))
    return {'value': f'${amount}M', 'change': f"Seduta {flow['last_update']} · Farside",
            'session_date': flow['last_update'], 'source': flow['source'], 'unit': flow['unit']}


def flow_sentence(data, language, today):
    flow = verified_flow(data, today)
    if not flow:
        return ''
    amount = format_amount(flow['net_flow_usd_m'])
    if language == 'it':
        amount = amount.replace('.', ',')
        return f"Il flusso netto totale degli ETF Bitcoin per la seduta del {flow['last_update']} è stato di {amount} milioni di dollari, secondo Farside."
    return f"The total net Bitcoin ETF flow for the {flow['last_update']} session was {amount} million dollars, according to Farside."

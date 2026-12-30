"""Bounded public Fed calendar fetch: minutes are not a rate decision or a data release."""
from datetime import date, datetime, timedelta
from zoneinfo import ZoneInfo
import calendar
import re
from bs4 import BeautifulSoup
import requests

# Official monthly calendar, independently checked on 2026-12-30.
KNOWN_MINUTES = {
    '2026-12': [{'date': '2026-12-30', 'time_et': '14:00',
                 'source': 'https://www.federalreserve.gov/newsevents/2026-december.htm',
                 'status': 'previously_verified'}],
}


def calendar_url(day):
    return f'https://www.federalreserve.gov/newsevents/{day.year}-{calendar.month_name[day.month].lower()}.htm'


def parse_minutes(html, month):
    """Match the exact calendar heading, row, day and time; no text guessing."""
    soup = BeautifulSoup(html, 'html.parser')
    article = soup.select_one('#article.cal-nojs')
    heading = article.select_one('.row-title h4') if article else None
    if not heading or heading.get_text(' ', strip=True) != f'{calendar.month_name[month.month]} {month.year}':
        return None
    rows = []
    for row in article.select('.panel-body > .row'):
        what = row.select_one('.col-xs-7')
        time = row.select_one('.col-xs-2')
        day = row.select_one('.col-xs-3')
        if not what or not what.find('p') or what.find('p').get_text(' ', strip=True) != 'FOMC Minutes':
            continue
        if not time or not day:
            return None
        clock = time.get_text(' ', strip=True).lower().replace('.', '')
        datestr = day.get_text(' ', strip=True)
        if not re.fullmatch(r'\d{1,2}', datestr) or not re.fullmatch(r'\d{1,2}:\d{2} [ap]m', clock):
            return None
        try:
            d = date(month.year, month.month, int(datestr))
            t = datetime.strptime(clock, '%I:%M %p').strftime('%H:%M')
        except ValueError:
            return None
        rows.append({'date': d.isoformat(), 'time_et': t,
                     'source': calendar_url(month), 'status': 'official_calendar'})
    # Unexpected empty markup should never prove the absence of Fed events.
    if not article.select('.panel-body > .row'):
        return None
    if len({r['date'] for r in rows}) != len(rows):
        return None
    return rows


def fetch_minutes(today, fetch=None):
    """Read at most two official month pages for a seven-day horizon."""
    def default_fetch(url):
        response = requests.get(url, timeout=8, allow_redirects=False)
        response.raise_for_status()
        if response.status_code != 200:
            raise ValueError('calendar not directly available')
        return response.text
    fetch = fetch or default_fetch
    months = sorted({today.replace(day=1), (today + timedelta(days=7)).replace(day=1)})
    events, coverage = [], {}
    for month in months:
        key = month.strftime('%Y-%m')
        try:
            rows = parse_minutes(fetch(calendar_url(month)), month)
        except (requests.RequestException, ValueError, TypeError):
            rows = None
        coverage[key] = 'verified_calendar' if rows is not None else 'unavailable'
        if rows is None:
            rows = KNOWN_MINUTES.get(key, [])
        events.extend(row for row in rows if today <= date.fromisoformat(row['date']) <= today + timedelta(days=7))
    return {'events': events, 'coverage': coverage}


def known_events(market, today):
    """Validate persisted entries and expose an exact local-time label."""
    card = market.get('fed_minutes_calendar')
    if not isinstance(card, dict):
        # Archived/synthetic market JSON before the fetcher upgrade.
        rows = [r for month in KNOWN_MINUTES.values() for r in month]
    else:
        rows = card.get('events', [])
    out = []
    if not isinstance(rows, (tuple, list)):
        return out
    for row in rows:
        try:
            d = date.fromisoformat(row['date'])
            t = datetime.strptime(row['time_et'], '%H:%M').time()
            if row['source'] != calendar_url(d) or row['status'] not in ('official_calendar','previously_verified'):
                continue
            if not today <= d <= today + timedelta(days=7):
                continue
            local = datetime.combine(d, t, tzinfo=ZoneInfo('America/New_York')).astimezone(ZoneInfo('Europe/Rome'))
            if local.date() != d:
                continue
            hhmm = local.strftime('%H:%M')
        except (KeyError, ValueError, TypeError):
            continue
        out.append((d, (f'verbali della Fed alle {hhmm} ora italiana',
                        f'Federal Reserve minutes at {hhmm} Italian time'), row['source']))
    return sorted(set(out))

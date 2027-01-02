"""Public, dated reference observations, never substituted for a different ticker.

Only invoked after a primary Yahoo row is unavailable. Official alternative
benchmarks (spot, reference FX, par yield) deliberately stay outside the
current/weekly quote fields. Archived raw observations are not new observations.
"""
import csv
import io
import json
import re
from datetime import date, datetime, timedelta
from decimal import Decimal, InvalidOperation
from pathlib import Path

import requests
from bs4 import BeautifulSoup
from audio_chapters import MONTHS_IT, MONTHS_EN

EIA_URL = 'https://www.eia.gov/dnav/pet/hist/LeafHandler.ashx?n=PET&s=RBRTE&f=D'
ECB_URL = 'https://data-api.ecb.europa.eu/service/data/EXR/D.USD.EUR.SP00.A?lastNObservations=10&format=csvdata'
TREASURY_URL = ('https://home.treasury.gov/resource-center/data-chart-center/interest-rates/'
                'daily-treasury-rates.csv/{year}/all?type=daily_treasury_yield_curve'
                '&field_tdr_date_value={year}&page&_format=csv')
MAX_AGE = 7
MAX_AUDIO_REFS = 3
PRIORITY = ('gold', 'oil_brent', 'us_10y', 'eur_usd')
REFERENCES = {
    'oil_brent': ('EIA', 'RBRTE', 'brent_spot_usd_bbl', EIA_URL),
    'eur_usd': ('ECB', 'EXR.D.USD.EUR.SP00.A', 'eur_usd_reference', ECB_URL),
    'us_10y': ('US Treasury', '10 Yr', 'treasury_par_yield_pct', TREASURY_URL),
}
LABELS = {
    'gold': ('future sull’oro', 'gold futures', 'dollari l’oncia', 'dollars per troy ounce'),
    'oil_brent': ('future sul Brent', 'Brent futures', 'dollari al barile', 'dollars per barrel'),
    'us_10y': ('rendimento Treasury decennale', 'ten-year Treasury yield', '%', '%'),
    'eur_usd': ('cambio EUR/USD', 'EUR/USD exchange rate', 'dollari per euro', 'dollars per euro'),
    'sp500': ('S&P 500', 'S&P 500', 'punti', 'points'),
    'nasdaq': ('Nasdaq', 'Nasdaq', 'punti', 'points'),
    'dow': ('Dow Jones', 'Dow Jones', 'punti', 'points'),
    'vix': ('VIX', 'VIX', 'punti', 'points'),
    'dxy': ('DXY', 'DXY', 'punti', 'points'),
    'stoxx_600': ('ETF EXSA', 'EXSA ETF', 'euro', 'euros'),
    'ftse_mib': ('FTSE MIB', 'FTSE MIB', 'punti', 'points'),
    'nikkei': ('Nikkei', 'Nikkei', 'punti', 'points'),
    'shanghai': ('Shanghai', 'Shanghai', 'punti', 'points'),
    'hang_seng': ('Hang Seng', 'Hang Seng', 'punti', 'points'),
}
ALT_LABELS = {
    'brent_spot_usd_bbl': ('Brent spot secondo EIA', 'EIA Brent spot price', 'dollari al barile', 'dollars per barrel'),
    'eur_usd_reference': ('cambio di riferimento EUR/USD della BCE', 'ECB EUR/USD reference rate', 'dollari per euro', 'dollars per euro'),
    'treasury_par_yield_pct': ('rendimento di riferimento a dieci anni del Tesoro USA', 'US Treasury ten-year par yield', '%', '%'),
}


def value_decimal(value):
    """Only numeric raw values with optional known display decoration."""
    text = str(value).strip()
    m = re.fullmatch(r'\$?(-?(?:\d+|\d{1,3}(?:,\d{3})+)(?:\.\d+)?)(?:/oz|%)?', text)
    if not m:
        return None
    try:
        n = Decimal(m[1].replace(',', ''))
    except InvalidOperation:
        return None
    return n if n.is_finite() and n > 0 else None


def _recent(day, today):
    return day <= today and today - day <= timedelta(days=MAX_AGE)


def _latest(rows, today):
    observations = {}
    for day, value in rows:
        number = value_decimal(value)
        if number is None or day > today:
            continue
        if day in observations and observations[day] != number:
            return None
        observations[day] = number
    if not observations:
        return None
    day = max(observations)
    return (day, observations[day]) if _recent(day, today) else None


def parse_eia(text, today):
    html = BeautifulSoup(text, 'html.parser')
    if not html.title or 'Europe Brent Spot Price FOB' not in html.title.get_text():
        return None
    rows = []
    for tr in html.find_all('tr'):
        cells = [td.get_text(' ', strip=True) for td in tr.find_all('td', recursive=False)]
        if len(cells) != 6:
            continue
        m = re.fullmatch(r'(\d{4}) ([A-Za-z]{3})-\s*(\d{1,2})\s+to\s+([A-Za-z]{3})-\s*(\d{1,2})', cells[0])
        if not m:
            continue
        start = datetime.strptime(f'{m[1]} {m[2]} {m[3]}', '%Y %b %d').date()
        end = start + timedelta(days=4)
        if start.weekday() != 0 or end.strftime('%b').lower() != m[4].lower() or end.day != int(m[5]):
            continue
        rows.extend((start + timedelta(days=i), val) for i, val in enumerate(cells[1:]))
    return _latest(rows, today)


def parse_ecb(text, today):
    rows = []
    for item in csv.DictReader(io.StringIO(text)):
        if (item.get('KEY') != 'EXR.D.USD.EUR.SP00.A' or item.get('FREQ') != 'D'
                or item.get('CURRENCY') != 'USD' or item.get('CURRENCY_DENOM') != 'EUR'
                or item.get('OBS_STATUS') != 'A' or item.get('UNIT_MULT') != '0'):
            continue
        rows.append((date.fromisoformat(item['TIME_PERIOD']), item['OBS_VALUE']))
    return _latest(rows, today)


def parse_treasury(text, today):
    return _latest(((datetime.strptime(row['Date'], '%m/%d/%Y').date(), row['10 Yr'])
                    for row in csv.DictReader(io.StringIO(text))), today)


def get_reference(key, today):
    source, series, measure, url = REFERENCES[key]
    parser = {'oil_brent': parse_eia, 'eur_usd': parse_ecb, 'us_10y': parse_treasury}[key]
    # At the start of January the preceding year's last business day is valid.
    years = (today.year, today.year - 1) if key == 'us_10y' and today.month == 1 and today.day <= MAX_AGE else (today.year,)
    for year in years:
        endpoint = url.format(year=year)
        try:
            response = requests.get(endpoint, timeout=10)
            response.raise_for_status()
            if len(response.content) > 2_000_000:
                continue
            result = parser(response.text, today)
        except (requests.RequestException, ValueError, TypeError, KeyError, AttributeError):
            continue
        if result:
            day, number = result
            return {'kind': 'reference', 'status': 'context_only', 'source': source, 'source_series': series,
                    'measure': measure, 'source_url': endpoint, 'session_date': day.isoformat(),
                    'value': str(number), 'change': 'N/A', 'change_period': None}
    return None


def archived_observation(archive, key, symbol, today):
    """Read raw primary quotes only, never prose or a previously copied fallback."""
    for p in sorted(Path(archive).glob('????-??-??.json'), reverse=True)[:14]:
        try:
            edition = date.fromisoformat(p.stem)
            if edition >= today or not _recent(edition, today):
                continue
            doc = json.loads(p.read_text(encoding='utf-8'))
            if doc.get('date') != edition.isoformat():
                continue
            row = doc['market_data_raw'][key]
            day = date.fromisoformat(row['session_date'])
            number = value_decimal(row.get('value'))
            if (not number or not _recent(day, today) or day > edition or
                    row.get('source') != 'Yahoo Finance' or row.get('source_symbol') != symbol or
                    row.get('change_period') != 'vs_previous_close' or row.get('status') in ('unavailable', 'context_only')):
                continue
            return {'kind': 'archive', 'status': 'context_only', 'source': 'Yahoo Finance',
                    'source_symbol': symbol, 'measure': key, 'archive_date': edition.isoformat(),
                    'freshly_reconfirmed': False,
                    'session_date': day.isoformat(), 'value': str(number), 'change': 'N/A', 'change_period': None}
        except (ValueError, KeyError, TypeError, OSError, AttributeError):
            continue
    return None


def collect_fallbacks(rows, symbols, archive, today):
    output = {}
    for key, symbol in symbols.items():
        if key not in LABELS:
            continue
        item = rows.get(key) or {}
        try:
            fresh = _recent(date.fromisoformat(str(item.get('session_date'))), today)
        except ValueError:
            fresh = False
        if (value_decimal(item.get('value')) is not None and fresh
                and re.fullmatch(r'[+-]?\d+(?:\.\d+)?%', str(item.get('change')))
                and item.get('status') != 'unavailable'):
            continue
        # A non-equivalent alternative is a dated reference, NOT a replacement.
        ref = get_reference(key, today) if key in REFERENCES else None
        historical = archived_observation(archive, key, symbol, today)
        output[key] = {'status': 'context_only' if ref or historical else 'unavailable', 'as_of': today.isoformat(),
                       'reference': ref, 'archive': historical}
    return output


def fallback_sentences(market, language, *, limit=MAX_AUDIO_REFS):
    """Narrow deterministic grammar: no percent changes and no current-price claim."""
    out = []
    fallbacks = market.get('market_fallbacks') or {}
    for key in (*PRIORITY, *(k for k in LABELS if k not in PRIORITY)):
        if len(out) >= limit:
            break
        item = fallbacks.get(key)
        if not isinstance(item, dict):
            continue
        # Keep the canonical missing row and alternate reference separate.
        row = market.get(key) or {}
        try:
            as_of = date.fromisoformat(item['as_of'])
            primary_day = date.fromisoformat(str(row.get('session_date')))
        except (KeyError, ValueError, TypeError):
            primary_day = None
        if (primary_day and _recent(primary_day, as_of) and value_decimal(row.get('value')) is not None
                and re.fullmatch(r'[+-]?\d+(?:\.\d+)?%', str(row.get('change')))):
            continue
        ref = item.get('reference') or item.get('archive')
        if not isinstance(ref, dict) or ref.get('status') != 'context_only' or ref.get('change') != 'N/A':
            continue
        labels = (ALT_LABELS.get(ref.get('measure')) if ref.get('kind') == 'reference'
                  else LABELS.get(key) if ref.get('kind') == 'archive' and ref.get('measure') == key else None)
        if not labels:
            continue
        try:
            when = date.fromisoformat(ref['session_date'])
            as_of = date.fromisoformat(item['as_of'])
            if not _recent(when, as_of):
                continue
            if ref['kind'] == 'reference':
                source, series, measure, _ = REFERENCES[key]
                if (ref.get('source'), ref.get('source_series'), ref.get('measure')) != (source, series, measure):
                    continue
            elif ref.get('source') != 'Yahoo Finance' or date.fromisoformat(ref['archive_date']) >= as_of:
                continue
        except (KeyError, ValueError, TypeError):
            continue
        n = value_decimal(ref.get('value'))
        if n is None:
            continue
        number = format(n.normalize(), 'f')
        if language == 'it':
            name, unit = labels[0], labels[2]
            when_str = f'{when.day} {MONTHS_IT[when.month-1]} {when.year}'
            provenance = 'Riferimento alternativo' if ref['kind'] == 'reference' else 'Ultimo dato in archivio Yahoo Finance, non riconfermato'
            number = number.replace('.', ',')
            out.append(f'{provenance}: {name} del {when_str}, {number} {unit}.')
        else:
            name, unit = labels[1], labels[3]
            when_str = f'{MONTHS_EN[when.month-1]} {when.day}, {when.year}'
            provenance = 'Alternative reference' if ref['kind'] == 'reference' else 'Last archived Yahoo Finance observation, not reconfirmed'
            out.append(f'{provenance}: {name} on {when_str}, {number} {unit}.')
    return out


FALLBACK_PREFIXES = ('Riferimento alternativo:', 'Ultimo dato in archivio Yahoo Finance, non riconfermato:',
                     'Alternative reference:', 'Last archived Yahoo Finance observation, not reconfirmed:')

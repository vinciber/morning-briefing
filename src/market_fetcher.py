#!/usr/bin/env python3
import json, logging, math, os, requests
from datetime import date, datetime, timezone, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo
from macro_time import reference_period, monthly_yoy
from dotenv import load_dotenv

load_dotenv()

logging.basicConfig(level=logging.INFO, format='%(asctime)s [%(levelname)s] %(message)s')
logger = logging.getLogger(__name__)

def get_root():
    """Determina la root del progetto in modo robusto."""
    # 1. GitHub Actions Workspace (il più affidabile in CI)
    github_workspace = os.environ.get('GITHUB_WORKSPACE')
    if github_workspace:
        return Path(github_workspace)

    # 2. Risaliamo dalla posizione del file corrente
    # Struttura: [ROOT]/morning-briefing/src/market_fetcher.py
    current = Path(__file__).resolve()
    for parent in [current] + list(current.parents):
        # Cerchiamo la cartella 'public' che è solo nella root
        if (parent / 'public').exists() and (parent / 'public').is_dir():
            return parent
            
    # 3. Fallback dev local (se il file è in morning-briefing/src/)
    if current.parent.name == 'src' and current.parent.parent.name == 'morning-briefing':
        return current.parent.parent.parent
        
    return current.parent.parent

ROOT = get_root()
# Se ROOT è già la cartella del progetto o siamo in CI del sottomodulo
if (ROOT / 'morning-briefing').exists():
    OUTPUT_PATH = ROOT / 'morning-briefing' / 'data' / 'market_data.json'
else:
    OUTPUT_PATH = ROOT / 'data' / 'market_data.json'

ETF_STATUS_PATH = ROOT / 'public' / 'data' / 'etf_status.json'
FRED_API_KEY = os.environ.get('FRED_API_KEY', '')

# Yahoo non pubblica un contratto Eurex continuo affidabile per ogni listino
# europeo. Questo indice "roll" segue il future EURO STOXX 50 ed è usato solo
# come indicatore di pre-apertura, mai come quotazione del future cash.
EUROPE_FUTURES_YAHOO_SYMBOL = os.environ.get('EUROPE_FUTURES_YAHOO_SYMBOL', '03V9.Z')
EUROPE_FUTURES_LABEL = 'EURO STOXX 50 Futures Roll Index'
EUROPE_PREOPEN_MAX_AGE_MINUTES = 20


def _europe_preopen_window(now):
    """True solo quando il briefing può descrivere l'avvio dei mercati UE."""
    if now.tzinfo is None:
        now = now.replace(tzinfo=timezone.utc)
    local_now = now.astimezone(ZoneInfo('Europe/Rome'))
    minutes = local_now.hour * 60 + local_now.minute
    # Il workflow gira alle 05:47 UTC: 06:47 CET / 07:47 CEST.
    return local_now.weekday() < 5 and 6 * 60 + 30 <= minutes < 9 * 60


def _opening_direction_text(change_pct):
    """Restituisce una frase deterministica, senza deduzioni dall'Asia."""
    magnitude = abs(change_pct)
    if magnitude < 0.05:
        return 'I futures sull’EURO STOXX 50 sono pressoché invariati: nessun segnale direzionale per l’avvio europeo.'
    direction = 'positivo' if change_pct > 0 else 'negativo'
    qualifier = 'moderatamente ' if magnitude < 0.25 else ''
    return f'I futures sull’EURO STOXX 50 indicano un avvio europeo {qualifier}{direction}.'


def get_yahoo_intraday_quote(symbol):
    """Legge una quotazione intraday Yahoo con prezzo, chiusura e timestamp."""
    try:
        url = f'https://query1.finance.yahoo.com/v8/finance/chart/{symbol}'
        response = requests.get(
            url,
            params={'interval': '5m', 'range': '1d'},
            headers={'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64)', 'Accept': 'application/json'},
            timeout=15,
        )
        response.raise_for_status()
        result = response.json().get('chart', {}).get('result', [])
        if not result:
            return None

        meta = result[0].get('meta', {})
        price = meta.get('regularMarketPrice')
        previous_close = meta.get('regularMarketPreviousClose') or meta.get('previousClose')
        quote_timestamp = meta.get('regularMarketTime')
        if not all(isinstance(value, (int, float)) for value in (price, previous_close, quote_timestamp)) or previous_close == 0:
            return None

        return {
            'price': float(price),
            'previous_close': float(previous_close),
            'quote_timestamp': int(quote_timestamp),
            'name': meta.get('longName') or meta.get('shortName') or symbol,
            'delayed_by_minutes': meta.get('exchangeDataDelayedBy'),
        }
    except Exception as error:
        logger.warning(f'⚠️ Yahoo intraday {symbol}: {error}')
        return None


def get_europe_futures_signal(now=None):
    """Produce un segnale di pre-apertura solo da una quotazione futures fresca."""
    now = now or datetime.now(timezone.utc)
    if now.tzinfo is None:
        now = now.replace(tzinfo=timezone.utc)

    unavailable = {
        'status': 'unavailable',
        'instrument': EUROPE_FUTURES_LABEL,
        'source': 'Yahoo Finance',
        'source_symbol': EUROPE_FUTURES_YAHOO_SYMBOL,
    }
    if not _europe_preopen_window(now):
        return {**unavailable, 'reason': 'outside_europe_preopen'}

    quote = get_yahoo_intraday_quote(EUROPE_FUTURES_YAHOO_SYMBOL)
    if not quote:
        return {**unavailable, 'reason': 'quote_unavailable'}

    quote_time = datetime.fromtimestamp(quote['quote_timestamp'], tz=timezone.utc)
    age_minutes = (now - quote_time).total_seconds() / 60
    if age_minutes < -1 or age_minutes > EUROPE_PREOPEN_MAX_AGE_MINUTES:
        return {**unavailable, 'reason': 'stale_quote', 'quote_time_utc': quote_time.isoformat()}

    change_pct = ((quote['price'] - quote['previous_close']) / quote['previous_close']) * 100
    return {
        'status': 'available',
        'instrument': EUROPE_FUTURES_LABEL,
        'source': 'Yahoo Finance',
        'source_symbol': EUROPE_FUTURES_YAHOO_SYMBOL,
        'price': round(quote['price'], 3),
        'previous_close': round(quote['previous_close'], 3),
        'change_pct': round(change_pct, 3),
        'quote_time_utc': quote_time.isoformat(),
        'age_minutes': round(max(age_minutes, 0), 1),
        'delayed_by_minutes': quote['delayed_by_minutes'],
        'summary_it': _opening_direction_text(change_pct),
    }

# Exchange date of the last close returned for each symbol.
SESSION_DATES = {}
FEED_SYMBOLS = {'dxy': 'DX-Y.NYB', 'eur_usd': 'EURUSD=X', 'us_10y': '^TNX', 'btp_10y': '10YITY.B', 'vix': '^VIX', 'gold': 'GC=F', 'oil_brent': 'BZ=F', 'sp500': '^GSPC', 'nasdaq': '^IXIC', 'dow': '^DJI', 'stoxx_600': 'EXSA.DE',
                'ftse_mib': 'FTSEMIB.MI', 'nikkei': '^N225', 'shanghai': '000001.SS', 'hang_seng': '^HSI'}


def _session_date(result):
    """Date of the bar that first printed the latest close, in exchange time."""
    closes = result.get('indicators', {}).get('quote', [{}])[0].get('close', [])
    bars = [(t, c) for t, c in zip(result.get('timestamp') or [], closes) if c is not None]
    if not bars:
        return None
    stamp = bars[-1][0]
    for moment, close in reversed(bars):
        if close != bars[-1][1]:
            break
        stamp = moment
    offset = (result.get('meta') or {}).get('gmtoffset') or 0
    return datetime.fromtimestamp(stamp + offset, timezone.utc).date().isoformat()


def get_yahoo_finance(symbol):
    """
    Yahoo Finance API v8 — works from GitHub Actions without keys.
    Symbols: ^GSPC, ^VIX, GC=F (gold), BZ=F (brent), ^TNX (US10Y),
             TLT, DX-Y.NYB (DXY), ^STOXX600, ^N225, 000001.SS, BTC-USD
    """
    SESSION_DATES.pop(symbol, None)
    try:
        headers = {
            'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64)',
            'Accept': 'application/json',
        }
        result = []
        # Alternate Yahoo host is transport redundancy, not independent data.
        for host in ('query1.finance.yahoo.com', 'query2.finance.yahoo.com'):
            try:
                url = f'https://{host}/v8/finance/chart/{symbol}?interval=1d&range=5d'
                r = requests.get(url, headers=headers, timeout=15)
                r.raise_for_status()
                candidate = r.json().get('chart', {}).get('result', [])
                if not candidate or (candidate[0].get('meta') or {}).get('symbol') != symbol:
                    continue
                closes = candidate[0].get('indicators', {}).get('quote', [{}])[0].get('close', [])
                if len({c for c in closes if isinstance(c, (int, float)) and not isinstance(c, bool)
                        and math.isfinite(c) and c > 0}) < 2:
                    continue
                if any(c is not None and (not isinstance(c, (int, float)) or isinstance(c, bool)
                        or not math.isfinite(c) or c <= 0) for c in closes):
                    continue
                if not _session_date(candidate[0]):
                    continue
                result = candidate
                break
            except (requests.RequestException, ValueError, TypeError, KeyError, IndexError, AttributeError):
                continue
        if not result:
            return 'N/A', 'N/A'
        reported_symbol = (result[0].get('meta') or {}).get('symbol')
        if reported_symbol and reported_symbol != symbol:
            return 'N/A', 'N/A'

        indicators = result[0].get('indicators', {})
        quote = indicators.get('quote', [{}])[0]
        closes = quote.get('close', [])
        closes = [c for c in closes if c is not None]
        
        # Troviamo gli ultimi due valori distinti per evitare 0% a mercati chiusi
        distinct_closes = []
        for c in closes:
            if not distinct_closes or c != distinct_closes[-1]:
                distinct_closes.append(c)
        
        if len(distinct_closes) < 2:
            return 'N/A', 'N/A'
            
        close = distinct_closes[-1]
        prev  = distinct_closes[-2]
        SESSION_DATES[symbol] = _session_date(result[0])
        change_pct = ((close - prev) / prev) * 100
        
        if close > 10000:
            val = f'{close:,.0f}'
        elif close > 100:
            val = f'{close:.2f}'
        elif close > 1:
            val = f'{close:.4f}'
        else:
            val = f'{close:.6f}'
        return val, f'{change_pct:+.2f}%'
    except Exception as e:
        logger.error(f'Yahoo {symbol}: {e}')
        return 'N/A', 'N/A'

# Yahoo daily bars are timestamped in the exchange's local trading date.
# IANA zones also handle DST: a fixed current UTC offset is not historical.
WEEKLY_TIMEZONES = {
    '^GSPC': 'America/New_York', '^IXIC': 'America/New_York',
    '^DJI': 'America/New_York', '^VIX': 'America/Chicago',
    '^TNX': 'America/New_York', 'EXSA.DE': 'Europe/Berlin',
    'FTSEMIB.MI': 'Europe/Rome', '^N225': 'Asia/Tokyo',
    '000001.SS': 'Asia/Shanghai', '^HSI': 'Asia/Hong_Kong',
    'GC=F': 'America/New_York', 'BZ=F': 'America/New_York',
    'BTC-USD': 'UTC',
}
NYSE_WEEKLY = {'^GSPC', '^IXIC', '^DJI'}


def _weekly_unavailable(symbol, reason, **metadata):
    return {'status': 'unavailable', 'value': 'N/A', 'change': 'N/A',
            'change_period': 'weekly', 'source': 'Yahoo Finance',
            'source_symbol': symbol, 'reason': reason, **metadata}


def _weekly_quote(result, symbol, now):
    """Compare two *calendar weeks*, not two bars about seven days apart.

    Traditional instruments: last observed completed trading session within
    each Monday-Friday exchange-local week. A Thursday close on Christmas
    week is compared with the preceding week's Friday, not Thursday.
    For NYSE indices validate the expected session against the existing
    calendar; elsewhere record the observed source sessions explicitly.
    BTC: exactly seven completed UTC daily closes, never Sunday's live bar.
    """
    if now.tzinfo is None:
        return _weekly_unavailable(symbol, 'naive_clock')
    if symbol not in WEEKLY_TIMEZONES:
        return _weekly_unavailable(symbol, 'unknown_exchange')
    meta = result.get('meta') or {}
    if meta.get('symbol') and meta['symbol'] != symbol:
        return _weekly_unavailable(symbol, 'source_symbol_mismatch')
    zone_name = ('UTC' if symbol == 'BTC-USD'
                 else (meta.get('exchangeTimezoneName') or WEEKLY_TIMEZONES[symbol]))
    try:
        zone = ZoneInfo(zone_name)
    except (ValueError, KeyError):
        return _weekly_unavailable(symbol, 'unknown_exchange_timezone')
    local_day = now.astimezone(zone).date()
    base = {'source_timezone': zone_name}
    crypto = symbol == 'BTC-USD'
    if crypto:
        end = local_day - timedelta(days=1)
        start = end - timedelta(days=7)
        base.update(comparison_method='completed_utc_7d',
                    period_start=start.isoformat(), period_end=end.isoformat())
    else:
        if local_day.weekday() < 5:
            return _weekly_unavailable(symbol, 'week_not_completed', **base)
        monday = local_day - timedelta(days=local_day.weekday())
        previous_monday = monday - timedelta(days=7)
        friday = monday + timedelta(days=4)
        previous_friday = previous_monday + timedelta(days=4)
        base.update(comparison_method='last_session_each_calendar_week',
                    period_start=previous_monday.isoformat(), period_end=friday.isoformat(),
                    previous_week_start=previous_monday.isoformat(),
                    previous_week_end=previous_friday.isoformat(),
                    current_week_start=monday.isoformat(),
                    current_week_end=friday.isoformat())

    timestamps = result.get('timestamp') or []
    quotes = (result.get('indicators') or {}).get('quote') or []
    closes = quotes[0].get('close') if quotes else None
    if not isinstance(closes, list) or len(timestamps) != len(closes):
        return _weekly_unavailable(symbol, 'malformed_daily_bars', **base)
    bars = {}
    for stamp, close in zip(timestamps, closes):
        if close is None:
            continue
        if not (isinstance(stamp, (int, float)) and math.isfinite(stamp)
                and isinstance(close, (int, float)) and not isinstance(close, bool)
                and math.isfinite(close) and close > 0):
            return _weekly_unavailable(symbol, 'invalid_daily_bar', **base)
        at = datetime.fromtimestamp(stamp, timezone.utc)
        day = at.astimezone(zone).date()
        if at >= now or day >= local_day:
            continue  # never compare a partial or future candle
        if day in bars and bars[day] != close:
            return _weekly_unavailable(symbol, 'conflicting_daily_bars', **base)
        bars[day] = close

    if crypto:
        if start not in bars or end not in bars:
            return _weekly_unavailable(symbol, 'missing_exact_utc_close', **base)
        verification = 'exact_completed_utc_dates'
    else:
        prior = [d for d in bars if previous_monday <= d <= previous_friday]
        current = [d for d in bars if monday <= d <= friday]
        if not prior or not current:
            return _weekly_unavailable(symbol, 'missing_calendar_week', **base)
        start, end = max(prior), max(current)
        # Reuse the already maintained NYSE calendar without changing its ETF
        # logic. Missing expected dates on an ordinary week are not holidays.
        if symbol in NYSE_WEEKLY:
            from etf_flows import is_session, CALENDAR_YEARS
            if previous_monday.year not in CALENDAR_YEARS or friday.year not in CALENDAR_YEARS:
                return _weekly_unavailable(symbol, 'calendar_not_available', **base)
            expected_start = next((previous_friday - timedelta(days=i) for i in range(5)
                                   if is_session(previous_friday - timedelta(days=i))), None)
            expected_end = next((friday - timedelta(days=i) for i in range(5)
                                 if is_session(friday - timedelta(days=i))), None)
            if (start, end) != (expected_start, expected_end):
                return _weekly_unavailable(symbol, 'expected_session_missing', **base)
            verification = 'nyse_calendar'
        else:
            verification = 'source_observed_sessions'
            # The source's latest regular market timestamp is a second
            # completeness check, where it identifies a closed weekday in
            # this week. Reject missing bars and suspicious later forward-filled
            # bars rather than silently treating either as a trading session.
            market_time = meta.get('regularMarketTime')
            if isinstance(market_time, (int, float)) and math.isfinite(market_time):
                latest = datetime.fromtimestamp(market_time, timezone.utc).astimezone(zone).date()
                if monday <= latest <= friday and latest < local_day and latest != end:
                    return _weekly_unavailable(symbol, 'latest_source_session_mismatch', **base)

    prev_close, last_close = bars[start], bars[end]
    change_pct = (last_close / prev_close - 1) * 100
    if last_close > 10000:
        val = f'{last_close:,.0f}'
    elif last_close > 100:
        val = f'{last_close:.2f}'
    elif last_close > 1:
        val = f'{last_close:.4f}'
    else:
        val = f'{last_close:.6f}'
    value = _format_market_value(val)
    if symbol == '^TNX':
        value += '%'
    elif symbol == 'GC=F':
        value = f'${value}/oz'
    elif symbol in ('BTC-USD', 'BZ=F'):
        value = f'${value}'
    return {'status': 'available', 'value': value, 'change': f'{change_pct:+.2f}%',
            'change_period': 'weekly', 'source': 'Yahoo Finance', 'source_symbol': symbol,
            'session_start': start.isoformat(), 'session_end': end.isoformat(),
            'previous_close': prev_close, 'last_close': last_close,
            'session_verification': verification, **base}


def get_yahoo_weekly(symbol, now=None):
    """Sunday recap based only on dated source bars from the two target weeks."""
    now = now or datetime.now(timezone.utc)
    last = _weekly_unavailable(symbol, 'source_unavailable')
    for host in ('query1.finance.yahoo.com', 'query2.finance.yahoo.com'):
        try:
            url = f'https://{host}/v8/finance/chart/{symbol}?interval=1d&range=1mo'
            headers = {'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64)',
                       'Accept': 'application/json'}
            r = requests.get(url, headers=headers, timeout=15)
            r.raise_for_status()
            result = r.json().get('chart', {}).get('result', [])
            if not result:
                continue
            last = _weekly_quote(result[0], symbol, now)
            if last.get('status') == 'available':
                return last
        except (requests.RequestException, ValueError, TypeError, KeyError, IndexError, AttributeError):
            last = _weekly_unavailable(symbol, 'source_error')
    return last


# Simboli per il recap settimanale della domenica (chiave → ticker Yahoo)
WEEKLY_SYMBOLS = {
    'sp500':     '^GSPC',
    'nasdaq':    '^IXIC',
    'dow':       '^DJI',
    'vix':       '^VIX',
    'stoxx_600': 'EXSA.DE',
    'ftse_mib':  'FTSEMIB.MI',
    'nikkei':    '^N225',
    'shanghai':  '000001.SS',
    'hang_seng': '^HSI',
    'gold':      'GC=F',
    'oil_brent': 'BZ=F',
    'us_10y':    '^TNX',
    'btcusd':    'BTC-USD',
}

def get_stooq(symbol):
    SESSION_DATES.pop(symbol, None)
    try:
        url = f'https://stooq.com/q/d/l/?s={symbol}&i=d'
        r = requests.get(url, timeout=15, headers={'User-Agent': 'Mozilla/5.0'})
        
        # Check if the response is actually a CSV or an API/Captcha requirement
        if 'apikey' in r.text.lower() or 'captcha' in r.text.lower():
            logger.warning(f'⚠️ Stooq {symbol}: API Key or Captcha required. Format: {r.text[:50]}...')
            return 'N/A', 'N/A'
            
        lines = r.text.strip().split('\n')
        if len(lines) < 3:
            logger.warning(f'⚠️ Stooq {symbol}: Not enough data lines ({len(lines)})')
            return 'N/A', 'N/A'
            
        last = lines[-1].split(',')
        prev = lines[-2].split(',')
        
        if len(last) < 5 or len(prev) < 5:
            logger.warning(f'⚠️ Stooq {symbol}: Unexpected CSV format (cols: {len(last)})')
            return 'N/A', 'N/A'
            
        close = float(last[4])
        prev_close = float(prev[4])
        last_day, prev_day = date.fromisoformat(last[0]), date.fromisoformat(prev[0])
        if last_day <= prev_day or not math.isfinite(close) or not math.isfinite(prev_close) or prev_close == 0:
            return 'N/A', 'N/A'
        SESSION_DATES[symbol] = last_day.isoformat()
        change_pct = ((close - prev_close) / prev_close) * 100
        
        if close > 1000:
            val = f'{close:,.0f}'
        elif close > 10:
            val = f'{close:.2f}'
        else:
            val = f'{close:.4f}'
        return val, f'{change_pct:+.2f}%'
    except Exception as e:
        logger.error(f'Stooq {symbol}: {e}')
        return 'N/A', 'N/A'

def _yield_card(symbol, monthly_series, today=None):
    """A daily benchmark and a historical monthly series are different products."""
    today = today or datetime.now(ZoneInfo('Europe/Rome')).date()
    SESSION_DATES.pop(symbol, None)
    val, chg = get_stooq(symbol)
    card = {'value': 'N/A', 'change': 'N/A', 'status': 'unavailable',
            'change_period': 'vs_previous_close', 'source_symbol': symbol}
    try:
        observed = date.fromisoformat(SESSION_DATES.get(symbol, ''))
        number = float(val)
        if math.isfinite(number) and timedelta(0) < today - observed <= timedelta(days=7):
            return dict(card, value=f'{number:.2f}%', change=chg,
                        status='available', session_date=observed.isoformat(),
                        source='Stooq', frequency='daily', yield_percent=number)
    except (ValueError, TypeError):
        pass
    if FRED_API_KEY:
        try:
            r = requests.get('https://api.stlouisfed.org/fred/series/observations',
                params={'series_id': monthly_series, 'api_key': FRED_API_KEY,
                        'file_type': 'json', 'sort_order': 'desc', 'limit': 1}, timeout=15)
            r.raise_for_status()
            row = r.json().get('observations', [])[0]
            observed = date.fromisoformat(row['date'])
            value = float(row['value'])
            if observed.day == 1 and observed <= today and math.isfinite(value):
                card['historical_monthly'] = {
                    'value': f'{value:.2f}%', 'reference_period': observed.strftime('%Y-%m'),
                    'source': 'FRED/OECD', 'source_series': monthly_series,
                    'frequency': 'monthly'}
                card['reason'] = 'monthly_fallback_not_daily'
        except (ValueError, KeyError, TypeError, IndexError, requests.RequestException):
            logger.warning('Monthly yield fallback unavailable: %s', monthly_series)
    return card


def get_btp_10y_yield():
    return _yield_card('10YITY.B', 'IRLTLT01ITM156N')


def bond_spread(btp, bund):
    """Only combine same-date daily benchmarks from the same feed."""
    unavailable = {'value': 'N/A', 'change': 'N/A', 'status': 'unavailable',
                   'reason': 'no_matched_daily_benchmarks'}
    if not (btp.get('status') == bund.get('status') == 'available'
            and btp.get('frequency') == bund.get('frequency') == 'daily'
            and btp.get('source') == bund.get('source') == 'Stooq'
            and btp.get('session_date') and btp.get('session_date') == bund.get('session_date')):
        return unavailable
    try:
        date.fromisoformat(btp['session_date'])
        a, b = (float(row.get('yield_percent', row['value'].rstrip('%'))) for row in (btp, bund))
        if not all(map(math.isfinite, (a, b))):
            return unavailable
    except (TypeError, ValueError, KeyError):
        return unavailable
    return {'value': f'{(a-b)*100:.0f} bp', 'change': '', 'status': 'available',
            'source': 'Stooq', 'frequency': 'daily', 'session_date': btp['session_date']}


def get_monthly_m2_series(series_id):
    """Monthly observation and exact year-on-year comparator; never skip gaps."""
    if not FRED_API_KEY:
        return None
    try:
        r = requests.get('https://api.stlouisfed.org/fred/series/observations',
            params={'series_id':series_id,'api_key':FRED_API_KEY,'file_type':'json',
                    'sort_order':'desc','limit':25},timeout=15)
        r.raise_for_status()
        obs=r.json()['observations']
        from math import isfinite
        now=datetime.now(timezone.utc).date()
        valid=[]
        for row in obs:
            try:
                d=date.fromisoformat(row['date'])
                val=float(row['value'])
                if d.day==1 and d<=now and isfinite(val) and val>0:
                    valid.append((d,val))
            except (TypeError,ValueError,KeyError):
                continue
        if not valid:
            return None
        d=max(x[0] for x in valid)
        values={v for day,v in valid if day==d}
        if len(values)!=1 or (now-d).days>120:
            return None
        yoy,_=monthly_yoy(obs,d.isoformat())
        return {'source_series':series_id,'reference_period':d.strftime('%Y-%m'),
                'value':values.pop(),'yoy_pct':yoy}
    except Exception as e:
        logger.warning('FRED monthly M2 %s: %s',series_id,type(e).__name__)
        return None


def get_fred_series(series_id):
    """Compatibility helper used for monthly US dollar M2 only."""
    row=get_monthly_m2_series(series_id)
    if not row or series_id!='M2SL':
        return 'N/A','N/A'
    amount=row['value']
    val=f'${amount/1000:.1f}T' if amount>1000 else f'${amount:.0f}B'
    return val, f"{row['yoy_pct']:+.1f}% YoY" if row['yoy_pct'] is not None else 'N/A'

# Release FRED per la "settimana in arrivo" domenicale — SOLO indicatori non già
# coperti dal calendario statico del summarizer (CPI/NFP/PIL/PCE/Fed/BCE).
FRED_WEEK_AHEAD_RELEASES = {
    'Advance Monthly Sales for Retail and Food Services': 'Vendite al dettaglio USA',
    'Producer Price Index': 'PPI USA',
    'Surveys of Consumers': 'Fiducia consumatori (Univ. Michigan)',
    'Job Openings and Labor Turnover Survey': 'JOLTS (posti vacanti USA)',
    'New Residential Construction': 'Nuovi cantieri USA',
}

def get_fred_release_calendar(days=8):
    """
    Release macro USA in calendario nei prossimi `days` giorni via FRED
    releases/dates. Whitelist FRED_WEEK_AHEAD_RELEASES + guardia anti-rumore:
    le release senza data fissa (es. FOMC Press Release) compaiono su OGNI
    giorno della finestra con include_release_dates_with_no_data → scartate
    se presenti su più di 2 date distinte.
    """
    if not FRED_API_KEY:
        return []
    try:
        start = (datetime.now(timezone.utc) + timedelta(days=1)).strftime('%Y-%m-%d')
        end = (datetime.now(timezone.utc) + timedelta(days=days)).strftime('%Y-%m-%d')
        r = requests.get('https://api.stlouisfed.org/fred/releases/dates', params={
            'api_key': FRED_API_KEY, 'file_type': 'json',
            'include_release_dates_with_no_data': 'true',
            'realtime_start': start, 'realtime_end': end,
            'sort_order': 'asc', 'limit': 1000}, timeout=45)
        r.raise_for_status()
        data = r.json().get('release_dates', [])

        dates_by_release = {}
        for d in data:
            name = d.get('release_name')
            if name in FRED_WEEK_AHEAD_RELEASES:
                dates_by_release.setdefault(name, set()).add(d.get('date'))

        out = []
        for name, dates in dates_by_release.items():
            if len(dates) > 2:
                continue  # senza calendario fisso: rumore
            for dt in sorted(dates):
                out.append({'date': dt, 'label': FRED_WEEK_AHEAD_RELEASES[name]})
        out.sort(key=lambda e: e['date'])
        return out
    except Exception as e:
        logger.error(f'FRED release calendar: {e}')
        return []

def get_bund_10y_yield():
    return _yield_card('10YDEY.B', 'IRLTLT01DEM156N')


def get_fed_target_range():
    """Target range UFFICIALE Fed Funds da FRED (DFEDTARL/DFEDTARU, serie giornaliere).
    A differenza di FEDFUNDS (tasso effettivo medio mensile), è il range citato dai mercati."""
    if not FRED_API_KEY:
        return None
    try:
        histories = {}
        for sid in ('DFEDTARL', 'DFEDTARU'):
            r = requests.get('https://api.stlouisfed.org/fred/series/observations',
                             params={'series_id': sid, 'api_key': FRED_API_KEY, 'file_type': 'json',
                                     'sort_order': 'desc', 'limit': 2000}, timeout=15)
            r.raise_for_status()
            obs = [item for item in r.json().get('observations', [])
                   if item.get('value') not in (None, '.') and item.get('date')]
            if not obs:
                return None
            histories[sid] = {item['date']: float(item['value']) for item in obs}

        common_dates = sorted(
            set(histories['DFEDTARL']) & set(histories['DFEDTARU']),
            reverse=True,
        )
        if not common_dates:
            return None

        latest_date = common_dates[0]
        current = (
            histories['DFEDTARL'][latest_date],
            histories['DFEDTARU'][latest_date],
        )
        previous = next((
            (histories['DFEDTARL'][date], histories['DFEDTARU'][date])
            for date in common_dates[1:]
            if (histories['DFEDTARL'][date], histories['DFEDTARU'][date]) != current
        ), None)

        result = {
            'value': f'{current[0]:.2f}% - {current[1]:.2f}%',
            'observed_on': latest_date,
        }
        if previous:
            result['previous'] = f'{previous[0]:.2f}% - {previous[1]:.2f}%'
        return result
    except Exception as e:
        logger.error(f'FRED Fed target range: {e}')
        return None

def get_global_m2_card():
    """US M2 level (USD billions), plus directional four-region proxy only
    when all exact monthly YoY rates share an observation month. Never call
    the US figure a global balance or infer contraction from missing regions.
    """
    series=('M2SL','MABMM301EZM189S','MYAGM2JPM189S','MYAGM2CNM189N')
    rows=[get_monthly_m2_series(k) for k in series]
    us=rows[0]
    card={'value':'N/A','change':'N/A','source':'FRED','source_series':'M2SL',
          'value_scope':'US M2, not global aggregate','frequency':'monthly',
          'change_period':'year_over_year','global_proxy_status':'unverified'}
    if not us:
        return card
    amount=us['value']
    card.update(value=f'${amount/1000:.1f}T' if amount>1000 else f'${amount:.0f}B',
                reference_period=us['reference_period'])
    if us['yoy_pct'] is not None:
        card['change']=f"US YoY: {us['yoy_pct']:+.1f}%"
    if all(r and r['yoy_pct'] is not None and r['reference_period']==us['reference_period'] for r in rows):
        expanding=sum(r['yoy_pct']>0 for r in rows)
        card.update(global_proxy_status='available',global_proxy_positive_regions=expanding,
                    global_proxy_series=list(series),global_proxy_reference_period=us['reference_period'])
        card['change']+=f' | M2 proxy: {expanding}/4 regions positive'
    return card


def get_global_m2_proxy():
    card=get_global_m2_card()
    return card['value'],card['change']

def get_crypto_fear_greed():
    """Recupera l'indice Crypto Fear & Greed da alternative.me."""
    try:
        url = 'https://api.alternative.me/fng/'
        headers = {'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64)'}
        r = requests.get(url, headers=headers, timeout=10)
        data = r.json()
        val = data['data'][0]['value']
        cls = data['data'][0]['value_classification']
        return val, cls
    except Exception as e:
        logger.error(f'Fear & Greed: {e}')
        return 'N/A', 'N/A'

def get_coingecko_prices():
    """Recupera prezzi BTC, ETH, SOL da CoinGecko (API pubblica)."""
    try:
        url = 'https://api.coingecko.com/api/v3/simple/price?ids=bitcoin,ethereum,solana,binancecoin&vs_currencies=usd&include_24hr_change=true'
        r = requests.get(url, timeout=15)
        data = r.json()
        
        res = {}
        mapping = {
            'bitcoin': 'BTC',
            'ethereum': 'ETH',
            'solana': 'SOL',
            'binancecoin': 'BNB'
        }
        for cg_id, ticker in mapping.items():
            if cg_id in data:
                price = data[cg_id]['usd']
                change = data[cg_id]['usd_24h_change']
                res[ticker] = {
                    'value': f'${price:,.0f}' if price > 1000 else f'${price:.2f}',
                    'change': f'{change:+.2f}%'
                }
        return res
    except Exception as e:
        logger.error(f'CoinGecko: {e}')
        return {}

def get_crypto_data():
    """Wrapper per aggregare dati crypto."""
    fng_val, fng_cls = get_crypto_fear_greed()
    prices = get_coingecko_prices()
    return {
        'fear_greed': {'value': fng_val, 'class': fng_cls},
        'prices': prices
    }

def get_etf_flow():
    """Fetch the source total; returns an explicit unverified state otherwise."""
    from etf_flows import fetch_flow

    def fetch(url):
        response = requests.get(url, timeout=15)
        response.raise_for_status()
        return response.text

    result = fetch_flow(fetch, datetime.now(timezone.utc))
    for failure in result['fallbacks']:
        logger.warning('ETF source %s not used: %s', failure['source'], failure['reason'])
    return result


def get_macro_calendar() -> dict:
    """
    Scarica dati macro USA via FRED API.
    Se il dato è recente (ultimi 45 giorni) → status released.
    Altrimenti → status upcoming con next_release dal calendario statico.
    """
    if not FRED_API_KEY:
        logger.warning('⚠️ FRED_API_KEY non configurata — macro calendar skip')
        return {}

    # Calendario release date 2026 — tutte le date dell'anno
    # Fonte: https://www.bls.gov/schedule/ e https://www.federalreserve.gov/
    RELEASE_SCHEDULE = {
        'cpi':         ['2026-01-14', '2026-02-12', '2026-03-12', '2026-04-10', '2026-05-13', '2026-06-10',
                        '2026-07-14', '2026-08-12', '2026-09-11', '2026-10-13', '2026-11-12', '2026-12-10', '2027-01-13'],
        'core_cpi':    ['2026-01-14', '2026-02-12', '2026-03-12', '2026-04-10', '2026-05-13', '2026-06-10',
                        '2026-07-14', '2026-08-12', '2026-09-11', '2026-10-13', '2026-11-12', '2026-12-10', '2027-01-13'],
        'nfp':         ['2026-01-09', '2026-02-06', '2026-03-06', '2026-04-03', '2026-05-08', '2026-06-05',
                        '2026-07-02', '2026-08-07', '2026-09-04', '2026-10-02', '2026-11-06', '2026-12-04', '2027-01-08'],
        'unemployment':['2026-01-09', '2026-02-06', '2026-03-06', '2026-04-03', '2026-05-08', '2026-06-05',
                        '2026-07-02', '2026-08-07', '2026-09-04', '2026-10-02', '2026-11-06', '2026-12-04', '2027-01-08'],
        'pce_core':    ['2026-01-30', '2026-02-27', '2026-03-28', '2026-04-30', '2026-05-29', '2026-06-26',
                        '2026-07-31', '2026-08-28', '2026-09-25', '2026-10-30', '2026-11-25', '2026-12-23', '2027-01-28'],
        'fed_funds':   ['2026-01-28', '2026-03-18', '2026-04-29', '2026-06-17', '2026-07-29', '2026-09-16',
                        '2026-10-28', '2026-12-09', '2027-01-27', '2027-03-17'],
        'gdp':         ['2026-01-29', '2026-04-29', '2026-07-29', '2026-10-29', '2026-12-23', '2027-01-28'],
    }

    def _next_release_for(key):
        """Restituisce la prossima data di release futura per un indicatore."""
        today = datetime.now(timezone.utc).strftime('%Y-%m-%d')
        dates = RELEASE_SCHEDULE.get(key, [])
        for d in dates:
            if d >= today:
                return d
        return None

    NEXT_RELEASE = {k: _next_release_for(k) for k in RELEASE_SCHEDULE}

    # Serie FRED → (label, unità, decimali)
    SERIES = {
        'cpi':         ('CPIAUCNS',       'CPI YoY USA',          1, '%', 'CPI YoY USA'),
        'core_cpi':    ('CPILFENS',       'Core CPI YoY USA',     1, '%', 'Core CPI YoY USA'),
        'nfp':         ('PAYEMS',         'Non-Farm Payrolls',     0, 'K', 'Non-Farm Payrolls'),
        'unemployment':('UNRATE',         'Unemployment Rate USA', 1, '%', 'Tasso Disoccupazione USA'),
        'pce_core':    ('PCEPILFE',       'PCE Core YoY',         1, '%', 'PCE Core YoY'),
        'fed_funds':   ('FEDFUNDS',       'Fed Funds Rate',        2, '%', 'Tasso Fed Funds'),
        'gdp':         ('A191RL1Q225SBEA','GDP QoQ USA annualized', 1, '%', 'PIL QoQ USA annualizzato'),
    }

    BASE = 'https://api.stlouisfed.org/fred/series/observations'
    # Quarterly observations are dated at the start of the quarter.
    cutoff = datetime.now(timezone.utc) - timedelta(days=120)
    quarterly_cutoff = datetime.now(timezone.utc) - timedelta(days=230)
    result = {}

    for key, (series_id, label_en, decimals, unit, label_it) in SERIES.items():
        try:
            params = {
                'series_id':       series_id,
                'api_key':         FRED_API_KEY,
                'file_type':       'json',
                'sort_order':      'desc',
                'limit':           25, # Aumentato per trovare YoY (12 mesi fa)
                'observation_start': '2024-01-01',
            }
            r = requests.get(BASE, params=params, timeout=15)
            r.raise_for_status()
            obs = r.json().get('observations', [])

            if not obs:
                raise ValueError('Nessuna osservazione')

            latest = obs[0]
            val_raw = latest.get('value', '.')
            date_str = latest.get('date', '')

            # Controlla se il dato è recente (released) o vecchio (upcoming)
            try:
                obs_dt = datetime.strptime(date_str, '%Y-%m-%d').replace(tzinfo=timezone.utc)
                is_recent = obs_dt >= (quarterly_cutoff if key == 'gdp' else cutoff)
            except Exception:
                is_recent = False

            if val_raw == '.' or not is_recent:
                # Fallback: prendi l'ultimo valore disponibile anche se non recente
                latest_obs = [o for o in obs if o['value'] != '.']
                if latest_obs:
                   val_fallback = float(latest_obs[0]['value'])
                   prev_fallback = float(latest_obs[1]['value']) if len(latest_obs) > 1 else None
                   
                   # Formattazione base (senza YoY complesso per brevità nel fallback)
                   val_fmt = f'{val_fallback:.{decimals}f}{unit}'
                   prev_fmt = f'{prev_fallback:.{decimals}f}{unit}' if prev_fallback else 'N/A'
                   
                   result[key] = {
                       'label':        label_it,
                       'label_it':     label_it,
                       'label_en':     label_en,
                       'value':        None,
                       'previous':     'N/A',
                       'status':       'upcoming',
                       'next_release': NEXT_RELEASE.get(key, 'N/A'),
                   }
                else:
                    result[key] = {
                        'label':        label_it,
                        'label_it':     label_it,
                        'label_en':     label_en,
                        'value':        None,
                        'unit':         unit,
                        'status':       'upcoming',
                        'next_release': NEXT_RELEASE.get(key, 'N/A'),
                    }
                logger.info(f'📅 {label_it}: upcoming ({NEXT_RELEASE.get(key)}) - showing last: {result[key].get("value")}')
                continue

            val = float(val_raw)
            previous = obs[1] if len(obs) > 1 else None
            prev_val = float(previous['value']) if previous and previous['value'] != '.' else None

            # Calcolo Valore Visualizzato (val_fmt) e Previous
            if key in ('cpi', 'core_cpi', 'pce_core'):
                yoy, prev_yoy = monthly_yoy(obs, date_str)
                val_fmt = f'{yoy:.{decimals}f}{unit}' if yoy is not None else 'N/A'
                prev_fmt = f'{prev_yoy:.{decimals}f}{unit}' if prev_yoy is not None else 'N/A'

            elif key == 'nfp':
                # NFP: Valore è la variazione (+200k), Previous è la variazione del mese scorso
                # PAYEMS è in migliaia, quindi diff 150 = 150K.
                change = val - prev_val if prev_val else 0
                val_fmt = f'{change:+.0f}K'
                
                # Previous NFP (variazione del mese precedente: obs[1] - obs[2])
                if len(obs) >= 3 and obs[1]['value'] != '.' and obs[2]['value'] != '.':
                    p_val = float(obs[1]['value'])
                    p_prev = float(obs[2]['value'])
                    p_change = p_val - p_prev
                    prev_fmt = f'{p_change:+.0f}K'
                else:
                    prev_fmt = 'N/A'
            else:
                # Unemployment, Fed Funds, GDP (già in %)
                val_fmt = f'{val:.{decimals}f}{unit}'
                prev_fmt = f'{prev_val:.{decimals}f}{unit}' if prev_val else 'N/A'

            result[key] = {
                'label':        label_it,
                'label_it':     label_it,
                'label_en':     label_en,
                'value':        val_fmt,
                'previous':     prev_fmt,
                'reference_period': reference_period(date_str, 'quarter' if key == 'gdp' else 'month'),
                'status':       'released' if val_fmt != 'N/A' else 'unverified',
                'source':       'FRED',
                'source_series': series_id,
                'source_url':   f'https://fred.stlouisfed.org/series/{series_id}',
                'next_release': NEXT_RELEASE.get(key, 'N/A'),
            }
            logger.info(f'{label_it}: {val_fmt} (prev: {prev_fmt})')

        except Exception as e:
            logger.error(f'✗ FRED {key} ({series_id}): {e}')

    return result

def _format_market_value(val):
    """Tronca decimali a 2 cifre per il risparmio nel JSON."""
    if val == 'N/A' or not val: return val
    val_str = str(val).replace(',', '')
    if '.' in val_str:
        try:
            import re
            return re.sub(r'(\d+)\.(\d{2})\d+', r'\1.\2', val_str)
        except: return val
    return val

def fetch_eurostat_indicator(indicator_url: str):
    """
    Helper per recuperare dati da Eurostat API.
    Restituisce (valore, precedente, data_str)
    """
    try:
        r = requests.get(indicator_url, timeout=15)
        r.raise_for_status()
        data = r.json()
        values = data.get('value', {})
        indices = sorted([int(k) for k in values.keys()])
        
        if not indices:
            return None, None, None
            
        latest_idx = indices[-1]
        prev_idx = indices[-2] if len(indices) > 1 else None
        
        val = float(values[str(latest_idx)])
        prev = float(values[str(prev_idx)]) if prev_idx is not None else None
        
        time_cat = data['dimension']['time']['category']
        time_labels = {idx: label for label, idx in time_cat['index'].items()}
        date_str = time_labels.get(latest_idx, "N/A")
        
        return val, prev, date_str
    except Exception as e:
        logger.error(f'✗ Eurostat Error ({indicator_url.split("/")[-1].split("?")[0]}): {e}')
        return None, None, None

def get_macro_calendar_eu() -> dict:
    """
    Scarica dati macro Eurozona via Eurostat API + FRED.
    """
    FRED_API_KEY = os.environ.get('FRED_API_KEY', '')
    
    RELEASE_SCHEDULE_EU = {
        'ecb_rate':        ['2026-01-30', '2026-03-06', '2026-04-02', '2026-04-30', '2026-06-05', '2026-07-17',
                            '2026-09-10', '2026-10-29', '2026-12-17', '2027-02-04', '2027-03-18'],
        'cpi_eu':          ['2026-01-07', '2026-02-03', '2026-03-03', '2026-04-02', '2026-04-30', '2026-06-03',
                            '2026-07-01', '2026-07-31', '2026-09-01', '2026-10-01', '2026-10-30', '2026-12-01', '2027-01-06'],
        'gdp_eu':          ['2026-01-30', '2026-04-30', '2026-07-31', '2026-10-30'],
        'unemployment_eu': ['2026-01-09', '2026-02-03', '2026-03-03', '2026-04-01', '2026-04-30', '2026-06-03',
                            '2026-07-01', '2026-07-31', '2026-09-01', '2026-10-01', '2026-10-30', '2026-12-01'],
    }

    def _next_eu_release(key):
        today = datetime.now(timezone.utc).strftime('%Y-%m-%d')
        dates = RELEASE_SCHEDULE_EU.get(key, [])
        for d in dates:
            if d >= today:
                return d
        return None

    NEXT_RELEASE_EU = {k: _next_eu_release(k) for k in RELEASE_SCHEDULE_EU}

    result = {}
    cutoff_short = datetime.now(timezone.utc) - timedelta(days=60)  # Per CPI/Unemp
    cutoff_long = datetime.now(timezone.utc) - timedelta(days=150) # Per GDP (trimestrale)

    # 1. Indicatore PIL (Eurostat)
    gdp_url = "https://ec.europa.eu/eurostat/api/dissemination/statistics/1.0/data/namq_10_gdp?geo=EA&unit=CLV_PCH_PRE&na_item=B1GQ&s_adj=SCA&lastTimePeriod=2"
    val, prev, date_str = fetch_eurostat_indicator(gdp_url)
    if val is not None:
        is_recent = False
        try:
            if '-Q' in date_str:
                year, q = date_str.split('-Q')
                month = int(q) * 3
                dt = datetime(int(year), month, 28, tzinfo=timezone.utc)
                is_recent = dt >= cutoff_long
        except: pass

        if is_recent:
            result['gdp_eu'] = {
                'label':        'PIL QoQ Eurozona',
                'label_it':     'PIL QoQ Eurozona',
                'label_en':     'GDP QoQ Eurozone',
                'value':        f'{val:.1f}%',
                'previous':     f'{prev:.1f}%' if prev is not None else 'N/A',
                'reference_period': date_str,
                'status':       'released',
                'next_release': NEXT_RELEASE_EU.get('gdp_eu', 'N/A'),
                'region':       'EU',
                'source': 'Eurostat', 'source_series': 'namq_10_gdp', 'source_url': gdp_url,
            }
            logger.info(f'✅ EU PIL QoQ: {val:.1f}% ({date_str})')
        else:
            logger.warning(f'⚠️ EU PIL QoQ: Dato datato ({date_str})')

    # 2. Indicatore Inflazione CPI (Eurostat)
    cpi_url = "https://ec.europa.eu/eurostat/api/dissemination/statistics/1.0/data/prc_hicp_minr?geo=EA&coicop18=TOTAL&unit=RCH_A&lastTimePeriod=2"
    val, prev, date_str = fetch_eurostat_indicator(cpi_url)
    if val is not None:
        is_recent = False
        try:
            dt = datetime.strptime(date_str, '%Y-%m').replace(tzinfo=timezone.utc)
            is_recent = dt >= cutoff_short
        except: pass

        if is_recent:
            result['cpi_eu'] = {
                'label':        'CPI YoY Eurozona',
                'label_it':     'CPI YoY Eurozona',
                'label_en':     'CPI YoY Eurozone',
                'value':        f'{val:.1f}%',
                'previous':     f'{prev:.1f}%' if prev is not None else 'N/A',
                'reference_period': date_str,
                'status':       'released',
                'next_release': NEXT_RELEASE_EU.get('cpi_eu', 'N/A'),
                'region':       'EU',
                'source': 'Eurostat', 'source_series': 'prc_hicp_minr', 'source_url': cpi_url,
            }
            logger.info(f'✅ EU CPI YoY: {val:.1f}% ({date_str})')

    # 3. Indicatore Disoccupazione (Eurostat)
    unemp_url = "https://ec.europa.eu/eurostat/api/dissemination/statistics/1.0/data/une_rt_m?geo=EA21&unit=PC_ACT&s_adj=SA&age=TOTAL&sex=T&lastTimePeriod=2"
    val, prev, date_str = fetch_eurostat_indicator(unemp_url)
    if val is not None:
        is_recent = False
        try:
            dt = datetime.strptime(date_str, '%Y-%m').replace(tzinfo=timezone.utc)
            # Published about five weeks after the month, shown for a month more.
            is_recent = dt >= datetime.now(timezone.utc) - timedelta(days=100)
        except: pass

        if is_recent:
            result['unemployment_eu'] = {
                'label':        'Disoccupazione Eurozona',
                'label_it':     'Disoccupazione Eurozona',
                'label_en':     'Unemployment Eurozone',
                'value':        f'{val:.1f}%',
                'previous':     f'{prev:.1f}%' if prev is not None else 'N/A',
                'reference_period': date_str,
                'status':       'released',
                'next_release': NEXT_RELEASE_EU.get('unemployment_eu', 'N/A'),
                'region':       'EU',
                'source': 'Eurostat', 'source_series': 'une_rt_m', 'source_url': unemp_url,
            }
            logger.info(f'✅ EU Disoccupazione: {val:.1f}% ({date_str})')

    # 4. Tasso BCE (FRED)
    if FRED_API_KEY:
        # Recuperiamo il tasso principale (Refinancing Rate)
        try:
            params = {'series_id': 'ECBMRRFR', 'api_key': FRED_API_KEY, 'file_type': 'json', 'sort_order': 'desc', 'limit': 2000}
            r = requests.get('https://api.stlouisfed.org/fred/series/observations', params=params, timeout=15)
            r.raise_for_status()
            obs = r.json().get('observations', [])
            if obs and obs[0]['value'] != '.':
                clean_obs = [item for item in obs if item.get('value') not in (None, '.')]
                val_bce = float(clean_obs[0]['value'])
                date_bce = clean_obs[0]['date']
                prev_bce = next((
                    float(item['value']) for item in clean_obs[1:]
                    if float(item['value']) != val_bce
                ), None)
                result['ecb_rate'] = {
                    'label': 'Tasso BCE (Refi)',
                    'label_it': 'Tasso BCE (Refi)',
                    'label_en': 'ECB Rate (Refi)',
                    'value': f'{val_bce:.2f}%',
                    'observed_on': date_bce,
                    'status': 'released',
                    'next_release': NEXT_RELEASE_EU.get('ecb_rate', 'N/A'),
                    'region': 'EU',
                    'is_main_rate': True
                }
                # First day of the current level, known only if an older level is in the data.
                if prev_bce is not None:
                    current = []
                    for item in clean_obs:
                        if float(item['value']) != val_bce:
                            break
                        current.append(item['date'])
                    result['ecb_rate']['changed_on'] = current[-1]
                if prev_bce is not None:
                    result['ecb_rate']['previous'] = f'{prev_bce:.2f}%'
                logger.info(f'✅ EU Tasso BCE (Refi): {val_bce:.2f}% ({date_bce})')
        except Exception as e:
            logger.error(f'✗ FRED ECB Main Rate: {e}')

        # Aggiungiamo anche il tasso sui depositi per completezza
        try:
            params = {'series_id': 'ECBDFR', 'api_key': FRED_API_KEY, 'file_type': 'json', 'sort_order': 'desc', 'limit': 2000}
            r = requests.get('https://api.stlouisfed.org/fred/series/observations', params=params, timeout=15)
            r.raise_for_status()
            obs = r.json().get('observations', [])
            if obs and obs[0]['value'] != '.':
                clean_obs = [item for item in obs if item.get('value') not in (None, '.')]
                val_dep = float(clean_obs[0]['value'])
                prev_dep = next((
                    float(item['value']) for item in clean_obs[1:]
                    if float(item['value']) != val_dep
                ), None)
                result['ecb_deposit_rate'] = {
                    'label': 'Tasso Depositi BCE',
                    'label_it': 'Tasso Depositi BCE',
                    'label_en': 'ECB Deposit Rate',
                    'value': f'{val_dep:.2f}%',
                    'observed_on': clean_obs[0].get('date'),
                    'status': 'released',
                    'region': 'EU'
                }
                if prev_dep is not None:
                    result['ecb_deposit_rate']['previous'] = f'{prev_dep:.2f}%'
                    current = []
                    for item in clean_obs:
                        if float(item['value']) != val_dep:
                            break
                        current.append(item['date'])
                    result['ecb_deposit_rate']['changed_on'] = current[-1]
        except Exception as e:
            logger.error(f'✗ FRED ECB Deposit Rate: {e}')

    # Gestione fallback per indicatori mancanti (status upcoming)
    for key in ['gdp_eu', 'cpi_eu', 'unemployment_eu', 'ecb_rate']:
        if key not in result:
            labels = {
                'gdp_eu': ('PIL Eurozona', 'Eurozone GDP'),
                'cpi_eu': ('CPI Eurozona', 'Eurozone CPI'),
                'unemployment_eu': ('Disoccupazione Eurozona', 'EU Unemployment'),
                'ecb_rate': ('Tasso BCE', 'ECB Rate')
            }.get(key, (key, key))
            result[key] = {
                'label': labels[0],
                'label_it': labels[0],
                'label_en': labels[1],
                'value': None,
                'status': 'upcoming',
                'next_release': NEXT_RELEASE_EU.get(key, 'N/A'),
                'region': 'EU',
            }

    return result

def run():
    logger.info('📈 Recupero dati di mercato (v15-robust-path)...')
    results = {}

    val, chg = get_yahoo_finance('DX-Y.NYB')
    results['dxy'] = {'value': _format_market_value(val), 'change': chg}
    logger.info(f'DXY: {val}')

    val, chg = get_yahoo_finance('EURUSD=X')
    results['eur_usd'] = {'value': _format_market_value(val), 'change': chg}
    logger.info(f'EUR/USD: {val}')

    val, chg = get_yahoo_finance('^GSPC')
    results['sp500'] = {'value': _format_market_value(val), 'change': chg}
    logger.info(f'S&P 500: {val}')

    val, chg = get_yahoo_finance('^IXIC')
    results['nasdaq'] = {'value': _format_market_value(val), 'change': chg}
    logger.info(f'Nasdaq: {val}')

    val, chg = get_yahoo_finance('^DJI')
    results['dow'] = {'value': _format_market_value(val), 'change': chg}
    logger.info(f'Dow Jones: {val}')

    val, chg = get_yahoo_finance('^VIX')
    results['vix'] = {'value': _format_market_value(val), 'change': chg}
    logger.info(f'VIX: {val}')

    val, chg = get_yahoo_finance('TLT')
    results['tlt'] = {'value': _format_market_value(val), 'change': chg}
    logger.info(f'TLT: {val}')

    val, chg = get_yahoo_finance('^TNX')
    results['us_10y'] = {'value': f'{_format_market_value(val)}%' if val != 'N/A' else 'N/A', 'change': chg}
    logger.info(f'US 10Y: {val}')

    val, chg = get_yahoo_finance('GC=F')
    results['gold'] = {'value': f'${_format_market_value(val)}/oz' if val != 'N/A' else 'N/A', 'change': chg}
    logger.info(f'Gold: {val}')

    val, chg = get_yahoo_finance('BTC-USD')
    results['btcusd'] = {'value': f'${_format_market_value(val)}' if val != 'N/A' else 'N/A', 'change': chg}
    logger.info(f'BTC: {val}')

    val, chg = get_yahoo_finance('BZ=F')
    results['oil_brent'] = {'value': f'${_format_market_value(val)}' if val != 'N/A' else 'N/A', 'change': chg}
    logger.info(f'Brent: {val}')

    val, chg = get_yahoo_finance('EXSA.DE')
    results['stoxx_600'] = {'value': _format_market_value(val), 'change': chg}
    logger.info(f'STOXX 600: {val}')

    val, chg = get_yahoo_finance('FTSEMIB.MI')
    results['ftse_mib'] = {'value': _format_market_value(val), 'change': chg}
    logger.info(f'FTSE MIB: {val}')

    val, chg = get_yahoo_finance('^N225')
    results['nikkei'] = {'value': _format_market_value(val), 'change': chg}
    logger.info(f'Nikkei: {val}')

    val, chg = get_yahoo_finance('000001.SS')
    results['shanghai'] = {'value': _format_market_value(val), 'change': chg}
    logger.info(f'Shanghai: {val}')

    val, chg = get_yahoo_finance('^HSI')
    results['hang_seng'] = {'value': _format_market_value(val), 'change': chg}
    logger.info(f'Hang Seng: {val}')

    results['europe_futures'] = get_europe_futures_signal()
    futures = results['europe_futures']
    if futures['status'] == 'available':
        logger.info(
            'EURO STOXX 50 futures roll: %+.3f%% (%s min fa)',
            futures['change_pct'], futures['age_minutes'],
        )
    else:
        logger.info('EURO STOXX 50 futures roll non usato: %s', futures['reason'])

    results['btp_10y'] = get_btp_10y_yield()
    results['bund_10y'] = get_bund_10y_yield()
    results['btp_bund_spread'] = bond_spread(results['btp_10y'], results['bund_10y'])
    logger.info('BTP 10Y: %s; BTP-Bund spread: %s',
                results['btp_10y']['value'], results['btp_bund_spread']['value'])

    results['global_m2'] = get_global_m2_card()
    logger.info('US M2 / regional proxy: %s', results['global_m2'])

    from etf_flows import flow_card
    etf_data = get_etf_flow()
    results['btc_etf_flow'] = flow_card(etf_data, datetime.now(timezone.utc).date())
    results['btc_etf_data'] = etf_data # Fonte, seduta, stato e motivo dei fallback
    logger.info(f"BTC ETF Flow: {results['btc_etf_flow']['value']}")

    # Crypto data
    logger.info('₿ Fetching crypto data...')
    results['crypto'] = get_crypto_data()
    for item in results['crypto'].get('prices', {}).values():
        item['change_period'] = '24h'
    logger.info(f'Crypto: BTC {results["crypto"]["prices"].get("BTC", {}).get("value", "N/A")}, '
                f'F&G: {results["crypto"]["fear_greed"]["value"]}')

    for key in ('eur_usd', 'dxy', 'sp500', 'nasdaq', 'dow', 'vix', 'tlt', 'us_10y', 'gold', 'btcusd', 'oil_brent', 'stoxx_600', 'ftse_mib', 'nikkei', 'shanghai', 'hang_seng', 'btp_10y'):
        if key in results:
            results[key]['change_period'] = 'vs_previous_close'
    for key, symbol in FEED_SYMBOLS.items():
        if key in results and key != 'btp_10y' and SESSION_DATES.get(symbol):
            results[key]['session_date'] = SESSION_DATES[symbol]
            results[key]['source_symbol'] = symbol
            results[key]['source'] = 'Stooq' if key == 'btp_10y' else 'Yahoo Finance'

    from market_fallbacks import collect_fallbacks
    results['market_fallbacks'] = collect_fallbacks(
        results, FEED_SYMBOLS, ROOT / 'docs' / 'archive', datetime.now(timezone.utc).date())

    # Performance settimanale — solo la domenica, alimenta il recap settimanale
    weekly_now = datetime.now(timezone.utc)
    if weekly_now.astimezone(ZoneInfo('Europe/Rome')).weekday() == 6:
        logger.info('📆 Domenica: confronto ultime sedute delle due settimane di calendario...')
        weekly = {}
        for key, sym in WEEKLY_SYMBOLS.items():
            item = get_yahoo_weekly(sym, now=weekly_now)
            weekly[key] = item
            logger.info(f"  Weekly {key}: {item['value']} ({item['change']}); "
                        f"{item.get('session_start')} → {item.get('session_end')}; "
                        f"{item.get('reason') or item.get('session_verification')}")
        results['weekly'] = weekly

        results['fred_week_ahead'] = get_fred_release_calendar()
        logger.info(f'📅 FRED week-ahead: {len(results["fred_week_ahead"])} release extra')

    # Macro calendar
    logger.info('📅 Fetching macro calendar...')
    results['macro_calendar'] = get_macro_calendar()
    results['macro_calendar_eu'] = get_macro_calendar_eu()
    from fed_calendar import fetch_minutes
    results['fed_minutes_calendar'] = fetch_minutes(datetime.now(ZoneInfo('Europe/Rome')).date())

    fed_range = get_fed_target_range()
    if fed_range:
        results['fed_target_range'] = fed_range
        logger.info(f'✅ Fed target range (DFEDTARL/U): {fed_range["value"]}')
    logger.info(f'🇪🇺 Macro EU: {len(results["macro_calendar_eu"])} indicatori')

    OUTPUT_PATH.parent.mkdir(parents=True, exist_ok=True)
    with open(OUTPUT_PATH, 'w', encoding='utf-8') as f:
        json.dump(results, f, ensure_ascii=False, indent=2)
    logger.info(f'✅ Dati mercato salvati: {OUTPUT_PATH}')
    return results

if __name__ == '__main__':
    run()

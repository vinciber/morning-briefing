"""Regression fixtures for the 27 Dec 2026 Sunday recap; no network calls."""
from datetime import date, datetime, time, timezone
from pathlib import Path
import sys
from zoneinfo import ZoneInfo
from unittest.mock import Mock, patch

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'src'))
from market_fetcher import get_yahoo_weekly, _weekly_quote
from site_generator import build_market_strip

SUNDAY = datetime(2026, 12, 27, 6, 45, tzinfo=timezone.utc)


def chart(symbol, rows, zone='America/New_York', latest=None):
    """Yahoo-style daily bar timestamps in exchange time, not UTC date."""
    tz = ZoneInfo(zone)
    stamp = lambda day: int(datetime.combine(date.fromisoformat(day), time(9, 30), tzinfo=tz).timestamp())
    prices = [v for _, v in rows]
    meta = {'symbol': symbol, 'exchangeTimezoneName': zone}
    if latest:
        meta['regularMarketTime'] = stamp(latest)
    return {'meta': meta, 'timestamp': [stamp(d) for d, _ in rows],
            'indicators': {'quote': [{'close': prices}]}}


@pytest.mark.parametrize('symbol,previous,latest,expected', [
    ('^GSPC', 7301.33, 7430.93, '+1.78%'),
    ('^IXIC', 24888.18, 25187.15, '+1.20%'),
    ('^DJI', 49574.63, 50539.15, '+1.95%'),
])
def test_christmas_early_close_compares_previous_friday(symbol, previous, latest, expected):
    result = chart(symbol, [
        ('2026-12-17', previous * .98), ('2026-12-18', previous),
        ('2026-12-21', previous * 1.01), ('2026-12-24', latest),
        ('2026-12-25', None),
    ], latest='2026-12-24')
    response = Mock()
    response.json.return_value = {'chart': {'result': [result]}}
    with patch('market_fetcher.requests.get', return_value=response):
        got = get_yahoo_weekly(symbol, now=SUNDAY)
    assert got['change'] == expected
    assert (got['session_start'], got['session_end']) == ('2026-12-18', '2026-12-24')
    assert got['session_verification'] == 'nyse_calendar'
    assert got['previous_close'] == previous and got['last_close'] == latest
    response.raise_for_status.assert_called_once()


@pytest.mark.parametrize('symbol,zone,end,early,before,after,expected', [
    ('FTSEMIB.MI', 'Europe/Rome', '2026-12-23', 48261, 49774, 51193, '+2.85%'),
    ('^HSI', 'Asia/Hong_Kong', '2026-12-24', 21800, 22006.64, 22697.41, '+3.14%'),
    ('^N225', 'Asia/Tokyo', '2026-12-25', 60000, 60481, 60245.04, '-0.39%'),
])
def test_exchange_local_holiday_week(symbol, zone, end, early, before, after, expected):
    data = chart(symbol, [('2026-12-16', early), ('2026-12-18', before),
                          ('2026-12-21', before * 1.01), (end, after)],
                 zone=zone, latest=end)
    got = _weekly_quote(data, symbol, SUNDAY)
    assert got['status'] == 'available'
    assert got['session_start'] == '2026-12-18' and got['session_end'] == end
    assert got['source_timezone'] == zone and got['change'] == expected
    assert got['session_verification'] == 'source_observed_sessions'


def test_normal_week_friday_to_friday_and_flat_closing_prices():
    rows = [('2026-12-11', 100), ('2026-12-17', 100), ('2026-12-18', 100)]
    got = _weekly_quote(chart('^GSPC', rows), '^GSPC',
                        datetime(2026, 12, 20, 7, tzinfo=timezone.utc))
    assert got['status'] == 'available' and got['change'] == '+0.00%'
    assert (got['session_start'], got['session_end']) == ('2026-12-11', '2026-12-18')


def test_missing_expected_nyse_friday_does_not_fall_back_to_thursday():
    rows = [('2026-12-11', 100), ('2026-12-17', 110)]
    got = _weekly_quote(chart('^GSPC', rows), '^GSPC',
                        datetime(2026, 12, 20, 7, tzinfo=timezone.utc))
    assert got['status'] == 'unavailable'
    assert got['reason'] == 'expected_session_missing'
    assert got['change'] == 'N/A'


def test_missing_week_never_compares_to_older_observation():
    got = _weekly_quote(chart('FTSEMIB.MI', [('2026-12-11', 10), ('2026-12-23', 15)],
                              'Europe/Rome'), 'FTSEMIB.MI', SUNDAY)
    assert got['status'] == 'unavailable' and got['reason'] == 'missing_calendar_week'


def test_meta_says_more_recent_session_but_bar_is_missing():
    got = _weekly_quote(chart('FTSEMIB.MI', [('2026-12-18', 10), ('2026-12-22', 15)],
                              'Europe/Rome', latest='2026-12-23'), 'FTSEMIB.MI', SUNDAY)
    assert got['status'] == 'unavailable'
    assert got['reason'] == 'latest_source_session_mismatch'


def test_btc_seven_complete_days_not_partial_sunday():
    rows = [('2026-12-18', 100), ('2026-12-19', 110), ('2026-12-26', 121),
            ('2026-12-27', 200)]
    got = _weekly_quote(chart('BTC-USD', rows, 'UTC'), 'BTC-USD', SUNDAY)
    assert got['change'] == '+10.00%' and got['value'] == '$121.00'
    assert got['comparison_method'] == 'completed_utc_7d'
    assert (got['session_start'], got['session_end']) == ('2026-12-19', '2026-12-26')
    # No substitute older day.
    got = _weekly_quote(chart('BTC-USD', [rows[0], rows[2], rows[3]], 'UTC'), 'BTC-USD', SUNDAY)
    assert got['reason'] == 'missing_exact_utc_close'


def test_year_rollover_nyse_holiday():
    data = chart('^GSPC', [('2026-12-24', 100), ('2026-12-25', None),
                           ('2026-12-31', 105), ('2027-01-01', None)])
    got = _weekly_quote(data, '^GSPC', datetime(2027, 1, 3, 7, tzinfo=timezone.utc))
    assert got['change'] == '+5.00%'
    assert got['session_start'] == '2026-12-24' and got['session_end'] == '2026-12-31'


def test_unordered_and_conflicting_same_date_bars():
    rows = [('2026-12-24', 120), ('2026-12-18', 100), ('2026-12-21', 110)]
    assert _weekly_quote(chart('^GSPC', rows), '^GSPC', SUNDAY)['change'] == '+20.00%'
    got = _weekly_quote(chart('^GSPC', rows + [('2026-12-24', 119)]), '^GSPC', SUNDAY)
    assert got['reason'] == 'conflicting_daily_bars'


def test_market_strip_uses_weekly_level_and_does_not_backfill_daily_change():
    data = {'btcusd': {'value': '$200', 'change': '+66.00%'},
            'sp500': {'value': '7430.93', 'change': '+0.71%'},
            'weekly': {
                'btcusd': {'status': 'available', 'value': '$121.00', 'change': '+10.00%'},
                'sp500': {'status': 'unavailable', 'value': 'N/A', 'change': 'N/A'},
            }}
    cards = {i['label']: i for i in build_market_strip(data)}
    assert cards['BTC']['value'] == '$121.00' and cards['BTC']['change'] == '+10.00% sett.'
    assert cards['S&P 500']['change'] == 'n/d sett.'
    assert not cards['S&P 500']['positive'] and not cards['S&P 500']['negative']

def test_later_forward_filled_holiday_bar_rejected_if_meta_conflicts():
    got = _weekly_quote(chart('FTSEMIB.MI', [('2026-12-18', 10), ('2026-12-23', 15),
                                            ('2026-12-24', 15)],
                              'Europe/Rome', latest='2026-12-23'), 'FTSEMIB.MI', SUNDAY)
    assert got['reason'] == 'latest_source_session_mismatch'

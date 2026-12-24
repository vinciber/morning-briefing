from datetime import date, datetime
from zoneinfo import ZoneInfo

import pytest
import requests

from etf_flows import (FARSIDE_ALL_URL, FARSIDE_URL, expected_session, fetch_flow,
                       flow_card, flow_sentence, read_session)

BITBO = 'https://bitbo.io/treasuries/etf-flows/'

FUNDS = ('IBIT', 'FBTC', 'BITB', 'TBIT', 'EZBC', 'MSBT', 'GBTC', 'BTC')
# Historical fixtures (Farside, 22 and 23 December 2026).
ROWS = [('22 Dec 2026', '8.3', '(4.0)', '(45.0)', '(30.5)', '(13.3)', '7.2', '0.0', '0.0', '(77.3)'),
        ('23 Dec 2026', '58.7', '5.1', '3.3', '(13.3)', '0.0', '0.0', '(39.2)', '5.2', '19.8')]


def table(rows, total='Total', funds=FUNDS):
    head = ''.join(f'<th>{v}</th>' for v in ('Date', *funds, total))
    body = ''.join('<tr>' + ''.join(f'<td>{v}</td>' for v in row) + '</tr>' for row in rows)
    return f'<table><tr>{head}</tr>{body}</table>'


def rome(value):
    return datetime.fromisoformat(value).replace(tzinfo=ZoneInfo('Europe/Rome'))


MORNING = rome('2026-12-24T07:45')


def chain(pages):
    def fetch(url):
        page = pages.get(url, requests.HTTPError('403'))
        if isinstance(page, Exception):
            raise page
        return page
    return fetch


@pytest.mark.parametrize('now,session', [
    ('2026-12-23T07:45', '2026-12-22'), ('2026-12-24T07:45', '2026-12-23'),
    ('2026-12-24T21:30', '2026-12-24'),  # early close: 15:30 New York
    ('2026-12-26T07:45', '2026-12-24'),  # Christmas is not a session
    ('2026-12-28T07:45', '2026-12-24'), ('2026-11-27T07:45', '2026-11-25'),
    ('2026-03-20T22:30', '2026-03-19'),  # 17:30 New York: DST gap week
])
def test_expected_session_uses_new_york_holidays_and_early_close(now, session):
    assert expected_session(rome(now)) == date.fromisoformat(session)


def test_years_outside_the_calendar_are_not_guessed():
    assert expected_session(rome('2029-03-01T07:45')) is None
    assert fetch_flow(chain({}), rome('2029-03-01T07:45'))['status'] == 'unverified'


def test_farside_history_covers_an_unavailable_recent_page():
    result = fetch_flow(chain({FARSIDE_ALL_URL: table(ROWS)}), MORNING)
    assert result['source'] == FARSIDE_ALL_URL and result['net_flow_usd_m'] == 19.8
    assert result['status'] == 'verified_primary'
    assert result['fallbacks'] == [{'source': FARSIDE_URL, 'reason': 'HTTPError'}]


@pytest.mark.parametrize('row,reason', [
    (('23 Dec 2026', *['0.0'] * 8, '-0.0'), 'all_zero_placeholder'),
    (('23 Dec 2026', *['-'] * 8, '0.0'), 'incomplete_row'),
    (('23 Dec 2026', '58.7', *['0.0'] * 7, ''), 'incomplete_row'),
    (('23 Dec 2026', '58.7', *['0.0'] * 7, '19.8'), 'total_differs_from_funds'),
    (('23 Dec 2026', '58.7', '19.8'), 'column_count_mismatch'),
    (('22 Dec 2026', *['1.0'] * 8, '8.0'), 'session_missing'),
])
def test_invalid_rows_never_reach_output_in_either_language(row, reason):
    html = table([row])
    assert read_session(html, date(2026, 12, 23)) == (None, reason)
    result = fetch_flow(chain({FARSIDE_URL: html, FARSIDE_ALL_URL: html}), MORNING)
    assert result['status'] == 'unverified' and 'net_flow_usd_m' not in result
    for language in ('it', 'en'):
        assert flow_sentence(result, language, MORNING.date()) == ''
    assert flow_card(result, MORNING.date()) == {'value': 'N/A', 'change': 'Dato ETF non verificato'}


def test_blocked_farside_never_falls_back_to_bitbo():
    asked = []

    def fetch(url):
        asked.append(url)
        raise requests.HTTPError('403')

    result = fetch_flow(fetch, MORNING)
    assert asked == [FARSIDE_URL, FARSIDE_ALL_URL] and result['status'] == 'unverified'


def test_cached_reserve_values_are_rejected():
    cached = {'status': 'verified_reserve', 'source': BITBO, 'unit': 'USD million',
              'column': 'Totals', 'last_update': '2026-12-23', 'net_flow_usd_m': -325.4}
    for value in (cached, dict(cached, status='verified_primary')):
        assert flow_sentence(value, 'en', MORNING.date()) == ''
        assert flow_card(value, MORNING.date())['value'] == 'N/A'


def test_missing_total_column_conflicts_and_network_errors():
    assert read_session(table([ROWS[1]], 'IBIT2'), date(2026, 12, 23))[0] is None
    other = ('23 Dec 2026', '1.0', *['0.0'] * 7, '1.0')
    assert read_session(table([ROWS[1], other]), date(2026, 12, 23)) == (None, 'conflicting_rows')
    for error in (requests.Timeout(), requests.HTTPError('429')):
        assert fetch_flow(chain({url: error for url in (FARSIDE_URL, FARSIDE_ALL_URL)}),
                          MORNING)['status'] == 'unverified'

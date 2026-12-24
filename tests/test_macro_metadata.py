import sys
import types
from datetime import datetime, timezone
from unittest.mock import Mock

import market_fetcher


class Clock(datetime):
    @classmethod
    def now(cls, tz=None):
        return datetime(2026, 12, 24, 7, tzinfo=timezone.utc).astimezone(tz)


def test_quarterly_and_eurozone_releases_are_not_shown_as_upcoming(monkeypatch):
    urls = []

    def get(url, params=None, **kwargs):
        urls.append(url)
        if 'eurostat' in url:
            period = '2026-10' if 'une_rt_m' in url else '2026-Q3' if 'gdp' in url else '2026-11'
            value = 6.6 if 'une_rt_m' in url else 0.4 if 'gdp' in url else 3.7
            body = {'value': {'0': value},
                    'dimension': {'time': {'category': {'index': {period: 0}}}}}
        else:
            quarterly = params['series_id'] == 'A191RL1Q225SBEA'
            body = {'observations': [{'date': '2026-07-01' if quarterly else '2026-11-01', 'value': '4.3'},
                                     {'date': '2026-04-01', 'value': '2.0'}]}
        return Mock(status_code=200, json=lambda: body)

    monkeypatch.setattr(market_fetcher, 'datetime', Clock)
    monkeypatch.setattr(market_fetcher, 'FRED_API_KEY', 'synthetic', raising=False)
    monkeypatch.delenv('FRED_API_KEY', raising=False)
    monkeypatch.setattr(market_fetcher.requests, 'get', get)

    usa = market_fetcher.get_macro_calendar()
    assert usa['gdp']['status'] == 'released' and usa['gdp']['reference_period'] == '2026-Q3'
    assert usa['fed_funds']['next_release'] != '2026-12-16'

    eu = market_fetcher.get_macro_calendar_eu()
    assert eu['cpi_eu']['value'] == '3.7%' and eu['unemployment_eu']['value'] == '6.6%'
    assert any('prc_hicp_minr' in url and 'geo=EA&' in url for url in urls)
    assert any('une_rt_m?geo=EA21' in url for url in urls)


def test_policy_meetings_around_christmas(monkeypatch):
    groq = types.ModuleType('groq')
    groq.Groq = object
    sys.modules.setdefault('groq', groq)
    import summarizer
    monkeypatch.setattr(summarizer, 'datetime', Clock)
    assert summarizer._meeting_dates(summarizer.FED_MEETINGS_2026) == ('2026-12-09', '2027-01-27')
    assert summarizer._meeting_dates(summarizer.ECB_MEETINGS_2026) == ('2026-12-17', '2027-02-04')

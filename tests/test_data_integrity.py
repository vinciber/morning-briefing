from datetime import datetime, date, timezone
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'src'))
from etf_flows import latest_total, verified_flow, flow_sentence
from macro_time import reference_period, describe_indicator, policy_value, future_date
from voice_text import prepare_voice_text, voice_issues
from numeric_guard import translation_quantities_match


def table(rows, header=('Date', 'IBIT', 'Total')):
    return '<table><tr>' + ''.join(f'<th>{v}</th>' for v in header) + '</tr>' + ''.join(
        '<tr>' + ''.join(f'<td>{v}</td>' for v in row) + '</tr>' for row in rows) + '</table>'


def utc(day, hour=23):
    return datetime(2026, 12, day, hour, tzinfo=timezone.utc)


def test_total_not_fund_and_new_session():
    html = table([('17 Dec 2026', '(13.2)', '(13.2)'), ('18 Dec 2026', '12.6', '12.6')])
    first = latest_total(html, utc(17))
    assert first['net_flow_usd_m'] == -13.2
    latest = latest_total(html, utc(18))
    assert latest['net_flow_usd_m'] == 12.6
    assert latest['last_update'] == '2026-12-18'
    assert latest['source'] and latest['unit'] == 'USD million'
    assert latest_total(table([('18 Dec 2026', '12.6', '12.6')], ('Date', 'Total', 'IBIT')), utc(18))['net_flow_usd_m'] == 12.6
    # A single fund read as total does not add up.
    assert latest_total(table([('18 Dec 2026', '2.1', '10.5', '2.1')], ('Date', 'IBIT', 'FBTC', 'Total')), utc(18)) is None


def test_weekend_missing_stale_and_partial():
    html = table([('18 Dec 2026', '(13.2)', '(13.2)'), ('21 Dec 2026', '', '12.6')])
    assert latest_total(html, utc(20))['last_update'] == '2026-12-18'
    assert latest_total(html, utc(21)) is None  # never an older session as current
    assert latest_total(table([('18 Dec 2026', '3.8')], ('Date', 'IBIT')), utc(18)) is None
    assert verified_flow({'last_update': '2026-12-18', 'net_flow_usd_m': 3.8}, date(2026, 12, 21)) is None
    assert latest_total(table([('18 Dec 2026', '0', '0')]), utc(18)) is None  # placeholder
    offset = table([('18 Dec 2026', '5.0', '(5.0)', '0.0')], ('Date', 'IBIT', 'FBTC', 'Total'))
    assert latest_total(offset, utc(18))['net_flow_usd_m'] == 0  # confirmed zero


def test_macro_reference_release_and_effective_dates():
    today = date(2026, 12, 15)
    announcement = {'announcement_date': '2026-12-10', 'effective_date': '2026-12-20', 'value': '3.00%'}
    assert policy_value('2.75%', announcement, today) == '2.75%'
    assert policy_value('2.75%', announcement, date(2026, 12, 20)) == '3.00%'
    assert reference_period('2026-11-01') == '2026-11'
    description = describe_indicator({'reference_period': '2026-11', 'release_date': '2026-12-10',
                                      'next_release': '2026-11-10'}, today)
    assert '2026-11' in description and '2026-12-10' in description
    assert 'prossima' not in description
    assert future_date('2026-11-10', today) is None


def test_voice_text_it_en():
    it = prepare_voice_text('ETF: −13,2 milioni, −0,05%, BCE e CPI. $+12.6M', 'it')
    en = prepare_voice_text('ETF: −13.2 million, −0.05%, ECB and CPI. $+12.6M', 'en')
    assert 'meno 13 virgola 2' in it and 'meno 0 virgola 05 percento' in it
    assert 'minus 0 point 05 percent' in en and 'plus 12 point 6 million dollars' in en
    assert not voice_issues(it, 'it') and not voice_issues(en, 'en')
    assert voice_issues('ETF +2.5%', 'en')


def test_translation_amounts_and_periods():
    assert translation_quantities_match('−0,05% e 12,6 milioni di dollari', '-0.05% and 12.6 million dollars')
    assert not translation_quantities_match('−0,05%', '+0.05%')
    assert not translation_quantities_match('12,6 milioni di dollari', '12.6 billion dollars')


def test_market_periods_do_not_mix():
    from numeric_guard import script_market_issues
    market = {'sp500': {'change': '+1.2%', 'change_period': 'vs_previous_close'}, 'weekly': {'sp500': {'change': '-2.0%', 'change_period': 'weekly'}},
              'crypto': {'prices': {'BTC': {'change': '+3.0%', 'change_period': '24h'}}}}
    assert not script_market_issues('S&P 500 weekly -2.0%. Bitcoin 24 hours +3.0%.', market)
    assert script_market_issues('S&P 500 weekly +1.2%.', market) == ['sp500:weekly']
    assert script_market_issues('Bitcoin 24 hours -3.0%.', market) == ['BTC:24h']


def test_flow_sentence_preserves_date_and_units():
    flow = latest_total(table([('18 Dec 2026', '(13.2)', '(13.2)')]), utc(18))
    assert '2026-12-18' in flow_sentence(flow, 'it', date(2026, 12, 21))
    assert '-13.2 million dollars' in flow_sentence(flow, 'en', date(2026, 12, 21))
    assert flow_sentence(flow, 'en', date(2026, 12, 28)) == ''



def test_announced_rate_card_and_date_not_publication():
    import types
    groq = types.ModuleType('groq')
    groq.Groq = object
    sys.modules.setdefault('groq', groq)
    import summarizer
    md = {}
    summarizer._set_policy_rate_cards(
        md, ecb_deposit='2.75%', ecb_refi='3.00%', fed_rate_range='4%',
        ecb_last='2026-12-10', ecb_next=None, fed_last=None, fed_next=None,
        source_dfr={'announcement': {'announcement_date': '2020-12-10',
                                     'effective_date': '2099-12-20', 'value': '3.00%'}})
    card = md['macro_calendar_eu']['ecb_rate']
    assert card['value'] == '2.75%'
    assert 'release_date' not in card
    assert 'decorrenza annunciata 2099-12-20' in describe_indicator(card, date(2026, 12, 15))


def test_farside_multiline_header_and_placeholder():
    html = '''<table>
    <tr><td></td><td><img alt="fund"></td><td><img alt="fund"></td><td>Total</td></tr>
    <tr><td></td><td>IBIT</td><td>FBTC</td><td></td></tr>
    <tr><td>18 Dec 2026</td><td>3.8</td><td>(17.0)</td><td>(13.2)</td></tr>
    <tr><td>21 Dec 2026</td><td>-</td><td>-</td><td>0.0</td></tr>
    </table>'''
    result = latest_total(html, utc(18))
    assert result['last_update'] == '2026-12-18'
    assert result['net_flow_usd_m'] == -13.2


def test_bitbo_fallback_provenance():
    from etf_flows import BITBO_URL
    html = table([('Dec 18, 2026', '(13.2)', '(13.2)')], ('Date', 'IBIT', 'Totals'))
    flow = latest_total(html, utc(20), BITBO_URL)
    assert flow['source'] == BITBO_URL and flow['column'] == 'Totals'
    assert verified_flow(flow, date(2026, 12, 21))
    assert 'Bitbo' in flow_sentence(flow, 'en', date(2026, 12, 21))
    assert not verified_flow(dict(flow, column='IBIT'), date(2026, 12, 21))

def test_market_sentence_identity_direction_and_missing_data():
    from numeric_guard import clean_market_sentences, script_market_issues
    market = {'sp500': {'change': '-1.2%', 'change_period': 'vs_previous_close'},
              'nasdaq': {'change': '+1.2%', 'change_period': 'vs_previous_close'},
              'weekly': {'sp500': {'change': '+2.0%', 'change_period': 'weekly'}}}
    assert not script_market_issues('S&P 500 daily down 1.2%.', market)
    assert not script_market_issues('S&P 500 settimanale +2,0%.', market)
    assert script_market_issues('S&P 500 daily +1.2%.', market)
    assert script_market_issues('Nasdaq daily down 1.2%.', market)
    assert script_market_issues('S&P 500 weekly -1.2%.', market)
    assert script_market_issues('S&P 500 and Nasdaq daily +1.2%.', market)
    assert script_market_issues('S&P 500 +1.2%.', market)
    assert script_market_issues('Bitcoin 24 hours +3%.', market)
    assert clean_market_sentences('S&P 500 +1.2%. Markets open.', market) == 'Markets open.'
    assert translation_quantities_match('S&P 500 seduta precedente -1,2%.', 'S&P 500 daily -1.2%.')


def test_retired_models_removed_from_briefing_chains():
    import types
    groq = types.ModuleType('groq')
    groq.Groq = object
    sys.modules.setdefault('groq', groq)
    import summarizer
    assert summarizer.MODEL_ANALYSIS == ('openai/gpt-oss-120b',)
    assert summarizer.MODEL_ARTICLES == ('openai/gpt-oss-120b',)


def test_bilingual_json_uses_feed_period_and_sign():
    from numeric_guard import clean_briefing_market_fields
    market = {'sp500': {'change': '-1.2%', 'change_period': 'vs_previous_close'}}
    briefing = {'sentiment': {'reason_it': 'S&P 500 daily -1,2%.',
                              'reason_en': 'S&P 500 daily +1.2%.'},
                'market_impact_summary': {'it': 'S&P 500 weekly -1,2%.',
                                          'en': 'S&P 500 daily -1.2%.'}}
    result = clean_briefing_market_fields(briefing, market)
    assert not result['sentiment']['reason_it']
    assert not result['sentiment']['reason_en']
    assert not result['market_impact_summary']['it']
    assert not result['market_impact_summary']['en']

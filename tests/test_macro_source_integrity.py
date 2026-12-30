from datetime import date, datetime, timezone
from unittest.mock import Mock
import pytest

from macro_time import monthly_yoy
from macro_claim_guard import clean_macro_surprises, clean_macro_fields
from fed_calendar import parse_minutes, fetch_minutes, known_events
from editorial_policy import append_agenda, upcoming_events
from chapter_translation import check_chapter, translate_chapters
import market_fetcher


def obs(*entries):
    return [{'date': d, 'value': str(v)} for d, v in entries]


def test_real_cpi_october_hole_not_thirteen_month_comparison():
    rows = obs(('2026-11-01',337.196),('2026-10-01',337.476),
               ('2025-11-01',325.063),('2025-10-01','.'),('2025-09-01',324.245))
    actual, previous = monthly_yoy(rows, '2026-11-01')
    assert round(actual, 1) == 3.7 and previous is None
    assert round((337.476/324.245-1)*100,1) == 4.1  # former bug replay


@pytest.mark.parametrize('bad', ['.', 'NaN', 'inf', '0', '-1'])
def test_bad_base_never_index_or_zero(bad):
    assert monthly_yoy(obs(('2026-11-01',100),('2025-11-01',bad)), '2026-11-01') == (None,None)


def test_missing_current_base_does_not_replace_with_previous():
    assert monthly_yoy(obs(('2026-11-01',100),('2026-10-01',99),
                           ('2025-10-01',95)), '2026-11-01')[0] is None


def test_unsorted_exact_previous_and_year_rollover():
    rows = obs(('2025-12-01',100),('2025-01-01',98),
               ('2026-01-01',105),('2024-12-01',98))
    actual, prev = monthly_yoy(rows, '2026-01-01')
    assert actual == pytest.approx((105/98-1)*100)
    assert prev == pytest.approx((100/98-1)*100)


def test_conflicting_duplicates_are_unverified():
    rows=obs(('2026-11-01',100),('2025-11-01',95),('2025-11-01',96))
    assert monthly_yoy(rows,'2026-11-01')[0] is None


@pytest.mark.parametrize('text', [
    "L'inflazione USA è sotto le attese (CPI 3,7% vs 4,1% atteso).",
    'US inflation is below expectations (CPI 3.7% vs 4.1% forecast).',
    'CPI is in line with market expectations.',
    'Il CPI è in linea con le attese.',
    'PCE sopra le previsioni.',
    'The unemployment reading beat forecasts.',
    'Inflation was 3.7%, as expected.',
    'CPI 3.7% versus 4.1% expected.',
])
def test_unverified_surprise_not_published(text):
    assert clean_macro_surprises(text) == ''


@pytest.mark.parametrize('text', ['CPI 3.7%.','Inflation expectations remain elevated.',
                                'Il CPI precedente non è disponibile.', 'Il CPI è al 3,7%.'])
def test_verified_fact_or_forecast_context_is_not_a_surprise(text):
    assert clean_macro_surprises(text) == text


def test_split_statement_surprise_removed():
    assert clean_macro_surprises('CPI was 3.7%. Below expectations.') == 'CPI was 3.7%.'


def test_written_bilingual_claim_removed_even_if_only_one_language_guesses():
    fields = {'sentiment': {'reason_it':'Il dato CPI è sotto le attese. Mercati deboli.',
                           'reason_en':'CPI was 3.7%. Markets were weak.'}}
    assert clean_macro_fields(fields)['sentiment'] == {
        'reason_it':'Mercati deboli.','reason_en':'Markets were weak.'}


def test_translation_can_never_add_consensus_claim():
    src={'id':'macro','title':'Macro ed Economia','text':'Il CPI è al 3,7%.'}
    en={'id':'macro','title':'Macroeconomics','text':'CPI was 3.7%, below forecast.'}
    assert check_chapter(src,[en],{})[1] == 'macro_surprise'


def test_mixed_yield_periods_rejected_and_daily_value_not_published(monkeypatch):
    def stooq(symbol):
        market_fetcher.SESSION_DATES.pop(symbol, None)
        return 'N/A','N/A'
    monkeypatch.setattr(market_fetcher,'get_stooq',stooq)
    monkeypatch.setattr(market_fetcher,'FRED_API_KEY','fake')
    def fake_get(_url,params,timeout):
        row = {'date':'2026-10-01','value':'4.67973'} if 'ITM' in params['series_id'] else {'date':'2026-11-01','value':'3.2955'}
        return Mock(json=lambda: {'observations':[row]})
    monkeypatch.setattr(market_fetcher.requests,'get',fake_get)
    btp = market_fetcher._yield_card('10YITY.B','IRLTLT01ITM156N',date(2026,12,30))
    bund = market_fetcher._yield_card('10YDEY.B','IRLTLT01DEM156N',date(2026,12,30))
    assert btp['value']==bund['value']=='N/A'
    assert btp['historical_monthly']['reference_period']=='2026-10'
    assert bund['historical_monthly']['reference_period']=='2026-11'
    assert market_fetcher.bond_spread(btp,bund)['value']=='N/A'


def daily(value, day='2026-12-29', frequency='daily', source='Stooq'):
    return {'status':'available','value':value,'session_date':day,'source':source,'frequency':frequency}


def test_same_session_daily_spread():
    assert market_fetcher.bond_spread(daily('4.35%'),daily('3.28%'))['value']=='107 bp'


@pytest.mark.parametrize('other',[daily('3.28%','2026-12-28'), daily('3.28%',frequency='monthly'),
                                   daily('3.28%',source='FRED'), daily('nan%')])
def test_incompatible_spread_rejected(other):
    assert market_fetcher.bond_spread(daily('4.35%'),other)['value']=='N/A'


def test_stale_yield_not_written_as_daily(monkeypatch):
    def fake(symbol):
        market_fetcher.SESSION_DATES[symbol]='2026-10-01'
        return '4.68', '+0.1%'
    monkeypatch.setattr(market_fetcher,'get_stooq',fake)
    monkeypatch.setattr(market_fetcher,'FRED_API_KEY','')
    assert market_fetcher._yield_card('10YITY.B','IRLTLT01ITM156N',date(2026,12,30))['value']=='N/A'


def fixture(month='December 2026', day='30', clock='2:00 p.m.',label='FOMC Minutes'):
    return f"""<div id="article" class="cal-nojs clearfix">
    <div class="row-title"><h4>{month}</h4></div>
    <div class="panel-body"><div class="row">
      <div class="col-xs-2"><p>{clock}</p></div><div class="col-xs-7"><p>{label}</p><p>Meeting of December 8-9</p></div>
      <div class="col-xs-3"><p>{day}</p></div></div></div></div>"""


def test_calendar_exact_official_date_and_dst():
    rows = parse_minutes(fixture(),date(2026,12,1))
    e = known_events({'fed_minutes_calendar':{'events':rows}},date(2026,12,30))
    assert e[0][0]==date(2026,12,30) and '20:00' in e[0][1][0]
    assert not known_events({'fed_minutes_calendar':{'events':rows}},date(2026,12,31))


@pytest.mark.parametrize('changes', [dict(month='January 2027'),dict(day='30-31'),dict(clock='???')])
def test_ambiguous_calendar_never_guess(changes):
    assert parse_minutes(fixture(**changes),date(2026,12,1)) is None


def test_calendar_no_confusion_press_conference():
    assert parse_minutes(fixture(label='FOMC Press Conference'),date(2026,12,1))==[]


def test_bounded_month_wrap_and_failure_fallback():
    calls=[]
    def f(url):
        calls.append(url)
        raise ValueError('offline')
    card=fetch_minutes(date(2026,12,30),fetch=f)
    assert len(calls)==2
    assert card['events'][0]['status']=='previously_verified'
    assert card['coverage']=={'2026-12':'unavailable','2027-01':'unavailable'}


def test_agenda_upcoming_minutes_added_with_local_time_and_no_false_empty_claim():
    d=date(2026,12,30)
    it=[{'id':'macro','title':'Macro ed Economia','text':'Nessun dato macro rilevante in uscita oggi.'}]
    en=[{'id':'macro','title':'Macroeconomics','text':'No relevant macro data is coming out today.'}]
    outit,outen,added=append_agenda(it,en,{},d)
    assert added
    assert 'verbali della Fed alle 20:00' in outit[0]['text']
    assert 'Federal Reserve minutes at 20:00' in outen[0]['text']
    assert 'Nessun dato' not in outit[0]['text'] and 'No relevant' not in outen[0]['text']
    assert any('verbali' in labels[0] for _,labels in upcoming_events({},d))

def test_official_nsa_series_and_absent_previous_from_real_public_fred_fixture(monkeypatch):
    class Clock(datetime):
        @classmethod
        def now(cls, tz=None):
            return datetime(2026,12,30,7,tzinfo=timezone.utc).astimezone(tz)
    captured=[]
    rows = {
        'CPIAUCNS': obs(('2026-11-01',336.040),('2026-10-01',337.511),
                          ('2025-11-01',324.122),('2025-10-01','.'),('2025-09-01',324.800)),
        'CPILFENS': obs(('2026-11-01',339.968),('2026-10-01',339.921),
                          ('2025-11-01',330.425),('2025-10-01','.'),('2025-09-01',330.804)),
    }
    def get(_url,params,timeout):
        series = params['series_id']; captured.append(series)
        return Mock(json=lambda: {'observations': rows.get(series,[])})
    monkeypatch.setattr(market_fetcher,'datetime',Clock)
    monkeypatch.setattr(market_fetcher,'FRED_API_KEY','fake')
    monkeypatch.setattr(market_fetcher.requests,'get',get)
    calendar = market_fetcher.get_macro_calendar()
    assert calendar['cpi']['value']=='3.7%' and calendar['core_cpi']['value']=='2.9%'
    assert calendar['cpi']['previous']==calendar['core_cpi']['previous']=='N/A'
    assert calendar['cpi']['source_series']=='CPIAUCNS'
    assert 'CPIAUCSL' not in captured and 'CPILFESL' not in captured


def test_wrong_today_minutes_time_replaced_by_official_event():
    d=date(2026,12,30)
    it=[{'id':'macro','title':'Macro ed Economia','text':'I verbali della Fed usciranno domani alle 19:00.'}]
    en=[{'id':'macro','title':'Macroeconomics','text':'The Fed minutes are due tomorrow at 19:00.'}]
    a,b,added=append_agenda(it,en,{},d)
    assert added and '19:00' not in a[0]['text'] and 'tomorrow' not in b[0]['text']
    assert '20:00' in a[0]['text'] and '20:00' in b[0]['text']


def test_stooq_today_not_daily_close(monkeypatch):
    def fake(symbol):
        market_fetcher.SESSION_DATES[symbol]='2026-12-30'
        return '4.35', '+0.1%'
    monkeypatch.setattr(market_fetcher,'get_stooq',fake)
    monkeypatch.setattr(market_fetcher,'FRED_API_KEY','')
    assert market_fetcher._yield_card('10YITY.B','IRLTLT01ITM156N',date(2026,12,30))['value']=='N/A'

def test_translation_recovery_drops_invented_cross_sentence_comparison_symmetrically():
    src=[{'id':'macro','title':'Macro ed Economia','text':'Il CPI è al 3,7%. Mercati cauti.'}]
    def call(_):
        return {'audio_chapters_en':[{'id':'macro','title':'Macroeconomics','text':'CPI was 3.7%. Below expectations.'}]}
    result=translate_chapters(call,src,{})
    assert result[0]['text']=='CPI was 3.7%.'
    assert src[0]['text']=='Il CPI è al 3,7%.'

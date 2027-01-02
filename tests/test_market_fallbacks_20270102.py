from datetime import date, datetime, timezone
from decimal import Decimal
import json
from pathlib import Path
from copy import deepcopy
from types import SimpleNamespace
import pytest
import requests

import market_fetcher as mf
import market_fallbacks as fb
from numeric_guard import clean_market_sentences, script_market_issues
from spoken_markets import final_market_issues

DAY = date(2027, 1, 2)
MISSING = {'value': 'N/A', 'change': 'N/A', 'change_period': 'vs_previous_close'}
MARKET = {'gold': dict(MISSING), 'oil_brent': dict(MISSING)}
ECB = ('KEY,FREQ,CURRENCY,CURRENCY_DENOM,EXR_TYPE,EXR_SUFFIX,TIME_PERIOD,OBS_VALUE,OBS_STATUS,UNIT_MULT\n'
       'EXR.D.USD.EUR.SP00.A,D,USD,EUR,SP00,A,2026-12-30,1.0597,A,0\n'
       'EXR.D.USD.EUR.SP00.A,D,USD,EUR,SP00,A,2026-12-31,1.0585,A,0\n')
TREASURY = 'Date,1 Mo,10 Yr,30 Yr\n12/31/2026,4.37,5.21,5.59\n12/30/2026,4.33,5.06,5.47\n'
EIA = ('<html><title>Europe Brent Spot Price FOB (Dollars per Barrel)</title><table>'
       '<tr><td>2026 Dec-21 to Dec-25</td><td>92.01</td><td>93.05</td><td>90.23</td><td>90.11</td><td></td></tr>'
       '<tr><td>2026 Dec-28 to Jan- 1</td><td></td><td>88.09</td><td></td><td></td><td></td></tr></table></html>')

@pytest.mark.parametrize('bad', [
    'Oro a quattrocentoventi e trenta, stabile.',
    'Petrolio a cinquecento e venti e trenta, in calo dell’0,3%.',
    'Gold at 420.30, unchanged.',
    'Oil at 520.30, down 0.3%.',
    'Il greggio a 520,30.',
    'Petrolio a cinquecentoventi.',
    'Gold at four hundred twenty.',
    'Gold: 420.30.',
    'Brent quota 520,30.',
    'Oro vale 420 dollari.',
    'Gold is unchanged.',
    'Il Brent è stabile.',
    'Cala il petrolio.',
    'Crude oil dropped 0.3% versus the previous close.',
    'WTI rises 0.3% versus the previous close.',
    'Brent and WTI rise 0.3% versus the previous close.',
    'L’oro sale dello 0,3% rispetto alla chiusura precedente.',
    'The euro-dollar is at 1.99.',
    'Nasdaq at 23000.',
    'Bitcoin is at $12345.',
])
def test_made_up_prices_and_moves_are_removed_in_both_languages(bad):
    assert script_market_issues(bad, MARKET)
    assert final_market_issues(bad, MARKET)
    assert not clean_market_sentences(bad, MARKET)


@pytest.mark.parametrize('text', [
    'Le banche centrali discutono le riserve auree.',
    'Gold is a potential safe haven.',
    'L’oro potrebbe salire in caso di incertezza.',
    'Gold might climb if uncertainty persists.',
    'Gold gains 0.5% versus the previous close.',
    'Brent falls 0.3% versus the previous close.',
])
def test_useful_market_context_and_valid_percentage_survive(text):
    m = {'gold': {'change': '+0.50%', 'change_period': 'vs_previous_close'},
         'oil_brent': {'change': '-0.30%', 'change_period': 'vs_previous_close'}}
    assert not script_market_issues(text, m)


def test_real_source_formats_and_holiday_blanks():
    assert fb.parse_eia(EIA, DAY) == (date(2026,12,29), Decimal('88.09'))
    assert fb.parse_ecb(ECB, DAY) == (date(2026,12,31), Decimal('1.0585'))
    assert fb.parse_treasury(TREASURY, DAY) == (date(2026,12,31), Decimal('5.21'))


@pytest.mark.parametrize('parser,invalid',[
    (fb.parse_eia, EIA.replace('Europe Brent Spot Price FOB','WTI Crude Oil')),
    (fb.parse_eia, EIA.replace('2026 Dec-28 to Jan- 1','2026 Dec-28 to Jan- 2').replace('90.11','')),
    (fb.parse_ecb, ECB.replace('EXR.D.USD.EUR.SP00.A','EXR.D.EUR.USD.SP00.A')),
    (fb.parse_ecb, ECB.replace(',USD,EUR,',',EUR,USD,')),
    (fb.parse_ecb, ECB.replace(',A,0',',P,0')),
    (fb.parse_treasury, TREASURY.replace('5.21','NaN').replace('5.06','')),
])
def test_wrong_instrument_invalid_and_missing_observations(parser,invalid):
    result = parser(invalid, DAY)
    if parser is fb.parse_eia and 'Jan- 2' in invalid:
        assert result is None or result[0] < date(2026,12,28)
    else:
        assert result is None


@pytest.mark.parametrize('value',['NaN','inf','0','-1','1,2.3','1.2,3','42 dollars','N/A','1e3'])
def test_bad_value_formats(value):
    assert fb.value_decimal(value) is None


def write_archive(root, edition, key='gold', source='Yahoo Finance', symbol='GC=F', session='2026-12-30', value='$3580.40/oz'):
    root.mkdir(exist_ok=True)
    (root/(edition+'.json')).write_text(json.dumps({'date':edition,'market_data_raw':{
        key:{'source':source,'source_symbol':symbol,'session_date':session,'value':value,
             'change':'+0.45%','change_period':'vs_previous_close'}}}))


def test_archive_is_not_current_and_no_recursive_copies(tmp_path):
    write_archive(tmp_path,'2026-12-30')
    write_archive(tmp_path,'2027-01-01',source='EIA',value='420')
    row = fb.archived_observation(tmp_path,'gold','GC=F',DAY)
    assert row['value']=='3580.40' and row['session_date']=='2026-12-30'
    assert row['change']=='N/A' and row['kind']=='archive'
    assert fb.archived_observation(tmp_path,'gold','GC=F',date(2027,1,20)) is None
    assert fb.archived_observation(tmp_path,'gold','BZ=F',DAY) is None


def test_fallback_flow_preserves_raw_canonical_rows_and_guards_audio(tmp_path,monkeypatch):
    write_archive(tmp_path,'2026-12-30')
    ref = {'kind':'reference','status':'context_only','source':'EIA','source_series':'RBRTE',
           'measure':'brent_spot_usd_bbl','session_date':'2026-12-29','value':'88.09','change':'N/A'}
    calls=[]
    def lookup(key,today):
        calls.append(key)
        return ref if key=='oil_brent' else None
    monkeypatch.setattr(fb,'get_reference',lookup)
    m=deepcopy(MARKET)
    m['us_10y']={'value':'5.20%','change':'+2.85%','session_date':'2026-12-31'}
    m['market_fallbacks']=fb.collect_fallbacks(m,{'gold':'GC=F','oil_brent':'BZ=F','us_10y':'^TNX'},tmp_path,DAY)
    assert calls==['oil_brent']
    assert m['gold']==MISSING and m['oil_brent']==MISSING
    assert len(fb.fallback_sentences(m,'it'))==len(fb.fallback_sentences(m,'en'))==2
    for lang in ('it','en'):
        script=' '.join(fb.fallback_sentences(m,lang))
        assert not final_market_issues(script,m,lang)
        assert final_market_issues(script.replace('3580','420'),m,lang)
        assert final_market_issues(script.replace('spot','futures'),m,lang)
        assert final_market_issues(script.replace('2026','2027'),m,lang)
    assert '29 dicembre 2026' in ' '.join(fb.fallback_sentences(m,'it'))
    assert 'Brent spot' in ' '.join(fb.fallback_sentences(m,'en'))
    assert not fb.fallback_sentences({'gold':MISSING,'market_fallbacks':{'gold':{
        'as_of':DAY.isoformat(),'archive':{**m['market_fallbacks']['gold']['archive'],'session_date':'2026-12-01'}}}},'it')


def test_no_source_available_means_omission(tmp_path,monkeypatch):
    monkeypatch.setattr(fb,'get_reference',lambda *a:None)
    m=deepcopy(MARKET)
    m['market_fallbacks']=fb.collect_fallbacks(m,{'gold':'GC=F','oil_brent':'BZ=F'},tmp_path,DAY)
    assert all(r['status']=='unavailable' for r in m['market_fallbacks'].values())
    assert fb.fallback_sentences(m,'en')==[]


def test_new_year_treasury_404_retries_previous_year(monkeypatch):
    calls=[]
    def get(url,**kw):
        calls.append(url)
        if '/2027/' in url:
            raise requests.HTTPError('not available')
        return SimpleNamespace(text=TREASURY,content=TREASURY.encode(),raise_for_status=lambda:None)
    monkeypatch.setattr(fb.requests,'get',get)
    assert fb.get_reference('us_10y',DAY)['value']=='5.21'
    assert len(calls)==2 and '/2026/' in calls[-1]


def test_yahoo_primary_failed_retries_secondary_same_instrument(monkeypatch):
    calls=[]
    def get(url,**kw):
        calls.append(url)
        if 'query1.' in url:
            raise requests.HTTPError('missing')
        bars=[int(datetime(2026,12,d,12,tzinfo=timezone.utc).timestamp()) for d in (30,31)]
        payload={'chart':{'result':[{'meta':{'symbol':'GC=F','gmtoffset':0},
                   'timestamp':bars,'indicators':{'quote':[{'close':[3533.6,3596.7]}]}}]}}
        return SimpleNamespace(json=lambda:payload,raise_for_status=lambda:None)
    monkeypatch.setattr(mf.requests,'get',get)
    price,chg=mf.get_yahoo_finance('GC=F')
    assert price=='3596.70' and chg=='+1.79%' and mf.SESSION_DATES['GC=F']=='2026-12-31'
    assert len(calls)==2 and 'query2.' in calls[-1]


def test_yahoo_wrong_symbol_is_not_fallback(monkeypatch):
    payload={'chart':{'result':[{'meta':{'symbol':'CL=F'},'indicators':{'quote':[{'close':[85,90]}]}}]}}
    monkeypatch.setattr(mf.requests,'get',lambda *a,**k:SimpleNamespace(json=lambda:payload,raise_for_status=lambda:None))
    assert mf.get_yahoo_finance('BZ=F')==('N/A','N/A')

def test_jan2_market_and_model_replay_end_to_end(monkeypatch,tmp_path):
    import summarizer
    class Clock(datetime):
        @classmethod
        def now(cls,tz=None):
            d=datetime(2027,1,2,6,46,tzinfo=timezone.utc)
            return d.astimezone(tz) if tz else d.replace(tzinfo=None)
    monkeypatch.setattr(summarizer,'datetime',Clock)
    monkeypatch.setattr(summarizer,'briefing_date',lambda:DAY.isoformat())
    monkeypatch.setattr(summarizer,'Groq',lambda **_:object())
    monkeypatch.setattr(summarizer,'GROQ_API_KEYS',[('SYNTHETIC','not-a-key')])
    monkeypatch.setattr(summarizer,'GEMINI_API_KEYS',[])
    monkeypatch.setattr(summarizer,'ROOT',tmp_path)
    monkeypatch.setattr(summarizer,'record_failure',lambda error:pytest.fail(error))
    for k in ('INPUT_PATH','MARKET_DATA_PATH','HISTORY_PATH','OUTPUT_PATH'):
        monkeypatch.setattr(summarizer,k,tmp_path/(k+'.json'))
    summarizer.INPUT_PATH.write_text(json.dumps([{'title':'Synthetic financial article','snippet':'Market holiday.',
        'source':'Synthetic','category':'mercati','relevance_score':1}]))
    def daily(v,c):
        return {'value':v,'change':c,'change_period':'vs_previous_close','session_date':'2026-12-31','source':'Yahoo Finance'}
    m={**deepcopy(MARKET),'sp500':daily('7000','-0.8%'),'nikkei':daily('40000','-0.5%'),
       'us_10y':daily('5.20%','+2.85%'),
       'crypto':{'prices':{'BTC':{'value':'47000','change':'-4.94%','change_period':'24h'}},'fear_greed':{'value':'12','class':'Extreme Fear'}},
       'btc_etf_data':{'status':'unverified','fallbacks':[]}}
    write_archive(tmp_path/'archive','2026-12-30')
    ref={'kind':'reference','status':'context_only','source':'EIA','source_series':'RBRTE','measure':'brent_spot_usd_bbl',
         'session_date':'2026-12-29','value':'88.09','change':'N/A'}
    monkeypatch.setattr(fb,'get_reference',lambda key,today:ref if key=='oil_brent' else None)
    m['market_fallbacks']=fb.collect_fallbacks(m,{'gold':'GC=F','oil_brent':'BZ=F'},tmp_path/'archive',DAY)
    summarizer.MARKET_DATA_PATH.write_text(json.dumps(m))
    def model(*args,purpose,**kw):
        if purpose=='analysis':
            out={'sentiment':{'label':'risk_off','reason_it':'Oro a quattrocentoventi e trenta, stabile.','reason_en':'Gold at 420.30, unchanged.'},
                 'market_impact_summary':{'it':'Petrolio a 520,30.','en':'Oil at 520.30.'}}
        elif purpose=='article_impacts':out={'article_impacts':[]}
        elif purpose.startswith('audio_it_finance'):
            out={'apertura':'Buongiorno.','chiusure':'Oro a quattrocentoventi e trenta, stabile. Petrolio a cinquecento e venti e trenta, in calo dell’0,3%.',
                 'macro':'Dati in aggiornamento.'}
        elif purpose=='audio_it_crypto':out={'crypto':'Passiamo ora alle criptovalute.'}
        elif purpose=='audio_it_close':out={'close':'Grazie.'}
        else:
            source=json.loads(kw['messages'][1]['content'].split(':\n\n',1)[1].split('\n\nREQUISITO')[0])
            en={'intro':'Good morning.','chiusure':'Gold at 420.30, unchanged. Oil at 520.30, down 0.3%.',
                'macro':'Data being updated.','crypto':'Now to cryptocurrency.','close':'Thank you.'}
            out={'audio_chapters_en':[dict(c,text=en[c['id']]) for c in source]}
        return SimpleNamespace(choices=[SimpleNamespace(message=SimpleNamespace(content=json.dumps(out)))])
    monkeypatch.setattr(summarizer,'complete_with_morning_fallback',model)
    result=summarizer.run()
    assert result is not None
    assert result['market_data_raw']['gold']['value']=='N/A' and result['market_data_raw']['oil_brent']['value']=='N/A'
    for lang in ('it','en'):
        script=result['audio_script_'+lang]
        assert '420' not in script and '520' not in script
        assert 'quattrocentoventi' not in script and 'cinquecento e venti' not in script
        assert '3580' in script and 'Brent spot' in script
        assert not final_market_issues(script,m,lang)
        assert '3580' in result['market_impact_summary'][lang]

@pytest.mark.parametrize('bad', [
    'Spot gold gains 0.5% versus the previous close.',
    'Oro spot sale dello 0,5% rispetto alla chiusura precedente.',
    'Brent spot falls 0.3% versus the previous close.',
    'XAU/USD gains 0.5% versus the previous close.',
    'Bullion at four hundred twenty.',
])
def test_spot_is_not_a_futures_quote(bad):
    m={'gold':{'change':'+0.5%','change_period':'vs_previous_close'},
       'oil_brent':{'change':'-0.3%','change_period':'vs_previous_close'}}
    assert script_market_issues(bad,m)


def test_same_provider_weekly_retry_preserves_week_boundary(monkeypatch):
    calls=[]
    def get(url,**kwargs):
        calls.append(url)
        if 'query1.' in url:
            raise requests.HTTPError('no rows')
        bars=[int(datetime(2026,12,d,12,tzinfo=timezone.utc).timestamp()) for d in (24,31)]
        payload={'chart':{'result':[{'meta':{'symbol':'GC=F','exchangeTimezoneName':'America/New_York'},
                   'timestamp':bars,'indicators':{'quote':[{'close':[3500,3596.7]}]}}]}}
        return SimpleNamespace(json=lambda:payload,raise_for_status=lambda:None)
    monkeypatch.setattr(mf.requests,'get',get)
    item=mf.get_yahoo_weekly('GC=F',datetime(2027,1,3,7,tzinfo=timezone.utc))
    assert item['status']=='available' and item['change_period']=='weekly'
    assert item['session_start']=='2026-12-24' and item['session_end']=='2026-12-31'
    assert len(calls)==2

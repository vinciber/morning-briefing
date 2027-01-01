from datetime import date
from copy import deepcopy
import json
from pathlib import Path
import pytest

from numeric_guard import (script_market_issues, clean_market_sentences,
                           market_subject_parity, label_market_periods)
from market_direction import (written_snapshot, ground_written_overview,
                              rolling_link_issue, clean_rolling_links)
from spoken_markets import render_groups, final_market_issues

DAY = date(2027, 1, 1)
def row(change, day='2026-12-31', **kw):
    return {'change':change, 'session_date':day, 'change_period':'vs_previous_close', **kw}

MARKET = {'sp500':row('-0.90%'), 'vix':row('+5.17%'),
          'us_10y':row('+2.85%'), 'dxy':row('+0.41%'),
          'eur_usd':row('-0.43%', '2027-01-01'),
          'crypto':{'prices':{'BTC':{'change':'-3.49%','change_period':'24h'}}}}
@pytest.mark.parametrize('bad', [
    'L’USD/EUR è in calo dello 0,43%.',
    'USD/EUR is down 0.43%.',
    'USD / EUR falls 0.43% versus the previous close.',
    'Il dollaro-euro perde lo 0,43% rispetto alla chiusura precedente.',
    'USD-EUR is up 0.43% versus the previous close.',
    'USDEUR down 0.43%.',
    'Il dollaro contro l’euro è in calo.',
    'The dollar against the euro is down.',
    'Il cambio EUR/USD perde lo 0,43% e USD/EUR cala dello 0,43%, rispetto alla chiusura precedente.',
])
def test_unqualified_inverse_refused(bad):
    assert script_market_issues(bad, MARKET)
    assert not clean_market_sentences(bad, MARKET)
    assert not clean_market_sentences(label_market_periods(bad, MARKET), MARKET)

@pytest.mark.parametrize('it,en', [
    ('EUR/USD perde lo 0,43% rispetto alla chiusura precedente.',
     'USD/EUR falls 0.43% versus the previous close.'),
    ('USD/EUR sale dello 0,43% rispetto alla chiusura precedente.',
     'EUR/USD rises 0.43% versus the previous close.'),
])
def test_translation_orientation_distinct(it,en):
    assert not market_subject_parity(it,en)

def test_canonical_pair_stays_and_forex_is_quote():
    it='Il cambio EUR/USD perde lo 0,43% rispetto alla chiusura precedente.'
    assert not script_market_issues(it, MARKET)
    a,b=render_groups(('sp500','us_10y','eur_usd'),MARKET,'vs_previous_close')
    assert 'Nella quotazione del 1 gennaio' in a
    assert 'In the quote on January 1' in b
    assert 'USD/EUR' not in a+b
    assert not final_market_issues(a, MARKET, 'it')
    assert not final_market_issues(b, MARKET, 'en')
    assert final_market_issues(a.replace('quotazione del 1 gennaio','quotazione del 2 gennaio'), MARKET, 'it')
    assert final_market_issues(b.replace('falls 0.43%', 'rises 0.43%'), MARKET, 'en')

@pytest.mark.parametrize('change,expected',[('+2.85%','+2,85%'),('-2.85%','-2,85%'),('0%','0%')])
def test_written_market_direction_is_source_bound(change,expected):
    m=deepcopy(MARKET);m['us_10y']['change']=change
    b={'sentiment':{'label':'risk_off','score':2,'reason_it':'Compressione dei tassi.',
                    'reason_en':'Rate compression.'},
       'market_impact_summary':{'it':'Tassi in discesa.', 'en':'Rates fell.'}}
    ground_written_overview(b,m,DAY)
    text=b['market_impact_summary']['it']
    assert expected+' relativo' in text
    assert '31 dicembre 2026' in text and 'quotazione del 1 gennaio 2027' in text
    assert 'compressione' not in str(b).lower()
    assert b['sentiment']['label']=='risk_off' and b['sentiment']['score']==2

@pytest.mark.parametrize('bad',[{},row('N/A'),row('+2.85%','2027-01-02'),
                               row('+2.85%','2026-12-10'),row('+2.85%',status='unavailable'),
                               row('2,85 bp')])
def test_no_summary_from_unqualified_row(bad):
    assert 'Treasury' not in ' '.join(written_snapshot({'us_10y':bad},DAY))

def test_weekly_summary_never_uses_daily_direction():
    w={'change':'-1.5%','change_period':'weekly','session_start':'2026-12-24','session_end':'2026-12-31','status':'available'}
    a,b=written_snapshot(dict(MARKET,weekly={'us_10y':w}),date(2027,1,3),sunday=True)
    assert '-1,5%' in a and '-1.5%' in b and '+2,85%' not in a
    assert '24 dicembre' in a and '31 dicembre' in a

@pytest.mark.parametrize('bad', [
    'Bitcoin scende del 3,5% nelle ultime 24 ore, dopo che i verbali della Fed hanno indicato ulteriori rialzi.',
    'Bitcoin is down 3.5% in the last 24 hours, after Fed minutes hinted at further rate hikes.',
    'Ethereum loses 2.7% in 24 hours due to renewed inflation fears.',
    'Solana cede il 2% nelle 24 ore a causa di un evento.',
])
def test_rolling_return_event_link_removed(bad):
    assert rolling_link_issue(bad)
    assert clean_rolling_links(bad)==''

@pytest.mark.parametrize('good',[
    'Bitcoin perde il 3,5% nelle ultime 24 ore.',
    'Bitcoin is down 3.5% in the last 24 hours.',
    'Il 30 dicembre, Bitcoin Magazine riportava un rally dopo la pubblicazione dei verbali.',
    'On December 30, Bitcoin Magazine reported a rally following the release.',
])
def test_rolling_returns_and_dated_articles_are_distinct(good):
    assert not rolling_link_issue(good)
    assert clean_rolling_links(good)==good

def test_observed_edition_replay():
    # Minimal captured public-edition excerpts, not a fresh provider request.
    original_it='Il cambio EUR/USD perde lo 0,43%. L’USD/EUR è in calo dello 0,43%.'
    original_en='EUR/USD falls 0.43%. USD/EUR is down 0.43%.'
    for inp,lang in [(original_it,'it'),(original_en,'en')]:
        result=clean_market_sentences(label_market_periods(inp,MARKET,lang),MARKET)
        assert 'EUR/USD' in result and 'USD/EUR' not in result
    summary=written_snapshot(MARKET,DAY)
    assert '+2,85% relativo' in summary[0] and '+2.85% relative' in summary[1]


def test_mocked_pipeline_rebuilds_rolling_figure_and_removes_inverse(monkeypatch,tmp_path):
    import summarizer
    from datetime import datetime, timezone
    from types import SimpleNamespace
    class Clock(datetime):
        @classmethod
        def now(cls,tz=None):
            d=datetime(2027,1,1,6,46,tzinfo=timezone.utc)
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
    article={'title':'Fed minutes indicate further tightening','snippet':'Fed officials discuss more rate increases in December.',
             'url':'https://example.invalid/markets','source':'Example','category':'macro_economia',
             'date':'2026-12-30T19:00:00Z','relevance_score':1}
    summarizer.INPUT_PATH.write_text(json.dumps([article]))
    data=deepcopy(MARKET)
    data['nikkei']=row('+0.50%','2026-12-30')
    data['crypto']['fear_greed']={'value':'19','class':'Extreme Fear'}
    summarizer.MARKET_DATA_PATH.write_text(json.dumps(data))
    def model(*args,purpose,**kw):
        if purpose=='analysis':
            out={'sentiment':{'label':'risk_off','score':2,'reason_it':'Compressione dei tassi.',
                              'reason_en':'Rate compression.'},
                 'market_impact_summary':{'it':'I tassi scendono.', 'en':'Yields fall.'}}
        elif purpose=='article_impacts':out={'article_impacts':[]}
        elif purpose.startswith('audio_it_finance'):
            out={'apertura':'Buongiorno.','asia':'Seduta asiatica.',
                 'occidente':'Il cambio EUR/USD perde lo 0,43%. L’USD/EUR è in calo dello 0,43%.',
                 'macro':'Dati macro.'}
        elif purpose=='audio_it_crypto':
            out={'crypto':'Passiamo ora alle criptovalute. Bitcoin scende del 3,5% nelle ultime 24 ore, dopo che i verbali della Fed hanno indicato ulteriori rialzi.'}
        elif purpose=='audio_it_close':out={'close':'Grazie.'}
        else:
            source=json.loads(kw['messages'][1]['content'].split(':\n\n',1)[1].split('\n\nREQUISITO')[0])
            en={'intro':'Good morning.','asia':'Asian session.',
                'occidente':'EUR/USD falls 0.43% versus the previous close.',
                'crypto':'Now to cryptocurrencies.','close':'Thank you.','macro':'Macro data.'}
            out={'audio_chapters_en':[dict(c,text=en[c['id']]) for c in source]}
        return SimpleNamespace(choices=[SimpleNamespace(message=SimpleNamespace(content=json.dumps(out)))])
    monkeypatch.setattr(summarizer,'complete_with_morning_fallback',model)
    result=summarizer.run()
    assert result is not None
    for lang in ('it','en'):
        script=result['audio_script_'+lang]
        assert 'EUR/USD' in script and 'USD/EUR' not in script
        assert 'Bitcoin' in script
        assert not any(rolling_link_issue(s) for s in __import__('text_normalize').split_sentences(script))
    assert '+2,85% relativo' in result['market_impact_summary']['it']
    assert '+2.85% relative' in result['market_impact_summary']['en']
    assert 'compressione' not in result['sentiment']['reason_it'].lower()
    assert result['editorial_quality']['written_market_rendering']=='deterministic_dated_rows'

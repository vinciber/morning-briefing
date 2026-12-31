"""31 December live regression, source-bound semantics and safe recovery."""
from copy import deepcopy
from datetime import date, datetime, timezone
from types import SimpleNamespace
import json
import pytest

from editorial_semantics import (semantic_issue, clean_generated, clean_pair, clean_written,
    clean_article_modalities, finalize_chapters, render_macro)
from numeric_guard import script_market_issues
from spoken_markets import compact_verified_groups, final_market_issues
from voice_text import prepare_voice_text

DAY=date(2026,12,31)
def card(value,series,period='2026-11',**kw):
    return {'value':value,'source_series':series,'reference_period':period,'status':'released',**kw}
MACRO={
    'macro_calendar':{
        'unemployment':card('4.0%','UNRATE'),
        'gdp':card('4.3%','A191RL1Q225SBEA','2026-Q3'),
        'cpi':card('3.7%','CPIAUCNS'),
        'core_cpi':card('2.9%','CPILFENS'),
        'pce_core':card('3.4%','PCEPILFE'),
        'fed_funds':{'status':'released','value':'4.00% - 4.25%','observed_on':'2026-12-30'},
    },
    'macro_calendar_eu':{
        'gdp_eu':card('0.4%','namq_10_gdp','2026-Q3',region='EU'),
        'ecb_rate':{'status':'released','value':'2.75%','observed_on':'2026-12-30','region':'EU'},
    }
}
def chapter(k,t): return {'id':k,'title':k,'text':t}
BAD_IT='In Italia, il tasso di disoccupazione è al 4,0%. Il PIL QoQ USA è al 4,3% e il PIL QoQ Eurozona al 0,4%.'
BAD_EN='In Italy, the unemployment rate is 4.0%. US QoQ GDP is 4.3% and Eurozone QoQ GDP is 0.4%.'
ATTACK_SOURCE={'title':'Houthis Claim Attacks on Saudi Energy Facilities as Tanker Is Hit','snippet':'The group claimed attacks on Saudi energy infrastructure. Responsibility was not independently confirmed.'}

@pytest.mark.parametrize('bad', [
    'In Italia la disoccupazione è al 4,0%.',
    'In Germany the unemployment rate is 4.0 percent.',
    'Il PIL USA è salito del 4,3% sul trimestre.',
    'US GDP rose 4.3% month on month.',
    'Il CPI della Cina è al 3,7%.',
    'Eurozone core CPI stands at 2.9%.',
    'US payrolls fell 6K.',
    'La disoccupazione USA è al 4,0% di dicembre.',
    'Il PCE Core USA è al 3,4%.',
    'The ECB deposit rate is 4.25%.',
    'Rendimento del 10Y calato di 0,16 punti base.',
    'The 10Y yield slipped 0.16 bps.',
    'Il Treasury è salito di 2 punti percentuali.',
])
def test_unbound_numeric_claims_rejected(bad):
    assert semantic_issue(bad)

@pytest.mark.parametrize('ok',[
    'I mercati restano cauti.',
    'La Fed discute ulteriori rialzi dei tassi.',
    'S&P 500 perde lo 0,84% nella seduta del 30 dicembre.',
    'L’inflazione rimane superiore al target.',
    'Il rendimento del Treasury a dieci anni scende dello 0,16% in termini relativi.',
    'Il prossimo anno potrebbe essere difficile secondo Project Syndicate.',
])
def test_qualitative_or_other_guarded_claim_survives(ok):
    assert semantic_issue(ok) is None

def test_actual_macro_country_and_unit_are_deterministic_in_both_languages():
    it,en=render_macro(MACRO,DAY)
    assert 'disoccupazione negli Stati Uniti era al 4%' in it
    assert 'US unemployment was 4%' in en
    assert 'Italia' not in it and 'Italy' not in en
    assert '4,3% a ritmo annualizzato (circa 1,1% sul trimestre)' in it
    assert '4.3% at an annualized rate (about 1.1% quarter on quarter)' in en
    assert '0,4% sul trimestre precedente' in it
    assert '0.4% from the preceding quarter' in en
    assert 'novembre 2026' in it and 'November 2026' in en

@pytest.mark.parametrize('key,changes',[
    ('unemployment',{'source_series':'IT_UNRATE'}),
    ('unemployment',{'region':'Italy'}),
    ('unemployment',{'reference_period':'2027-01'}),
    ('unemployment',{'reference_period':'2026-01'}),
    ('unemployment',{'status':'unverified'}),
    ('unemployment',{'value':'NaN%'}),
    ('unemployment',{'value':'4,0% (stima)'}),
])
def test_invalid_provenance_never_spoken(key,changes):
    md=deepcopy(MACRO);md['macro_calendar'][key].update(changes)
    it,en=render_macro(md,DAY)
    assert 'disoccupazione negli Stati Uniti' not in it and 'US unemployment' not in en

def test_future_and_undated_policy_rate_not_promoted():
    md=deepcopy(MACRO)
    md['macro_calendar']['fed_funds'].pop('observed_on')
    md['macro_calendar_eu']['ecb_rate']['observed_on']='2027-01-01'
    it,en=render_macro(md,DAY)
    assert 'tassi Fed:' not in it and 'Fed target range' not in en
    assert 'Tasso sui depositi BCE:' not in it and 'ECB deposit rate' not in en

@pytest.mark.parametrize('sentence',[
    'I gruppi Houthi hanno attaccato le infrastrutture saudite.',
    'Houthi attacks on Saudi energy infrastructure increase risk.',
    'OilPrice riporta che gli Houthi hanno colpito le infrastrutture.',
])
def test_claim_not_promoted_to_fact(sentence):
    assert semantic_issue(sentence,[ATTACK_SOURCE])=='unbound_attack_modality'

@pytest.mark.parametrize('sentence',[
    'Gli Houthi rivendicano attacchi contro le infrastrutture saudite.',
    'Houthi groups claimed attacks on Saudi energy infrastructure.',
    'Gli Houthi hanno dichiarato attacchi alle infrastrutture saudite.',
])
def test_explicit_claim_kept(sentence):
    assert semantic_issue(sentence,[ATTACK_SOURCE]) is None

def test_article_fallback_preserves_original_title_and_removes_unverified_impact():
    a=dict(ATTACK_SOURCE,
           title_it='Gli Houthi hanno attaccato le strutture energetiche.',
           title_en='Houthis attacked energy facilities.',
           summary_it='Gli attacchi sono avvenuti e hanno mosso i mercati.',
           summary_en='The attacks happened and moved markets.',
           market_impact={'direction':'bearish','magnitude':'high','assets_affected':['oil']})
    clean_article_modalities([a])
    assert a['title_it']==a['title_en']==a['title']
    assert a['summary_it']==a['summary_en']==''
    assert a['market_impact']['direction']=='mixed'
    assert a['snippet']==ATTACK_SOURCE['snippet']

def test_article_wrong_country_discards_generated_macro_translation():
    a={'title':'US unemployment rate at 4.0% in November','snippet':'US unemployment stood at 4.0% in November.',
       'title_it':'Disoccupazione italiana al 4,0%.','title_en':'Italy unemployment at 4.0%.',
       'summary_it':BAD_IT,'summary_en':BAD_EN}
    clean_article_modalities([a])
    assert a['title_it']==a['title_en']==a['title']
    assert a['summary_it']==a['summary_en']==''

def test_parity_and_written_fields():
    assert clean_pair(BAD_IT+' Mercati cauti.',BAD_EN+' Markets cautious.')==('Mercati cauti.','Markets cautious.')
    assert clean_pair(BAD_IT,'Markets cautious.')==('','')
    b={'sentiment':{'reason_it':BAD_IT,'reason_en':BAD_EN},
       'market_impact_summary':{'it':'TLT perde 0,35% e il rendimento del 10Y cala 0,16 punti base.',
                                'en':'TLT lost 0.35% and the 10Y yield fell 0.16 bps.'}}
    clean_written(b,[])
    assert not any(b['sentiment'].values()) and not any(b['market_impact_summary'].values())

def test_20261231_macro_and_voice_recovery():
    it,en=finalize_chapters(
        [chapter('macro',BAD_IT),chapter('close','Oggi monitoriamo le richieste settimanali di sussidi di disoccupazione. Grazie.')],
        [chapter('macro',BAD_EN),chapter('close','Today we monitor US weekly initial jobless claims. Thank you.')],
        MACRO,DAY,[ATTACK_SOURCE],jobless_today=True)
    assert [c['id'] for c in it]==[c['id'] for c in en]==['macro','close']
    assert 'In Italia' not in it[0]['text'] and 'In Italy' not in en[0]['text']
    assert it[0]['text'].count('sussidi di disoccupazione')==1
    assert it[1]['text']=='Grazie.' and en[1]['text']=='Thank you.'
    assert 'annualizzato' in it[0]['text'] and 'annualized' in en[0]['text']
    assert 'QoQ' not in it[0]['text'] and 'QoQ' not in en[0]['text']

def test_yield_aliases_cannot_bypass_feed_guard():
    assert script_market_issues('Il rendimento del 10Y è calato di 0,16 punti base.',{})
    assert script_market_issues('The 10Y yield slipped 0.16 bps.',{})

def test_compact_exact_session_without_mixing_periods():
    def row(change,day):return {'change':change,'session_date':day,'change_period':'vs_previous_close'}
    data={'sp500':row('-0.84%','2026-12-30'),'vix':row('+8.17%','2026-12-30'),'dxy':row('+0.03%','2026-12-31')}
    it=[chapter('occidente','S&P 500 perde lo 0,84% rispetto alla chiusura precedente. Il VIX sale dell’8,17% rispetto alla chiusura precedente. DXY sale dello 0,03% rispetto alla chiusura precedente.')]
    en=[chapter('occidente','S&P 500 falls 0.84% versus the previous close. VIX rises 8.17% versus the previous close. DXY rises 0.03% versus the previous close.')]
    a,b=compact_verified_groups(it,en,data)
    assert a[0]['text'].count('chiusura precedente')==2
    assert b[0]['text'].count('previous close')==2
    assert '30 dicembre' in a[0]['text'] and '31 dicembre' in a[0]['text']
    assert not final_market_issues(a[0]['text'],data,'it')
    assert not final_market_issues(b[0]['text'],data,'en')

def test_refuso_and_voice_acronyms():
    from audio_chapters import sanitize_audio_text
    assert 'impianto di GNL' in sanitize_audio_text('La piantola LNG ha rallentato.', 'it')
    assert 'prodotto interno lordo' in prepare_voice_text('Il PIL USA è al 4,3%.','it')
    assert 'gas naturale liquefatto' in prepare_voice_text('GNL','it')

def test_full_20261231_end_to_end_mocked_without_inference(monkeypatch,tmp_path):
    import summarizer
    class Clock(datetime):
        @classmethod
        def now(cls,tz=None):
            d=datetime(2026,12,31,6,46,tzinfo=timezone.utc)
            return d.astimezone(tz) if tz else d.replace(tzinfo=None)
    monkeypatch.setattr(summarizer,'datetime',Clock)
    monkeypatch.setattr(summarizer,'briefing_date',lambda:'2026-12-31')
    monkeypatch.setattr(summarizer,'Groq',lambda **_:object())
    monkeypatch.setattr(summarizer,'GROQ_API_KEYS',[('SYNTHETIC','not-a-key')])
    monkeypatch.setattr(summarizer,'GEMINI_API_KEYS',[])
    monkeypatch.setattr(summarizer,'ROOT',tmp_path)
    monkeypatch.setattr(summarizer,'record_failure',lambda error:pytest.fail(error))
    for k in ('INPUT_PATH','MARKET_DATA_PATH','HISTORY_PATH','OUTPUT_PATH'):
        monkeypatch.setattr(summarizer,k,tmp_path/(k+'.json'))
    a={**ATTACK_SOURCE,'url':'https://example.invalid/article','source':'OilPrice','category':'energia',
       'date':'2026-12-30T10:45:00Z','relevance_score':1}
    summarizer.INPUT_PATH.write_text(json.dumps([a]))
    def daily(c,d='2026-12-30'):return {'change':c,'change_period':'vs_previous_close','session_date':d}
    data=deepcopy(MACRO)
    data.update(nikkei=daily('+0.50%'),sp500=daily('-0.84%'),vix=daily('+8.17%'),
                us_10y=daily('-0.16%'),crypto={'prices':{'BTC':{'change':'+5.23%','change_period':'24h'}},
                'fear_greed':{'value':'19','class':'Extreme Fear'}},btc_etf_data={'status':'unverified','fallbacks':[]})
    summarizer.MARKET_DATA_PATH.write_text(json.dumps(data))
    def model(*args,purpose,**kw):
        if purpose=='analysis':
            out={'sentiment':{'label':'risk_off','reason_it':BAD_IT,'reason_en':BAD_EN},
                 'market_impact_summary':{'it':'Il rendimento del 10Y è calato 0,16 punti base.',
                                          'en':'The 10Y yield fell 0.16 bps.'}}
        elif purpose=='article_impacts':
            out={'article_impacts':[{'id':1,'title_it':'Houthi attaccano strutture energetiche','title_en':'Houthis attack energy sites',
                    'summary_it':'Gli Houthi hanno attaccato le strutture energetiche.',
                    'summary_en':'Houthis attacked energy infrastructure.'}]}
        elif purpose.startswith('audio_it_finance'):
            out={'apertura':'Buongiorno.','asia':'Seduta asiatica.','occidente':'Mercati cauti.',
                 'macro':BAD_IT,'geopolitica':'Gli Houthi hanno attaccato le strutture energetiche.'}
        elif purpose=='audio_it_crypto':out={'crypto':'Passiamo ora alle criptovalute.'}
        elif purpose=='audio_it_close':out={'close':'Grazie.'}
        else:
            source=json.loads(kw['messages'][1]['content'].split(':\n\n',1)[1].split('\n\nREQUISITO')[0])
            en={'intro':'Good morning.','asia':'Asian session.','occidente':'Markets cautious.',
                'crypto':'Now to cryptocurrency.','close':'Thank you.','macro':BAD_EN,'geopolitica':'Houthis attacked energy sites.'}
            out={'audio_chapters_en':[dict(c,text=en[c['id']]) for c in source]}
        return SimpleNamespace(choices=[SimpleNamespace(message=SimpleNamespace(content=json.dumps(out)))])
    monkeypatch.setattr(summarizer,'complete_with_morning_fallback',model)
    result=summarizer.run()
    assert result is not None
    assert 'In Italia' not in result['audio_script_it'] and 'In Italy' not in result['audio_script_en']
    assert 'disoccupazione negli Stati Uniti era al 4%' in result['audio_script_it']
    assert '4,3% a ritmo annualizzato' in result['audio_script_it']
    assert '4.3% at an annualized rate' in result['audio_script_en']
    assert '0,16 punti base' not in str(result.get('market_impact_summary'))
    assert '0.16 bps' not in str(result.get('market_impact_summary'))
    assert 'hanno attaccato' not in result['audio_script_it']
    assert result['articles'][0]['title_it']==a['title']
    assert result['market_data_raw']['macro_calendar']['unemployment']['value']=='4.0%'
    assert result['editorial_quality']['macro_rendering']=='deterministic_source_cards'


def test_crypto_context_recovered_only_from_qualified_source_and_not_duplicated():
    from editorial_news import restore_source_context
    from editorial_policy import select_stories
    row={'title':'Bitcoin rebounds as market reassesses encryption risk',
         'snippet':'The rally follows an improved mood as investors assess proposed security upgrades.',
         'date':'2026-12-30T22:32:39Z','url':'https://example.invalid/crypto',
         'source':'Bitcoin Magazine','category':'crypto','relevance_score':1,
         'summary_it':'Il mercato valuta il recupero e le proposte di miglioramento crittografico.',
         'summary_en':'The market is evaluating the recovery and proposed cryptographic security upgrades.',
         'source_evidence':'The rally follows an improved mood as investors assess proposed security upgrades.'}
    candidates=select_stories([row],datetime(2026,12,31,6,46,tzinfo=timezone.utc),crypto=True)
    a=[chapter('crypto','Passiamo alle criptovalute.'),chapter('close','Grazie.')]
    b=[chapter('crypto','Now to cryptocurrencies.'),chapter('close','Thank you.')]
    it,en,used=restore_source_context(a,b,candidates,[row],{},target='crypto')
    assert used==['Bitcoin Magazine']
    assert 'Bitcoin Magazine' in it[0]['text'] and 'Bitcoin Magazine' in en[0]['text']
    assert '30 dicembre' in it[0]['text'] and 'December 30' in en[0]['text']
    assert it[1]==a[1] and en[1]==b[1]
    assert restore_source_context(it,en,candidates,[row],{},target='crypto')[2]==[]
    for bad in (dict(row,date=''),dict(row,source_evidence='not in source'),dict(row,summary_en='The price jumped 800 percent.')):
        c=select_stories([bad],datetime(2026,12,31,6,46,tzinfo=timezone.utc),crypto=True)
        assert not restore_source_context(a,b,c,[bad],{},target='crypto')[2]

def test_public_article_freshness_explicit_context_and_unverified_date():
    from editorial_policy import annotate_article_freshness
    now=datetime(2026,12,31,6,46,tzinfo=timezone.utc)
    items=[{'date':'2026-12-30T14:00:00Z','url':'https://example.invalid/article'},
           {'date':'','url':'https://example.invalid/article2'},
           {'date':'2026-12-01T14:00:00Z','url':'https://example.invalid/article3'},
           {'date':'2026-12-30T14:00:00Z','url':'https://example.invalid/events/a'},
           {'date':'2027-01-03T14:00:00Z','url':'https://example.invalid/article4'},
           {'date':'2026-12-30T14:00:00Z','date_status':'unverified','url':'https://example.invalid/article5'}]
    annotate_article_freshness(items,now)
    assert [a['editorial_freshness'] for a in items]==['recent','unverified','historical','context','unverified','unverified']

def test_m2_exact_yoy_missing_base_never_substitute_older_row(monkeypatch):
    import market_fetcher as mf
    class Clock(datetime):
        @classmethod
        def now(cls,tz=None):
            d=datetime(2026,12,31,6,46,tzinfo=timezone.utc)
            return d.astimezone(tz) if tz else d.replace(tzinfo=None)
    monkeypatch.setattr(mf,'datetime',Clock)
    monkeypatch.setattr(mf,'FRED_API_KEY','fake')
    class Response:
        def raise_for_status(self):pass
        def json(self):
            return {'observations':[{'date':'2026-11-01','value':'23600'},
                {'date':'2025-11-01','value':'.'},{'date':'2025-10-01','value':'22000'}]}
    monkeypatch.setattr(mf.requests,'get',lambda *a,**k:Response())
    row=mf.get_monthly_m2_series('M2SL')
    assert row['reference_period']=='2026-11'
    assert row['yoy_pct'] is None
    c=mf.get_global_m2_card()
    assert c['value']=='$23.6T' and c['change']=='N/A'
    assert c['global_proxy_status']=='unverified' and c['value_scope']=='US M2, not global aggregate'

@pytest.mark.parametrize('bad_month,bad_rate', [('2026-10',-1),('2026-11',None)])
def test_m2_proxy_missing_or_incompatible_region_not_counted_as_contraction(monkeypatch,bad_month,bad_rate):
    import market_fetcher as mf
    def read(key):
        bad=key=='MYAGM2CNM189N'
        return {'source_series':key,'reference_period':bad_month if bad else '2026-11',
                'value':23600,'yoy_pct':bad_rate if bad else 6.2}
    monkeypatch.setattr(mf,'get_monthly_m2_series',read)
    c=mf.get_global_m2_card()
    assert c['global_proxy_status']=='unverified'
    assert c['change']=='US YoY: +6.2%'
    assert c['value_scope']=='US M2, not global aggregate'

def test_m2_proxy_four_comparable_regions_not_global_balance(monkeypatch):
    import market_fetcher as mf
    def read(key):
        return {'source_series':key,'value':23600,'reference_period':'2026-11',
                'yoy_pct':-1 if key=='MYAGM2CNM189N' else 6.2}
    monkeypatch.setattr(mf,'get_monthly_m2_series',read)
    c=mf.get_global_m2_card()
    assert c['global_proxy_status']=='available' and c['global_proxy_positive_regions']==3
    assert c['value']=='$23.6T' and '3/4' in c['change']

def test_tts_exact_pronunciation_acronyms():
    assert prepare_voice_text('QoQ','en')=='quarter on quarter'
    assert prepare_voice_text('LNG','it')=='gas naturale liquefatto'

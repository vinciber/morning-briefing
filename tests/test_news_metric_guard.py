"""Synthetic adversarial scenarios and exact regression from 2026-12-29.
All tests are offline; no network, publishing, audio generation or model calls.
"""
from datetime import date
import json
from types import SimpleNamespace
import pytest
from news_metric_guard import trade_claim, trade_issue, clean_trade_text, trade_parity, guard_trade_articles
from chapter_translation import check_chapter, translate_chapters
from editorial_news import safe_summary_pair

FT = {'source':'Financial Times (Global Economy)', 'url':'https://www.ft.com/content/d1900b3b-a396-4892-883f-167e61ee9f54',
      'title':'Rising Chinese import prices threaten Europe’s cheap goods dividend',
      'snippet':'Eurozone goods import prices from China have risen at an annual rate of about 10 per cent for four consecutive months',
      'date':'2026-12-28T05:00:02Z','relevance_score':9,'category':'macro_economia'}
BAD_IT='Secondo il Financial Times, le importazioni europee da Cina sono aumentate del 10 % annuo per quattro mesi consecutivi.'
BAD_EN='According to the Financial Times, European imports from China have risen 10% annual for four consecutive months.'
GOOD_IT='Secondo il Financial Times, i prezzi delle importazioni dell’Eurozona dalla Cina sono aumentati di circa il 10% su base annua per 4 mesi consecutivi.'
GOOD_EN='According to the Financial Times, Eurozone import prices from China have risen about 10% year on year for four consecutive months.'

@pytest.mark.parametrize('bad',[BAD_IT,BAD_EN,
    GOOD_IT.replace('prezzi','volumi'),GOOD_EN.replace('prices','volumes'),GOOD_EN.replace('prices','values'),
    GOOD_EN.replace('import prices','export prices'),GOOD_EN.replace('Eurozone','EU'),GOOD_EN.replace('Eurozone','Europe'),
    GOOD_EN.replace('Eurozone','Japan'),GOOD_EN.replace('China','India'),GOOD_EN.replace('from China','from India'),
    GOOD_EN.replace('risen','fallen'),GOOD_EN.replace('10%','-10%'),GOOD_EN.replace('10%','11%'),
    GOOD_EN.replace('10%','10 percentage points'),GOOD_EN.replace('10%','10 basis points'),
    GOOD_EN.replace('year on year','month on month'),GOOD_EN.replace('year on year','cumulatively'),
    GOOD_EN.replace('year on year',''),GOOD_EN.replace('four consecutive months','three consecutive months'),
    GOOD_EN.replace('four consecutive months','four months'),GOOD_EN.replace('four consecutive months','four consecutive weeks'),
    GOOD_EN.replace('about ','').replace('10%','10%'),GOOD_EN.replace('have risen','could rise'),
    GOOD_EN.replace('have risen','have not risen'),GOOD_EN.replace('10%','between 5 and 10%'),
    GOOD_EN.replace('10%','ten per cent'),GOOD_EN.replace('10%','10% and 20%'),
    GOOD_EN.replace('Financial Times','Reuters'),GOOD_EN.replace('Eurozone import prices from China','Chinese import prices from the Eurozone')])
def test_unsupported_trade_claim_refused_even_with_same_number(bad):
    assert trade_issue(bad,[FT]), bad

@pytest.mark.parametrize('good',[GOOD_IT,GOOD_EN,FT['snippet'],
    GOOD_EN.replace('10%','10 per cent').replace('four','4'),
    GOOD_IT.replace('10%','10,0 per cento').replace('4 mesi','quattro mesi'),
    GOOD_EN.replace('year on year','year-over-year')])
def test_evidenced_equivalent_prose_retained(good):
    assert not trade_issue(good,[FT]), good

@pytest.mark.parametrize('source,it,en',[
    ('US import volumes from China fell 3% month on month','I volumi delle importazioni degli Stati Uniti dalla Cina sono diminuiti del 3% su base mensile.','US import volumes from China fell 3% month on month.'),
    ('Japan export values to Canada rose 7.5% quarter on quarter','Il valore delle esportazioni del Giappone verso il Canada è aumentato del 7,5% su base trimestrale.','Japan export values to Canada rose 7.5% quarter on quarter.'),
    ('India import prices from China rose 2 percentage points year on year','I prezzi delle importazioni dell’India dalla Cina sono aumentati di 2 punti percentuali su base annua.','India import prices from China rose 2 percentage points year on year.'),
    ('UK import prices from China remained unchanged at 0% month on month','I prezzi delle importazioni del Regno Unito dalla Cina sono invariati a 0% su base mensile.','UK import prices from China remained unchanged at 0% month on month.'),
])
def test_alternative_correct_metrics(source,it,en):
    article=dict(FT,snippet=source,title='Trade data')
    assert not trade_issue(it,[article]) and not trade_issue(en,[article])
    assert trade_parity(it,en)


def test_exact_29_december_recovery_and_both_languages():
    repaired,n=clean_trade_text(BAD_IT,[FT],recover=True)
    assert n==1 and repaired==GOOD_IT
    assert not trade_issue(repaired,[FT]) and trade_parity(repaired,GOOD_EN)
    assert clean_trade_text(repaired,[FT],recover=True)==(repaired,0)


def test_no_repair_if_wrong_source_period_or_changed_number():
    for bad in (BAD_IT.replace('Financial Times','Reuters'),BAD_IT.replace('10 %','15%'),BAD_IT.replace('annuo','mensile')):
        assert clean_trade_text(bad,[FT],recover=True)==('',1)


def test_same_number_multiple_sources_and_conflicting_revisions():
    other=dict(FT,source='Reuters',url='https://example.invalid/other')
    assert trade_issue(FT['snippet'],[FT,other])
    assert not trade_issue(GOOD_EN,[FT,other])
    conflict=dict(FT,snippet=FT['snippet'].replace('10 per cent','11 per cent'))
    assert trade_issue(GOOD_EN,[FT,conflict])
    assert clean_trade_text(BAD_IT,[FT,conflict],recover=True)==('',1)


def test_no_cross_sentence_number_or_metric_borrowing():
    article=dict(FT,title='Eurozone import prices from China rose.',snippet='Import volumes from China rose about 10% year on year for four consecutive months.')
    assert trade_issue(GOOD_EN,[article])


def test_translation_retry_symmetric_omission_preserves_other_verified_fact():
    src=[{'id':'notizie','title':'Notizie e Outlook','text':GOOD_IT+' Il progetto resta in esame.'}]
    bad=dict(src[0],title='News and Outlook',text=GOOD_EN.replace('prices','volumes')+' The project remains under review.')
    assert check_chapter(src[0],[bad],{})[1]=='trade_metric'
    calls=[]
    def call(chapters):
        calls.append(chapters)
        return {'audio_chapters_en':[bad]}
    en=translate_chapters(call,src,{})
    assert len(calls)<=4 and '10%' not in src[0]['text'] and '10%' not in en[0]['text']
    assert 'progetto resta in esame' in src[0]['text'] and 'project remains under review' in en[0]['text']


def test_non_trade_and_unquantified_news_unchanged():
    text='Il Nasdaq sale dello 0,38%. La Fed discute i tassi. Gli economisti osservano i prezzi delle importazioni.'
    assert clean_trade_text(text,[FT],recover=True)==(text,0)


def test_article_and_recovery_cannot_reintroduce_wrong_subject():
    a=dict(FT,title_it=BAD_IT,title_en=BAD_EN,summary_it=BAD_IT,summary_en=BAD_EN,source_evidence='Eurozone goods import prices from China have risen')
    assert safe_summary_pair(a,{}) is None
    guarded=guard_trade_articles([a])[0]
    assert guarded['title_it']==FT['title'] and '10' not in guarded['summary_it'] and '10' not in guarded['summary_en']


def test_full_pipeline_published_source_fixture(monkeypatch,tmp_path):
    from test_editorial_standard import _pipeline_fixture, MARKET
    day=date(2026,12,29)
    s=_pipeline_fixture(monkeypatch,tmp_path,day,MARKET,[FT])
    calls=[]
    def model(*args,purpose,**kwargs):
        calls.append(purpose)
        if purpose=='analysis':
            data={'sentiment':{'label':'neutral','reason_it':BAD_IT,'reason_en':BAD_EN},'market_impact_summary':{'it':BAD_IT,'en':BAD_EN}}
        elif purpose=='article_impacts':
            data={'article_impacts':[{'id':1,'title_it':FT['title'],'title_en':FT['title'],'summary_it':BAD_IT,'summary_en':BAD_EN,'source_evidence':'Eurozone goods import prices from China have risen'}]}
        elif purpose=='audio_it_finance':
            assert FT['snippet'] in kwargs['messages'][1]['content']
            data={'apertura':'Buongiorno.','asia':'Mercati aperti.','occidente':'Mercati in aggiornamento.','notizie':BAD_IT,'macro':'Agenda futura.'}
        elif purpose=='audio_it_crypto': data={'crypto':'Passiamo alle criptovalute.'}
        elif purpose=='audio_it_close': data={'close':'Grazie.'}
        else:
            chapters=json.loads(kwargs['messages'][1]['content'].split(':\n\n',1)[1].split('\n\nREQUISITO')[0])
            translations={'intro':'Good morning.','asia':'Markets are open.','occidente':'Market data is being updated.','notizie':GOOD_EN,'macro':'Upcoming calendar.','crypto':'Now to cryptocurrency.','close':'Thank you.'}
            assert any(c['text']==GOOD_IT for c in chapters if c['id']=='notizie')
            data={'audio_chapters_en':[dict(c,text=translations[c['id']]) for c in chapters]}
        return SimpleNamespace(choices=[SimpleNamespace(message=SimpleNamespace(content=json.dumps(data)))])
    monkeypatch.setattr(s,'complete_with_morning_fallback',model)
    # test date 29 using current dated assets so core equity fallback still works
    feed=json.loads(s.MARKET_DATA_PATH.read_text())
    for name,row in feed.items():
        if isinstance(row,dict) and row.get('session_date'):
            row['session_date']='2026-12-29' if name in ('nikkei','shanghai','hang_seng') else '2026-12-28'
    s.MARKET_DATA_PATH.write_text(json.dumps(feed))
    out=s.run()
    assert out and s.OUTPUT_PATH.exists()
    assert GOOD_IT in out['audio_script_it'] and GOOD_EN in out['audio_script_en']
    assert BAD_IT not in out['audio_script_it'] and BAD_EN not in out['audio_script_en']
    assert BAD_IT not in out['sentiment']['reason_it'] and BAD_EN not in out['market_impact_summary']['en']
    assert out['editorial_quality']['trade_metric_guard_interventions']==1
    assert len(calls)==6 and calls.count('audio_en_translation')==1

@pytest.mark.parametrize('bad',[
    'According to the Financial Times, Eurozone import prices from Atlantis have risen about 10% year on year for four consecutive months.',
    'According to the Financial Times, Atlantis import prices from China have risen about 10% year on year for four consecutive months.',
    'According to the Financial Times, Chinese import prices from the Eurozone have risen about 10% year on year for four consecutive months.',
])
def test_scope_unknown_or_reversed_fails_closed(bad):
    assert trade_issue(bad,[FT])


def test_unknown_country_not_equal_to_known_aggregate():
    row=dict(FT,title='Aggregate trade',snippet='US import prices rose 3% year on year.')
    assert not trade_issue('US import prices rose 3% year on year.',[row])
    assert trade_issue('US import prices from Atlantis rose 3% year on year.',[row])

@pytest.mark.parametrize('bad',[
    'According to the Financial Times, Eurozone imports from China have risen about 10% year on year for four consecutive months due to higher prices.',
    'According to the Financial Times, Eurozone import prices from China have risen about up to 10% year on year for four consecutive months.',
    'According to the Financial Times, Eurozone import prices from China have risen about more than 10% year on year for four consecutive months.',
])
def test_detached_metric_or_bound_not_equivalent(bad):
    assert trade_issue(bad,[FT])


def test_reference_month_quarter_and_year_are_not_interchangeable():
    row=dict(FT,title='Trade data',snippet='US import prices rose 3% year on year in November 2026.')
    assert not trade_issue('I prezzi delle importazioni degli Stati Uniti sono aumentati del 3% su base annua a novembre 2026.',[row])
    assert trade_issue(row['snippet'].replace('November','October'),[row])
    assert trade_issue(row['snippet'].replace('2026','2025'),[row])
    q=dict(row,snippet='US import prices rose 3% quarter on quarter in Q3 2026.')
    assert not trade_issue(q['snippet'],[q])
    assert trade_issue(q['snippet'].replace('Q3','Q2'),[q])


def test_bound_can_pass_only_when_evidenced():
    row=dict(FT,title='Trade data',snippet='US import prices rose up to 3% year on year.')
    assert not trade_issue(row['snippet'],[row])
    assert trade_issue(row['snippet'].replace('up to ',''),[row])

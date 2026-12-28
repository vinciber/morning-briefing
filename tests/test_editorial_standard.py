"""Offline tests of the recovered editorial contract and its evidence gates."""
from datetime import date, datetime, timezone
import json
from zoneinfo import ZoneInfo
import pytest
from audio_chapters import make_it_chapters
from chapter_completion import complete_chapters
from claim_guard import evidence, sentence_issue
from editorial_policy import (edition_kind, eligible_story, select_stories, editorial_report,
                              narration_market_view, market_row_state, append_agenda)
from editorial_news import safe_summary_pair, restore_source_context
from etf_flows import (fetch_flow, FARSIDE_URL, FARSIDE_ALL_URL, verified_weekly_flow,
                       weekly_flow_sentence)
from fetcher import verify_institutional_reports, _article_metadata
from numeric_guard import script_market_issues
from spoken_markets import final_market_issues
from voice_text import prepare_voice_text, voice_issues

NOW = datetime(2026, 12, 28, 6, 45, tzinfo=timezone.utc)
DAY = NOW.date()

def daily(change, day='2026-12-24'):
    return {'change': change, 'change_period': 'vs_previous_close', 'session_date': day}
def weekly(change):
    return {'change': change, 'change_period': 'weekly', 'status':'available',
            'session_start':'2026-12-18','session_end':'2026-12-24'}
def crypto(change):
    return {'change': change, 'change_period': '24h'}
def chapter(cid, text):
    return {'id':cid,'title':cid,'text':text}

MARKET = {'sp500':daily('+0.71%'), 'nasdaq':daily('+0.63%'), 'dow':daily('+0.86%'),
          'stoxx_600':daily('+0.93%', '2026-12-23'), 'ftse_mib':daily('+1.10%', '2026-12-23'),
          'nikkei':daily('-0.49%', '2026-12-28'), 'shanghai':daily('-0.25%', '2026-12-28'),
          'hang_seng':daily('-1.18%', '2026-12-28'), 'vix':daily('-5.48%'),
          'gold':daily('-0.78%', '2026-12-28'), 'oil_brent':daily('-2.62%', '2026-12-28'),
          'dxy':daily('+0.17%', '2026-12-28'), 'eur_usd':daily('+0.22%', '2026-12-28'),
          'us_10y':daily('+0.34%'), 'btp_10y':{'change':'N/A','change_period':'vs_previous_close'},
          'crypto':{'prices':{'BTC':crypto('-2.2%'),'ETH':crypto('-2.24%'),'BNB':crypto('-2.43%')}}}


def article(**changes):
    return {'title':'Central banks monitor price pressures', 'snippet':'Economists warn that import price pressures could affect inflation expectations over the coming months.',
            'date':'2026-12-28T05:00:00Z','source':'Financial Times (Global Economy)','url':'https://example.invalid/articles/pressure',
            'category':'macro_economia', **changes}


def qualified_report(**changes):
    return article(title='Weekly macro investment outlook', source='BlackRock Investment Institute',
        url='https://www.blackrock.com/corporate/insights/weekly-macro-investment-outlook',
        date='2026-12-24T05:00:00Z', editorial_report=True, document_type='Report', **changes)


def test_28_december_coverage_is_per_asset_not_per_chapter():
    it,en,missing = complete_chapters([chapter('occidente','S&P 500 guadagna lo 0,71% rispetto alla chiusura precedente.')],
        [chapter('occidente','The S&P 500 gains 0.71% versus the previous close.')], narration_market_view(MARKET,DAY))
    assert not missing
    west=next(c['text'] for c in it if c['id']=='occidente')
    for term in ('VIX','DXY','EUR/USD','oro','Brent','Treasury','Nasdaq','S&P 500'):
        assert term in west
    assert west.count('S&P 500') == 1 and 'BTP' not in west
    assert 'in termini relativi' in west
    # Source prose + exact verified groups, no unsigned/incorrect percentages.
    for lang, seq in [('it',it),('en',en)]:
        for c in seq:
            assert not final_market_issues(c['text'],MARKET,lang)
            assert not voice_issues(prepare_voice_text(c['text'],lang),lang)
    quality=editorial_report(it,MARKET,DAY)
    assert quality['status']=='partial' and 'finance_below_target' in quality['flags']
    assert 'btp_10y' in quality['market_keys_without_valid_dated_data']
    assert not quality['market_keys_not_narrated']


@pytest.mark.parametrize('bad,state', [(daily('+1%', '2027-01-01'),'future'),(daily('+1%', '2026-12-10'),'stale'),
    ({'change':'+1%','change_period':'vs_previous_close'},'undated'),(daily('N/A'),'missing')])
def test_future_stale_and_undated_rows_never_spoken(bad,state):
    feed={**MARKET,'dxy':bad}
    assert market_row_state(bad,'vs_previous_close',DAY)==state
    view=narration_market_view(feed,DAY)
    assert view['dxy']['change']=='N/A' and feed['dxy']==bad
    it,_,missing=complete_chapters([],[],view)
    assert not missing and not any('DXY' in c['text'] for c in it)


@pytest.mark.parametrize('sentence',["DXY guadagna lo 0,17% nella seduta del 27 dicembre.",
                                      "The VIX fell 5.48% in the December 23 session.",
                                      "Brent sale del 2,62% rispetto alla chiusura precedente.",
                                      "The US ten-year Treasury yield rose 34% versus the previous close.",
                                      "BTP decennale invariato rispetto alla chiusura precedente."])
def test_source_date_direction_yield_and_na_cannot_be_swapped(sentence):
    assert script_market_issues(sentence,MARKET)


def test_multiple_bank_attribution_still_refused():
    supported=evidence(['The ECB decided to raise rates.'])
    assert sentence_issue('BCE e Banca d’Italia hanno deciso di alzare i tassi.',supported)


@pytest.mark.parametrize('changes', [dict(date=''),dict(date='2027-01-06T14:00:00Z'),dict(date='2026-12-18T05:00:00Z'),
    dict(snippet='Central banks monitor price pressures'),dict(url='https://example.invalid/events/agenda'),dict(event_date='2027-01-06')])
def test_undated_future_old_or_listing_not_recited_as_recent_news(changes):
    assert not eligible_story(article(**changes),NOW)


def test_report_record_must_be_document_not_nav():
    a=qualified_report()
    assert eligible_story(a,NOW,institutional=True)
    assert not eligible_story(dict(a,editorial_report=False),NOW,institutional=True)
    assert not eligible_story(dict(a,snippet=''),NOW,institutional=True)
    selected=select_stories([a,dict(a,url=a['url']+'?utm_source=x')],NOW,institutional=True)
    assert len(selected)==1 and selected[0]['evidence_id']


def test_institutional_missing_report_is_explicit_partial_not_guessed():
    q=editorial_report([],MARKET,DAY)
    assert 'institutional_reports_unavailable' in q['flags']
    assert q['status']=='partial'


def metadata_page(url,date_value='2026-12-24T05:00:00Z',type_value='Article'):
    data={'@type':type_value,'url':url,'headline':'New investment outlook',
          'description':'We expect inflation to remain above target while restrictive monetary policy weighs on global growth.', 'datePublished':date_value}
    return '<script type="application/ld+json">'+json.dumps(data)+'</script>'


def test_weekly_source_document_metadata_and_bounded_reads():
    source={'url':'https://www.blackrock.com/insights','name':'BlackRock Investment Institute','type':'webfetch'}
    urls=[f'https://www.blackrock.com/insights/article-{i}' for i in range(5)]
    calls=[]
    def fetch(url):
        calls.append(url)
        return metadata_page(url, '2026-12-24T05:00:00Z' if url.endswith('2') else '2026-12-18T05:00:00Z')
    candidates=[dict(qualified_report(),url=u,relevance_score=1) for u in urls]
    result=verify_institutional_reports(source,candidates,NOW,fetch=fetch)
    assert len(calls)==3 and len(result)==1 and result[0]['editorial_report']
    assert result[0]['title']=='New investment outlook'
    assert not _article_metadata(metadata_page(urls[0],type_value='WebPage'),urls[0])
    assert not _article_metadata(metadata_page(urls[0]),urls[1])
    assert not verify_institutional_reports(source,[dict(candidates[0],url='https://other.invalid/article')],NOW,fetch=fetch)


def test_source_summary_recovery_requires_matching_excerpt_and_bilingual_guard():
    row=article(summary_it='Gli economisti segnalano rischi per le aspettative di inflazione.',
                summary_en='Economists warn of risks to future inflation expectations.',
                source_evidence='import price pressures could affect inflation expectations')
    pair=safe_summary_pair(row,MARKET)
    assert pair
    assert safe_summary_pair(dict(row,source_evidence='invented evidence that is not present'),MARKET) is None
    assert safe_summary_pair(dict(row,summary_it='Gli economisti prevedono un aumento del 40% dei tassi.',summary_en='Economists expect a 40% rise in rates.'),MARKET) is None
    candidates=select_stories([row],NOW)
    it,en,recovered=restore_source_context([chapter('crypto','Bitcoin perde il 2,2% nelle 24 ore.')],
        [chapter('crypto','Bitcoin falls 2.2% over 24 hours.')],candidates,[row],MARKET)
    assert recovered==[row['source']] and it[0]['id']==en[0]['id']=='notizie'
    assert 'Financial Times' in it[0]['text'] and 'aspettative' in it[0]['text']
    it2,en2,recovered2=restore_source_context(it,en,candidates,[row],MARKET)
    assert not recovered2 and it2==it and en2==en


def test_sunday_schema_order_and_dated_agenda():
    finance={'apertura':'Intro.','wall_street':'USA.','europa':'Europa.','asia':'Asia.','commodities':'Oro.',
             'notizie':'Notizie dalla settimana.','macro':'Agenda.'}
    src=make_it_chapters(finance,{'crypto':'Criptovalute.'},{'close':'Saluti.'},sunday=True)
    assert [c['id'] for c in src]==['intro','wall_street','europa','asia','commodities','notizie','macro','crypto','close']
    feed={**MARKET,'weekly':{k:weekly(v) for k,v in {'sp500':'+1.78%','nasdaq':'+1.2%','dow':'+1.95%',
        'vix':'-14.78%','gold':'+0.6%','oil_brent':'-1%','us_10y':'+0.5%','stoxx_600':'+2.1%',
        'ftse_mib':'+2.85%','nikkei':'+1%','shanghai':'+2%','hang_seng':'+3.14%'}.items()},
        'macro_calendar':{'cpi':{'next_release':'2027-01-02'},'gdp':{'next_release':'2026-12-20'}},
        'macro_calendar_eu':{'ecb_rate':{'next_meeting':'2026-12-30'},'ecb_refi':{'next_meeting':'2026-12-30'}}}
    sunday=date(2026,12,27)
    src_en=[dict(c,text='News.' if c['id']=='notizie' else c['text']) for c in src]
    it,en,missing=complete_chapters(src,src_en,narration_market_view(feed,sunday),sunday=True)
    assert not missing
    assert [c['id'] for c in it].index('notizie')>[c['id'] for c in it].index('asia')
    assert [c['id'] for c in it].index('notizie')<[c['id'] for c in it].index('macro')
    it,en,added=append_agenda(it,en,feed,sunday,sunday=True)
    assert added
    macro=next(c['text'] for c in it if c['id']=='macro')
    assert macro.count('riunione della BCE')==1 and '2 gennaio' in macro and '20 dicembre' not in macro
    assert 'notizie' in [c['id'] for c in en]


def etf_table(days, change_by_day):
    # Synthetic coherent eight-fund table. Non-zero fund activity with a genuine zero total is valid.
    rows=[]
    for d in days:
        v=change_by_day[d]
        funds=[v+1,-1,0,0,0,0,0,0]
        cells=[d]+[str(f) for f in funds]+[str(v)]
        rows.append('<tr>'+''.join('<td>'+x+'</td>' for x in cells)+'</tr>')
    return '<table><tr><th>Date</th>'+''.join(f'<th>F{i}</th>' for i in range(8))+'<th>Total</th></tr>'+''.join(rows)+'</table>'


@pytest.fixture
def etf_weeks():
    days=[f'2026-12-{d}' for d in (14,15,16,17,18,21,22,23,24)]
    vals={d:(-10.0 if int(d[-2:])<20 else 2.0) for d in days}
    vals['2026-12-22']=0.0
    return days,vals


def test_weekend_etf_two_complete_weeks_and_holiday_no_extra_requests(etf_weeks):
    days,vals=etf_weeks; now=datetime(2026,12,27,7,45,tzinfo=ZoneInfo('Europe/Rome'))
    calls=[]
    def fetch(url): calls.append(url); return etf_table(days,vals)
    flow=fetch_flow(fetch,now)
    assert calls==[FARSIDE_URL]
    verified=verified_weekly_flow(flow,now.date())
    assert verified['current_total']==6.0 and verified['previous_total']==-50.0
    assert 'afflussi netti' in weekly_flow_sentence(flow,'it',now.date()) and 'deflussi netti' in weekly_flow_sentence(flow,'it',now.date())
    assert 'net inflows' in weekly_flow_sentence(flow,'en',now.date()) and 'net outflows' in weekly_flow_sentence(flow,'en',now.date())


def test_weekend_missing_intermediate_session_no_partial_comparison(etf_weeks):
    days,vals=etf_weeks; now=datetime(2026,12,27,7,45,tzinfo=ZoneInfo('Europe/Rome'))
    calls=[]
    def fetch(url): calls.append(url); return etf_table([d for d in days if d!='2026-12-22'],vals)
    flow=fetch_flow(fetch,now)
    assert calls==[FARSIDE_URL,FARSIDE_ALL_URL]
    assert flow['status']=='verified_primary' and flow['weekly']['status']=='unverified'
    assert not verified_weekly_flow(flow,now.date()) and not weekly_flow_sentence(flow,'it',now.date())


def test_weekend_farside_conflicting_daily_total_does_not_mix_weeks(etf_weeks):
    days,vals=etf_weeks; now=datetime(2026,12,27,7,45,tzinfo=ZoneInfo('Europe/Rome'))
    def fetch(url):
        if url==FARSIDE_URL: return etf_table([days[-1]],vals)
        return etf_table(days,{**vals,days[-1]:999.0})
    flow=fetch_flow(fetch,now)
    assert flow['net_flow_usd_m']==vals[days[-1]] and not verified_weekly_flow(flow,now.date())


def _pipeline_fixture(monkeypatch, tmp_path, day, feed, articles):
    import summarizer
    class Frozen(datetime):
        @classmethod
        def now(cls, tz=None):
            value = datetime(day.year,day.month,day.day,6,45,tzinfo=timezone.utc)
            return value.astimezone(tz) if tz else value.replace(tzinfo=None)
    monkeypatch.setattr(summarizer,'datetime',Frozen)
    monkeypatch.setattr(summarizer,'briefing_date',lambda:day.isoformat())
    monkeypatch.setattr(summarizer,'Groq',lambda **_: object())
    monkeypatch.setattr(summarizer,'GROQ_API_KEYS',[('SYNTHETIC','not-a-key')])
    monkeypatch.setattr(summarizer,'GEMINI_API_KEYS',[])
    monkeypatch.setattr(summarizer,'ROOT',tmp_path)
    monkeypatch.setattr(summarizer,'record_failure',lambda reason:pytest.fail(reason))
    for key in ('INPUT_PATH','MARKET_DATA_PATH','HISTORY_PATH','OUTPUT_PATH'):
        monkeypatch.setattr(summarizer,key,tmp_path/f'{key}.json')
    summarizer.INPUT_PATH.write_text(json.dumps(articles))
    summarizer.MARKET_DATA_PATH.write_text(json.dumps(feed))
    return summarizer


def test_full_monday_quality_recovery_uses_existing_calls(monkeypatch,tmp_path):
    from types import SimpleNamespace
    source=qualified_report(relevance_score=1)
    feed={**MARKET,'btc_etf_data':{'status':'unverified','fallbacks':[]}}
    s=_pipeline_fixture(monkeypatch,tmp_path,DAY,feed,[source])
    calls=[]
    def model(*args,purpose,**kwargs):
        calls.append(purpose)
        if purpose=='analysis':
            data={'sentiment':{'label':'neutral','reason_it':'Mercati.','reason_en':'Markets.'}}
        elif purpose=='article_impacts':
            data={'article_impacts':[{'id':1,'title_it':'Analisi settimanale della politica monetaria','title_en':'Weekly monetary policy outlook',
                'summary_it':'Gli economisti segnalano rischi per le aspettative di inflazione.',
                'summary_en':'Economists warn of risks to future inflation expectations.',
                'source_evidence':'import price pressures could affect inflation expectations','magnitude':'medium'}]}
        elif purpose.startswith('audio_it_finance'):
            prompt=kwargs['messages'][1]['content']
            assert 'REPORT ISTITUZIONALI DATATI' in prompt and source['snippet'] in prompt
            data={'apertura':'Buongiorno.','asia':'I listini sono in movimento.','occidente':'Mercati in aggiornamento.','macro':'Dati in aggiornamento.'}
        elif purpose=='audio_it_crypto': data={'crypto':'Passiamo alle criptovalute.'}
        elif purpose=='audio_it_close': data={'close':'Grazie.'}
        else:
            chapters=json.loads(kwargs['messages'][1]['content'].split(':\n\n',1)[1].split('\n\nREQUISITO')[0])
            en={'intro':'Good morning.','asia':'Markets are moving.','occidente':'Market data is being updated.','macro':'Data being updated.','crypto':'Now to cryptocurrency.','close':'Thank you.'}
            data={'audio_chapters_en':[dict(c,text=en[c['id']]) for c in chapters]}
        return SimpleNamespace(choices=[SimpleNamespace(message=SimpleNamespace(content=json.dumps(data)))])
    monkeypatch.setattr(s,'complete_with_morning_fallback',model)
    result=s.run()
    assert result and s.OUTPUT_PATH.exists()
    assert 'BlackRock' in result['audio_script_it'] and 'aspettative di inflazione' in result['audio_script_it']
    assert 'BlackRock' in result['audio_script_en'] and 'inflation expectations' in result['audio_script_en']
    assert result['editorial_quality']['source_context_recovered']==['BlackRock Investment Institute']
    assert len(result['editorial_quality']['source_context_recovered_ids'])==1
    assert result['editorial_quality']['market_keys_not_narrated']==[]
    assert result['editorial_quality']['market_evidence']['btp_10y']['status']=='missing'
    assert len(calls)==6 and calls.count('audio_en_translation')==1
    assert result['market_data_raw']['btc_etf_status']['status']=='unverified'


def test_full_sunday_schema_archive_and_translation_end_to_end(monkeypatch,tmp_path):
    from types import SimpleNamespace
    day=date(2026,12,27)
    feed={**MARKET,'weekly':{k:weekly(v) for k,v in {'sp500':'+1.78%','nasdaq':'+1.2%','dow':'+1.95%',
          'vix':'-14.78%','gold':'+0.6%','oil_brent':'-1%','us_10y':'+0.5%','stoxx_600':'+2.1%',
          'ftse_mib':'+2.85%','nikkei':'+1%','shanghai':'+2%','hang_seng':'+3.14%'}.items()},
          'btc_etf_data':{'status':'unverified','fallbacks':[]},'macro_calendar':{'cpi':{'next_release':'2027-01-02'}}}
    source=article(date='2026-12-24T05:30:00Z',relevance_score=1,market_impact={'magnitude':'high'})
    s=_pipeline_fixture(monkeypatch,tmp_path,day,feed,[source])
    archive=tmp_path/'docs'/'archive';archive.mkdir(parents=True)
    (archive/'2026-12-24.json').write_text(json.dumps({'articles':[source]}))
    calls=[]
    def model(*args,purpose,**kwargs):
        calls.append(purpose)
        if purpose=='analysis':data={'sentiment':{'label':'neutral','reason_it':'Mercati.','reason_en':'Markets.'}}
        elif purpose=='article_impacts':data={'article_impacts':[]}
        elif purpose.startswith('audio_it_finance'):
            text=kwargs['messages'][1]['content']
            assert 'NOTIZIE DELLA SETTIMANA' in text and source['snippet'] in text
            assert '"notizie"' in kwargs['messages'][0]['content']
            data={'apertura':'Buongiorno.','wall_street':'Mercati USA.','europa':'Europa.','asia':'Asia.',
                  'notizie':'Financial Times riferisce che gli economisti seguono le pressioni sui prezzi.','macro':'Agenda futura.'}
        elif purpose=='audio_it_crypto':data={'crypto':'Passiamo alle criptovalute.'}
        elif purpose=='audio_it_close':data={'close':'Grazie.'}
        else:
            chapters=json.loads(kwargs['messages'][1]['content'].split(':\n\n',1)[1].split('\n\nREQUISITO')[0])
            en={'intro':'Good morning.','wall_street':'US markets.','europa':'Europe.','asia':'Asia.',
                'notizie':'Financial Times reports that economists are watching price pressures.','macro':'Upcoming calendar.',
                'crypto':'Now to cryptocurrencies.','close':'Thank you.'}
            data={'audio_chapters_en':[dict(c,text=en[c['id']]) for c in chapters]}
        return SimpleNamespace(choices=[SimpleNamespace(message=SimpleNamespace(content=json.dumps(data)))])
    monkeypatch.setattr(s,'complete_with_morning_fallback',model)
    result=s.run()
    assert result and s.OUTPUT_PATH.exists()
    ids=[c['id'] for c in result['audio_narrative_it']]
    assert ids==[c['id'] for c in result['audio_narrative_en']]
    assert ids.index('asia')<ids.index('notizie')<ids.index('macro')
    assert 'Financial Times' in result['audio_script_it'] and '2 gennaio' in result['audio_script_it']
    assert 'January 2' in result['audio_script_en']
    assert 'weekly_etf_unavailable' in result['editorial_quality']['flags']
    assert 'news_coverage_gap' not in result['editorial_quality']['flags']
    assert len(calls)==6


def test_unequal_units_do_not_pass_yield_guard():
    assert script_market_issues('US ten-year Treasury yield rose 0.34 percentage points versus the previous close.',MARKET)
    assert script_market_issues('Rendimento del Treasury a dieci anni in rialzo di 34 punti base.',MARKET)
    assert not script_market_issues('US ten-year Treasury yield rose 0.34% in relative terms versus the previous close.',MARKET)


def test_week_sentiment_records_only_observed_archive_entries():
    from editorial_policy import append_week_sentiment
    it,en=append_week_sentiment([chapter('macro','Agenda.')],[chapter('macro','Calendar.')],
        ['  lunedì 21/12: risk_off','  giovedì 24/12: neutral','  sabato 26/12: risk_on'])
    assert 'Nei 3 briefing disponibili' in it[0]['text'] and 'avversione al rischio' in it[0]['text'] and 'propensione al rischio' in it[0]['text']
    assert '3 available briefings' in en[0]['text'] and 'risk-off' in en[0]['text']
    it,en=append_week_sentiment([],[],['  lunedì 21/12: risk_on'])
    assert it==en==[]


def test_january_bridge_has_official_dates_without_inventing_complete_calendar():
    from editorial_policy import upcoming_events
    q=upcoming_events({},date(2027,1,3))
    assert [d.isoformat() for d,_ in q] == ['2027-01-05','2027-01-06','2027-01-08']
    assert 'preliminare' in q[1][1][0]
    assert upcoming_events({},date(2027,1,15)) == []


def test_source_excerpt_only_recorded_when_exact_and_bounded():
    from editorial_news import verified_source_excerpt
    a=article()
    assert verified_source_excerpt(a,'import price pressures could affect inflation expectations')
    assert verified_source_excerpt(a,'unquoted phrase on a decision') is None
    assert verified_source_excerpt(a,'one two three') is None
    assert verified_source_excerpt(dict(a,snippet=' '.join(['word']*25)), ' '.join(['word']*25)) is None


def test_institutional_jsonld_requires_article_url_not_just_listing_canonical():
    url='https://www.blackrock.com/insights/listing'
    data={'@type':'Article','headline':'An embedded recommendation','description':'The recommendation contains a summary of another article','datePublished':'2026-12-28T05:00:00Z'}
    assert _article_metadata(f'<link rel="canonical" href="{url}"><script type="application/ld+json">{json.dumps(data)}</script>',url) is None


def test_astra_p1_canonical_url_collision_with_different_source_or_date():
    row=article(summary_it='Gli economisti segnalano rischi per le aspettative di inflazione.',
                summary_en='Economists warn of risks to future inflation expectations.',
                source_evidence='import price pressures could affect inflation expectations')
    candidate=select_stories([row],NOW)
    other=dict(row,url=row['url']+'?utm_source=x',source='Other Publisher',date='2026-12-01T04:30:00Z',
               summary_it='Gli economisti segnalano altri rischi per la crescita.',summary_en='Economists warn of other risks to economic growth.')
    assert select_stories([row,other],NOW)==[]
    for order in ([row,other],[other,row]):
        it,en,recovered=restore_source_context([],[],candidate,order,MARKET)
        assert it==en==[] and not recovered
    # One row, wrong source identity: never fall back to another record.
    it,en,recovered=restore_source_context([],[],candidate,[other],MARKET)
    assert it==en==[] and not recovered


@pytest.mark.parametrize('day',['2026-12-23','2026-12-16'])
def test_astra_p1_etf_intermediate_or_prior_week_mismatch(etf_weeks,day):
    days,vals=etf_weeks; now=datetime(2026,12,27,7,45,tzinfo=ZoneInfo('Europe/Rome'))
    calls=[]
    def fetch(url):
        calls.append(url)
        if url==FARSIDE_URL: return etf_table([day,days[-1]],vals)
        return etf_table(days,{**vals,day:100.0})
    flow=fetch_flow(fetch,now)
    assert calls==[FARSIDE_URL,FARSIDE_ALL_URL]
    assert flow['status']=='verified_primary' and flow['net_flow_usd_m']==vals[days[-1]]
    assert flow['weekly']['reason']=='conflicting_overlapping_sessions'
    assert not verified_weekly_flow(flow,now.date())


def test_astra_p1_overlap_conflict_even_if_recent_daily_missing(etf_weeks):
    days,vals=etf_weeks; now=datetime(2026,12,27,7,45,tzinfo=ZoneInfo('Europe/Rome'))
    def fetch(url):
        if url==FARSIDE_URL: return etf_table([days[-2]],vals)
        return etf_table(days,{**vals,days[-2]:100})
    flow=fetch_flow(fetch,now)
    assert flow['source']==FARSIDE_ALL_URL and flow['net_flow_usd_m']==vals[days[-1]]
    assert flow['weekly']['reason']=='conflicting_overlapping_sessions'


def test_astra_p1_rss_podcast_generic_post_not_institutional_report():
    source={'url':'https://www.blackrock.com/insights/rss','name':'BlackRock Investment Institute','type':'rss'}
    real=qualified_report()
    podcast=dict(real,title='Podcast: Weekly investment outlook',url='https://www.blackrock.com/podcasts/weekly')
    nav=dict(real,title='Global investment research',url='https://www.blackrock.com/what-we-do/research')
    vague=dict(real,title='Market outlook',snippet='Read our new report on investment and market outlook today.',url='https://www.blackrock.com/insights/vague')
    rows=verify_institutional_reports(source,[podcast,nav,vague,real],NOW)
    assert len(rows)==1 and rows[0]['url']==real['url'] and rows[0]['document_type']=='rss_analysis'
    assert not eligible_story(podcast,NOW,institutional=True)
    assert not eligible_story(dict(vague,document_type='Article',editorial_report=True),NOW,institutional=True)


def test_astra_p2_malformed_card_does_not_break_quality_report():
    q=editorial_report([],dict(MARKET,dxy='N/A'),DAY)
    assert q['market_evidence']['dxy']['status']=='missing'


def test_astra_p2_sentiment_is_not_weekly_story_coverage():
    sunday=date(2026,12,27); now=datetime(2026,12,27,7,45,tzinfo=timezone.utc)
    candidate=select_stories([article(date='2026-12-24T05:00Z')],now,weekly=True)
    q=editorial_report([chapter('notizie','Il sentiment era risk-on.')],MARKET,sunday,week_news=candidate,sentiment_observed=4)
    assert 'weekly_news_coverage_gap' in q['flags']
    assert q['story_coverage_signals'][0]['status']=='source_not_mentioned'


def test_astra_p2_new_commodities_slot_only_for_missing_assets():
    feed={**MARKET,'weekly':{k:weekly(v) for k,v in {'sp500':'+1%','nasdaq':'+1%','stoxx_600':'+1%',
          'nikkei':'+1%','gold':'+0.6%','oil_brent':'-1%'}.items()}}
    it,en,missing=complete_chapters([],[],feed,sunday=True)
    assert not missing
    ids=[c['id'] for c in it]
    assert ids.index('asia')<ids.index('commodities')<ids.index('crypto')
    assert 'oro' not in it[0]['text'] and 'oro' in next(c['text'] for c in it if c['id']=='commodities')
    # Already covered in Wall Street, never repeated in Commodities.
    it,en,missing=complete_chapters([chapter('wall_street','Oro sale dello 0,6% nella settimana. S&P 500 guadagna l’1% nella settimana.')],
        [chapter('wall_street','Gold rises 0.6% over the week. S&P 500 gains 1% over the week.')],feed,sunday=True)
    assert not missing
    assert 'oro' not in next(c['text'] for c in it if c['id']=='commodities').lower()

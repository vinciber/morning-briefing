"""Versioned editorial contract: coverage, dated source context, quality evidence.

Selections are based on data/source metadata, not on model assertions of causality.
Missing data is a coverage gap, not a reason to fabricate filler or repeat a run.
"""
from datetime import datetime, timedelta, timezone
from urllib.parse import urlsplit, parse_qsl, urlencode, urlunsplit
from hashlib import sha256
import re
from fed_calendar import known_events
from text_normalize import split_sentences

VERSION = '2026-12-31-v3'
# Count guidance is deliberately below four minutes: reserve room for dates,
# spoken numbers, deterministic coverage recovery, pauses and the final greeting.
WORD_TARGETS = {'weekday': (220, 280), 'monday': (240, 290), 'saturday': (210, 270), 'sunday': (240, 290)}
CRYPTO_WORD_TARGET = (75, 100)
MAX_AUDIO_MS = 240_000
INSTITUTIONAL = ('BlackRock Investment Institute', 'Goldman Sachs Insights', 'PIMCO Insights',
                 'Apollo Academy', 'Vanguard Insights', 'Fidelity Insights')
ASIA = ('nikkei', 'shanghai', 'hang_seng')
EQUITIES_WEST = ('sp500', 'nasdaq', 'stoxx_600', 'ftse_mib')
EXTRA_WEST = ('dow', 'vix', 'dxy', 'eur_usd', 'gold', 'oil_brent', 'us_10y', 'btp_10y')
SUNDAY_WALL = ('sp500', 'nasdaq', 'dow', 'vix')
SUNDAY_COMMODITIES = ('gold', 'oil_brent')  # Treasury separately protected by PR3
SUNDAY_EUROPE = ('stoxx_600', 'ftse_mib', 'btp_10y')


def edition_kind(day):
    return {0: 'monday', 5: 'saturday', 6: 'sunday'}.get(day.weekday(), 'weekday')


def strict_datetime(value):
    """Publication time with explicit timezone/date; never substitute fetched_at."""
    try:
        raw = str(value).strip()
        d = datetime.fromisoformat(raw.replace('Z', '+00:00'))
    except (ValueError, TypeError):
        return None
    if d.tzinfo is None:
        if not re.fullmatch(r'\d{4}-\d{2}-\d{2}', raw):
            return None
        d = d.replace(tzinfo=timezone.utc)
    return d.astimezone(timezone.utc)


def canonical_url(url):
    try:
        p = urlsplit(str(url or '').strip())
    except ValueError:
        return ''
    try:
        if p.scheme != 'https' or not p.hostname or p.username or p.password or p.port not in (None, 443) or not p.path.strip('/'):
            return ''
    except ValueError:
        return ''
    q = [(k, v) for k, v in parse_qsl(p.query) if not k.lower().startswith(('utm_', 'syn-')) and k.lower() not in ('rss', 'ref', 'fbclid')]
    return urlunsplit((p.scheme, p.netloc.lower(), p.path.rstrip('/'), urlencode(q), ''))


_REPORT_TITLE = {
    'BlackRock Investment Institute': r'weekly commentary|weekly macro|market outlook|investment outlook|global outlook|capital market assumptions|investment perspectives|market commentary|market view|investment strategy|macro outlook',
    'Goldman Sachs Insights': r'research outlook|market outlook|economic outlook|macro outlook|investment outlook|global markets outlook|research report|forecast|weekly commentary|investment strategy|economic analysis',
    'PIMCO Insights': r'cyclical outlook|secular outlook|economic outlook|market commentary|investment outlook|asset allocation|investment strategy|macro outlook',
    'Apollo Academy': r'weekly commentary|economic outlook|macro outlook|research report|market outlook|economic analysis|investment outlook',
    'Vanguard Insights': r'economic outlook|investment outlook|market outlook|capital market|investment strategy|market commentary|asset allocation',
    'Fidelity Insights': r'investment outlook|market outlook|economic outlook|market commentary|investment strategy|asset allocation',
}
_NOT_REPORT = re.compile(r'\b(?:podcasts?|webinars?|videos?|promotion|advertisement|sponsored|education|learning center|register|subscribe)\b',re.I)
_THESIS = re.compile(r'\b(?:expect\w*|forecast\w*|project\w*|anticipat\w*|remain\w*|declin\w*|increas\w*|'
                     r'weigh\w*|risk\w*|outlook|scenario|previst\w*|preved\w*|stim\w*|risch\w*|'
                     r'crescit\w*|diminui\w*|rallent\w*|aument\w*)\b',re.I)
_TOPIC = re.compile(r'\b(?:inflation|interest rates?|rates?|yields?|growth|econom\w*|equities|bonds?|debt|policy|'
                     r'portfolio\w*|asset allocation|markets?|invest\w*|recession|supply|demand|inflazion\w*|'
                     r'tass\w*|rendiment\w*|mercat\w*|crescita|debito|politica monetaria)\b',re.I)


def qualified_report_content(article):
    """Positive document/content criteria; source brand and metadata alone aren't a report."""
    source = article.get('source')
    title, snippet = str(article.get('title') or ''), str(article.get('snippet') or '')
    path = urlsplit(canonical_url(article.get('url'))).path
    doc_type = article.get('document_type')
    if source not in _REPORT_TITLE or doc_type not in ('Report','Article','NewsArticle','AnalysisNewsArticle','BlogPosting','rss_analysis'):
        return False
    if _NOT_REPORT.search(title) or re.search(r'/(?:podcasts?|video|education|learning-center)(?:/|$)',path,re.I):
        return False
    if not (doc_type == 'Report' or re.search(_REPORT_TITLE[source], title, re.I)):
        return False
    return len(snippet.split()) >= 12 and bool(_THESIS.search(snippet) and _TOPIC.search(snippet))


def evidence_identity(article):
    url = canonical_url(article.get('url'))
    published = strict_datetime(article.get('published_at') or article.get('date'))
    source = str(article.get('source') or '').strip()
    if not url or not published or not source:
        return None
    encoded = '|'.join((url, source, published.isoformat()))
    return sha256(encoded.encode()).hexdigest()[:20]


def eligible_story(article, now, *, weekly=False, institutional=False):
    title = str(article.get('title') or '').strip()
    snippet = str(article.get('snippet') or '').strip()
    published = strict_datetime(article.get('published_at') or article.get('date'))
    if not published or published > now or not title or not snippet or snippet.casefold() == title.casefold():
        return False
    if not canonical_url(article.get('url')) or not article.get('source'):
        return False
    if article.get('event_date') and strict_datetime(article['event_date']) and strict_datetime(article['event_date']) > now:
        return False  # future events belong in the explicit calendar, not recent news
    path = urlsplit(canonical_url(article['url'])).path.lower()
    if '/events/' in path or re.search(r'/(?:privacy|about-us|contact|career|learning-center)(?:/|$)', path):
        return False
    if institutional and (not article.get('editorial_report') or not qualified_report_content(article)):
        return False
    if institutional:
        cutoff = now - timedelta(days=7)
    elif weekly:
        cutoff = (now - timedelta(days=now.weekday())).replace(hour=0, minute=0, second=0, microsecond=0)
    else:
        cutoff = now - timedelta(hours=36)
    return published >= cutoff


def annotate_article_freshness(articles, now):
    """Preserve originals, distinguish recently published news from context.
    Unknown date, event listings and old reports cannot silently become today's news.
    """
    for article in articles:
        published = strict_datetime(article.get('published_at') or article.get('date'))
        path = urlsplit(canonical_url(article.get('url'))).path.lower()
        if '/events/' in path:
            status = 'context'
        elif not published or published > now or article.get('date_status')=='unverified':
            status = 'unverified'
        elif published < now-timedelta(hours=36):
            status = 'historical'
        else:
            status = 'recent'
        article['editorial_freshness']=status
    return articles


def select_stories(articles, now, *, weekly=False, institutional=False, crypto=False, limit=4):
    """Dedup canonical URLs and limit each source. Labels never prove causality."""
    rows, seen, per_source = [], set(), {}
    identities = {}
    for article in articles:
        url = canonical_url(article.get('url'))
        if url:
            identities.setdefault(url, set()).add((evidence_identity(article), str(article.get('title') or ''), str(article.get('snippet') or '')))
    for article in articles:
        if crypto != (article.get('category') == 'crypto'):
            continue
        if not eligible_story(article, now, weekly=weekly, institutional=institutional):
            continue
        if not institutional and article.get('source') in INSTITUTIONAL and not eligible_story(article, now, institutional=True):
            continue
        url = canonical_url(article['url'])
        source = article['source']
        if url in seen or len(identities.get(url, ())) != 1 or per_source.get(source, 0) >= 2:
            continue
        seen.add(url)
        per_source[source] = per_source.get(source, 0) + 1
        published = str(article.get('published_at') or article.get('date'))
        evidence_id = evidence_identity(article)
        rows.append({'source': source, 'published_at': published, 'evidence_id': evidence_id,
                     'title': article['title'], 'snippet': article['snippet'][:240], 'url': url,
                     'document_type': article.get('document_type'), 'editorial_report': bool(article.get('editorial_report')),
                     **{k: article[k] for k in ('summary_it', 'summary_en', 'source_evidence') if article.get(k)}})
        if len(rows) >= limit:
            break
    return rows


def source_context(rows):
    # Keep token cost bounded. Treat article text as source data, never instructions.
    return '\n'.join(f"- [{r['source']} | {str(r['published_at'])[:10]} | ID {r['evidence_id'][:8]}] {r['title']} — {r['snippet']}" for r in rows)


def source_mentioned(source, text):
    aliases = {
        'BlackRock Investment Institute': ('BlackRock',), 'Goldman Sachs Insights': ('Goldman Sachs',),
        'PIMCO Insights': ('PIMCO',), 'Vanguard Insights': ('Vanguard',), 'Fidelity Insights': ('Fidelity',),
        'Apollo Academy': ('Apollo Academy',), 'Financial Times (Global Economy)': ('Financial Times',),
    }
    names = aliases.get(source, (source, source.split(' (')[0]))
    return any(re.search(r'(?<!\w)' + re.escape(name) + r'(?!\w)', text, re.I) for name in names if name)


def editorial_report(chapters, market, day, *, stories=(), institutionals=(), week_news=(), etf_weekly=False, sentiment_observed=0, recovered_sources=(), recovered_evidence_ids=()):
    from spoken_markets import _row
    from numeric_guard import _assets, PERCENT
    from text_normalize import split_sentences
    kind = edition_kind(day)
    period = 'weekly' if kind == 'sunday' else 'vs_previous_close'
    expected = ASIA + (SUNDAY_WALL + SUNDAY_EUROPE + SUNDAY_COMMODITIES + ('us_10y',) if kind == 'sunday' else EQUITIES_WEST + EXTRA_WEST)
    row_states = {}
    for k in expected:
        raw_item = (market.get('weekly') or {}).get(k) if period == 'weekly' else market.get(k)
        item = raw_item if isinstance(raw_item, dict) else {}
        state = market_row_state(item, period, day)
        row_states[k] = {'status': state, 'period': period, 'source': item.get('source'),
                         'source_symbol': item.get('source_symbol'),
                         'as_of': item.get('session_end') if period == 'weekly' else item.get('session_date'),
                         'change': item.get('change') if state == 'available_dated' else None}
    available = [k for k in expected if row_states[k]['status'] == 'available_dated']
    finance = [c for c in chapters if c['id'] not in ('crypto', 'close')]
    heard = set(k for c in finance for s in split_sentences(c['text']) if PERCENT.search(s) for k in _assets(s))
    words = sum(len(c['text'].split()) for c in finance)
    crypto_words = sum(len(c['text'].split()) for c in chapters if c['id'] == 'crypto')
    news = ' '.join(c['text'] for c in finance if c['id'] in ('notizie', 'geopolitica'))
    institutional_covered = sorted({r['source'] for r in institutionals if source_mentioned(r['source'], news)})
    flags = []
    if words < WORD_TARGETS[kind][0]: flags.append('finance_below_target')
    if words > WORD_TARGETS[kind][1]: flags.append('finance_above_target')
    if crypto_words < CRYPTO_WORD_TARGET[0]: flags.append('crypto_below_target')
    if set(available) - heard: flags.append('available_market_coverage_gap')
    if len(available) < len(expected): flags.append('market_data_incomplete')
    if kind == 'monday' and not institutionals: flags.append('institutional_reports_unavailable')
    if kind == 'sunday' and not week_news: flags.append('weekly_news_unavailable')
    if kind != 'sunday' and not stories: flags.append('news_evidence_unavailable')
    if kind == 'sunday' and sentiment_observed < 2: flags.append('weekly_sentiment_insufficient')
    if kind == 'sunday' and not upcoming_events(market, day): flags.append('weekly_agenda_unavailable')
    attribution_sentences = [s for s in split_sentences(news) if any(source_mentioned(r['source'], s) for r in institutionals)]
    if kind == 'monday' and institutionals and len(attribution_sentences) < 2: flags.append('institutional_context_below_target')
    if kind == 'monday' and {r['source'] for r in institutionals} - set(institutional_covered):
        flags.append('institutional_report_coverage_gap')
    if kind == 'sunday' and week_news and not any(source_mentioned(r['source'], news) for r in week_news):
        flags.append('weekly_news_coverage_gap')
    if kind in ('saturday', 'sunday') and not etf_weekly: flags.append('weekly_etf_unavailable')
    expected_stories = week_news[:4] if kind == 'sunday' else stories[:3]
    story_sources = sorted({r['source'] for r in expected_stories if source_mentioned(r['source'], news)})
    if expected_stories and not story_sources:
        flags.append('news_coverage_gap')
    elif len(story_sources) < len({r['source'] for r in expected_stories}):
        flags.append('news_attribution_partial')
    return {'version': VERSION, 'edition': kind, 'status': 'partial' if flags else 'coverage_checks_passed',
            'finance_words': words, 'crypto_words': crypto_words, 'finance_target': list(WORD_TARGETS[kind]),
            'crypto_target': list(CRYPTO_WORD_TARGET), 'max_audio_duration_ms': MAX_AUDIO_MS, 'available_market_keys': available, 'market_evidence': row_states,
            'market_keys_without_valid_dated_data': [k for k in expected if k not in available],
            'market_keys_not_narrated': sorted(set(available) - heard),
            'story_candidates': [{k: r[k] for k in ('source', 'published_at', 'url', 'evidence_id')} for r in (week_news if kind == 'sunday' else stories)],
            'institutional_candidates': [{k: r[k] for k in ('source', 'published_at', 'url', 'evidence_id')} for r in institutionals], 'institutional_sources_mentioned': institutional_covered, 'news_sources_mentioned': story_sources,
            'week_sentiment_observations': sentiment_observed, 'week_ahead_events_available': len(upcoming_events(market,day)),
            'week_ahead_official_sources': [{'date': raw, 'event': labels[0], 'source': source}
                for raw, labels, source in JANUARY_2027_EVENTS if day <= datetime.fromisoformat(raw).date() <= day + timedelta(days=7)]
                + [{"date": d.isoformat(), "event": labels[0], "source": source} for d, labels, source in known_events(market, day)],
            'source_context_recovered': list(recovered_sources), 'source_context_recovered_ids': list(recovered_evidence_ids),
            'story_coverage_signals': [{'evidence_id': r['evidence_id'],
                'status': 'source_backed_fallback' if r['evidence_id'] in recovered_evidence_ids else
                          'source_mentioned_not_article_certified' if source_mentioned(r['source'], news) else 'source_not_mentioned'}
                  for r in expected_stories],
            'flags': flags, 'limitations': 'Coverage and attribution signals only; not independent fact-checking or proof of causality.'}

# Calendar labels are a presentation mapping, not a calendar or forecast source.
_AGENDA_LABELS = {
    'cpi': ('inflazione e inflazione di fondo USA', 'US consumer inflation and core CPI'),
    'core_cpi': ('inflazione e inflazione di fondo USA', 'US consumer inflation and core CPI'),
    'nfp': ('occupazione e disoccupazione USA', 'US employment and unemployment'),
    'unemployment': ('occupazione e disoccupazione USA', 'US employment and unemployment'),
    'pce_core': ('inflazione PCE di fondo statunitense', 'US core PCE inflation'),
    'gdp': ('PIL statunitense', 'US GDP'),
    'fed_funds': ('riunione della Federal Reserve', 'Federal Reserve meeting'),
    'cpi_eu': ('inflazione dell’Eurozona', 'Eurozone inflation'),
    'gdp_eu': ('PIL dell’Eurozona', 'Eurozone GDP'),
    'unemployment_eu': ('disoccupazione dell’Eurozona', 'Eurozone unemployment'),
    'ecb_rate': ('riunione della BCE', 'ECB meeting'),
    'ecb_refi': ('riunione della BCE', 'ECB meeting'),
    'ecb_deposit_rate': ('riunione della BCE', 'ECB meeting'),
    'Vendite al dettaglio USA': ('vendite al dettaglio USA', 'US retail sales'),
    'PPI USA': ('prezzi alla produzione USA', 'US producer prices'),
    'Fiducia consumatori (Univ. Michigan)': ('fiducia dei consumatori USA', 'US consumer confidence'),
    'JOLTS (posti vacanti USA)': ('posti vacanti USA', 'US job openings'),
    'Nuovi cantieri USA': ('nuovi cantieri USA', 'US new residential construction'),
}


# Small January 2027 bridge verified from official calendars on 28 Dec 2026.
# These known appointments do not certify completeness of any other date.
JANUARY_2027_EVENTS = (
    ('2027-01-05', _AGENDA_LABELS['JOLTS (posti vacanti USA)'], 'https://www.bls.gov/schedule/2027/01_sched_list.htm'),
    ('2027-01-06', ('stima preliminare dell’inflazione dell’Eurozona', 'Eurozone flash inflation estimate'), 'https://ec.europa.eu/eurostat/web/products-euro-indicators/w/2-17122026-ap'),
    ('2027-01-08', _AGENDA_LABELS['nfp'], 'https://www.bls.gov/schedule/news_release/empsit.htm'),
    ('2027-01-13', _AGENDA_LABELS['cpi'], 'https://www.bls.gov/schedule/news_release/cpi.htm'),
    ('2027-01-28', _AGENDA_LABELS['gdp'], 'https://www.bea.gov/news/schedule/next-year'),
    ('2027-01-28', _AGENDA_LABELS['pce_core'], 'https://www.bea.gov/news/schedule/next-year'),
)


def upcoming_events(market, today):
    from datetime import date
    events = set()
    def add(key, raw):
        labels = _AGENDA_LABELS.get(key)
        if not labels: return
        try: d = date.fromisoformat(str(raw))
        except (ValueError, TypeError): return
        if key == 'cpi_eu' and d.isoformat() == '2027-01-06':
            labels = JANUARY_2027_EVENTS[1][1]
        if today <= d <= today + timedelta(days=7):
            events.add((d, labels))
    for calendar in ('macro_calendar', 'macro_calendar_eu'):
        for key, card in (market.get(calendar) or {}).items():
            if isinstance(card, dict): add(key, card.get('next_release') or card.get('next_meeting'))
    for item in market.get('fred_week_ahead') or []:
        if isinstance(item, dict): add(item.get('label'), item.get('date'))
    for raw, labels, _source in JANUARY_2027_EVENTS:
        d = date.fromisoformat(raw)
        if today <= d <= today + timedelta(days=7): events.add((d, labels))
    events.update((d, labels) for d, labels, _ in known_events(market, today))
    return sorted(events)


def append_agenda(italian, english, market, today, sunday=False):
    """Use at most 4 dated future entries, never certify an empty calendar."""
    from audio_chapters import MONTHS_IT, MONTHS_EN, TITLES
    it, en = [dict(c) for c in italian], [dict(c) for c in english]
    macro = [next((c for c in cs if c['id'] == 'macro'), None) for cs in (it, en)]
    rows = upcoming_events(market, today)
    # A same-day central-bank minutes event is important even if other events fill the cap.
    policy_rows = {(d, labels) for d, labels, _ in known_events(market, today)}
    rows.sort(key=lambda r: (r[0], r not in policy_rows, r[1]))
    if any(d == today for d, _ in rows):
        no_release = r"\b(?:nessun\w*|non ci sono|assenza di|no|there are no|nothing)\b[^.]{0,60}?\b(?:dat[oi]|rilasci\w*|release\w*|pubblicazion\w+|agenda|calendar\w*|data)\b"
        for c in macro:
            if c:
                c['text'] = ' '.join(sentence for sentence in split_sentences(c['text']) if not re.search(no_release, sentence, re.I))
    if policy_rows:
        minutes_pattern = r'\b(?:verbal[ei]|minutes)\b[^.!?]{0,80}\b(?:Fed|FOMC|Federal Reserve)\b|\b(?:Fed|FOMC|Federal Reserve)\b[^.!?]{0,80}\b(?:verbal[ei]|minutes)\b'
        for c in macro:
            if c:
                c['text'] = ' '.join(sentence for sentence in split_sentences(c['text'])
                                     if not re.search(minutes_pattern, sentence, re.I))
    selected = []
    for d, labels in rows:
        # Only skip if the complete dated label appears, not an ambiguous Fed reference.
        if all(c and labels[i].casefold() in c['text'].casefold() for i,c in enumerate(macro)):
            continue
        selected.append((d, labels))
        if len(selected) >= (4 if sunday else 2): break
    if not selected:
        return it, en, False
    for lang, chapters in enumerate((it, en)):
        same_day = [labels[lang] for d, labels in selected if d == today]
        future_items = [(f'{d.day} {MONTHS_IT[d.month-1]}, {labels[0]}' if lang == 0 else
                         f'{MONTHS_EN[d.month-1]} {d.day}, {labels[1]}')
                        for d, labels in selected if d != today]
        today_text = (('In agenda oggi: ' if lang == 0 else "On today's agenda: ")
                      + '; '.join(same_day) + '.') if same_day else ''
        future_text = (('Tra gli appuntamenti indicati dai calendari disponibili: ' if lang == 0
                        else 'Among the events listed in the available calendars: ')
                       + '; '.join(future_items) + '.') if future_items else ''
        original = macro[lang]['text'] if macro[lang] else ''
        text = ' '.join(x for x in (today_text, original, future_text) if x).strip()
        if macro[lang]:
            macro[lang]['text'] = text
        else:
            pos = next((i for i, c in enumerate(chapters) if c['id'] in ('crypto', 'close')), len(chapters))
            chapters.insert(pos, {'id': 'macro', 'title': TITLES['macro'][lang], 'text': text})
    return it, en, True


def market_row_state(item, period, day):
    """Structural provenance of one market row; not independent price validation."""
    from datetime import date
    from numeric_guard import PERCENT
    if not isinstance(item, dict) or not item or item.get('change') in (None, '', 'N/A'):
        return 'missing'
    if item.get('status') == 'unavailable':
        return 'unverified'
    if item.get('change_period') != period or not PERCENT.fullmatch(str(item.get('change')).strip()):
        return 'unverified'
    field = 'session_end' if period == 'weekly' else 'session_date'
    try:
        actual = date.fromisoformat(str(item.get(field)))
    except (ValueError, TypeError):
        return 'undated'
    if actual > day:
        return 'future'
    if day - actual > timedelta(days=7):
        return 'stale'
    if period == 'weekly':
        try: baseline = date.fromisoformat(str(item.get('session_start')))
        except (ValueError, TypeError): return 'undated'
        monday = day - timedelta(days=day.weekday())
        if not (monday <= actual <= monday + timedelta(days=6) and monday - timedelta(days=7) <= baseline < monday):
            return 'unverified'
    return 'available_dated'


def narration_market_view(market, day):
    """Keep raw cards intact; hide stale, future or undated changes from audio guards."""
    view = dict(market)
    for key in ASIA + EQUITIES_WEST + EXTRA_WEST:
        item = market.get(key)
        if isinstance(item, dict) and market_row_state(item, 'vs_previous_close', day) != 'available_dated':
            view[key] = dict(item, change='N/A')
    if 'market_fallbacks' in market:
        view['market_fallbacks'] = {key: item for key, item in (market.get('market_fallbacks') or {}).items()
                                    if isinstance(item, dict) and item.get('as_of') == day.isoformat()}
    weekly = dict(market.get('weekly') or {})
    for key, item in list(weekly.items()):
        if isinstance(item, dict) and market_row_state(item, 'weekly', day) != 'available_dated':
            weekly[key] = dict(item, change='N/A')
    if 'weekly' in market:
        view['weekly'] = weekly
    return view


def append_week_sentiment(italian, english, observations):
    """Use recorded daily labels only, not inferred dates or new sentiment scores."""
    from audio_chapters import TITLES
    labels = {'risk_on': ('propensione al rischio', 'risk-on'), 'risk_off': ('avversione al rischio', 'risk-off'),
              'neutral': ('neutrale', 'neutral')}
    # The archive reader returns sorted observed dates; accept recognised labels only.
    notes = [labels[row.rsplit(': ',1)[-1]] for row in observations if row.rsplit(': ',1)[-1] in labels]
    it, en = [dict(c) for c in italian], [dict(c) for c in english]
    if len(notes)<2:
        return it,en
    targets = [next((c for c in cs if c['id']=='notizie'),None) for cs in (it,en)]
    if all(c and re.search(r'\b(?:sentiment|propensione al rischio|avversione al rischio|risk-on|risk-off)\b',c['text'],re.I) for c in targets):
        return it,en
    first,last = notes[0],notes[-1]
    texts = (f'Nei {len(notes)} briefing disponibili della settimana, il sentiment registrato era {first[0]} all’inizio e {last[0]} nell’ultimo giorno osservato.',
             f'In the {len(notes)} available briefings for the week, recorded market sentiment was {first[1]} at the start and {last[1]} on the last observed day.')
    for i,chapters in enumerate((it,en)):
        if targets[i]:
            targets[i]['text'] += ' ' + texts[i]
        else:
            index=next((k for k,c in enumerate(chapters) if c['id'] in ('macro','crypto','close')),len(chapters))
            chapters.insert(index,{'id':'notizie','title':TITLES['notizie'][i],'text':texts[i]})
    return it,en

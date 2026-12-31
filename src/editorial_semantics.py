"""Conservative final editorial boundary: structured macro facts, not model prose.

The detector is deliberately limited to macro quantities and attributed attacks;
it is not a universal fact checker. Actual macro numbers are rendered in both
languages from the typed calendar cards, without model translation.
"""
from datetime import date
from decimal import Decimal, ROUND_HALF_UP
import re

from audio_chapters import MONTHS_IT, MONTHS_EN, TITLES
from text_normalize import normalize_text, split_sentences

# Canonical source and meaning are coupled to each key, not to a number that
# happens to match another indicator.
US = {
    'cpi': 'CPIAUCNS', 'core_cpi': 'CPILFENS', 'pce_core': 'PCEPILFE',
    'unemployment': 'UNRATE', 'gdp': 'A191RL1Q225SBEA', 'nfp': 'PAYEMS',
}
EU = {'gdp_eu': 'namq_10_gdp', 'cpi_eu': 'prc_hicp_minr', 'unemployment_eu': 'une_rt_m'}
METRIC = re.compile(
    r'\b(?:inflazion\w*|inflation|CPI|IPCA|HICP|PCE|PIL|GDP|NFP|payrolls?|'
    r'disoccupazion\w*|unemployment|occupazion\w*|employment|jobless claims|'
    r'sussid\w* di disoccupazione|consumer prices|prezzi al consumo|'
    r'Fed Funds|tass[oi] (?:dei |sui )?depositi|deposit rate|'
    r'tass[oi] (?:della |della banca centrale |di riferimento )?(?:BCE|Fed)|'
    r'(?:ECB|Fed|Federal Reserve) (?:deposit |policy |interest )?rate)\b', re.I)
QUANTITY = re.compile(r'(?<!\w)[+−-]?\d+(?:[.,]\d+)?\s*(?:%|percent\b|per cento\b|'
                      r'punti (?:base|percentuali)|basis points?|percentage points?|bps?\b|'
                      r'mila\b|thousand\b|K\b|posti di lavoro\b|jobs\b)', re.I)
YIELD_UNITS = re.compile(r'\b(?:basis points?|percentage points?|punti base|punti percentuali|bps?|pb)\b', re.I)
YIELD = re.compile(r'\b(?:10Y|Treasury|decennale|ten[- ]year|BTP|Bund)\b', re.I)
ATTACK = re.compile(r'\b(?:attacc\w*|strik\w*|attack\w*|colpit\w*|hit|bombard\w*)\b', re.I)
CLAIM = re.compile(r'\b(?:claim\w*|alleg\w*|purported\w*|rivendic\w*|presunt\w*|'
                   r'dichiar\w+ (?:di aver\w*|attacc\w*)|declared attacks?|said (?:it|they|the group) (?:had|has|have)?)\b', re.I)
# Actor names normally survive translation; this also handles named entities
# such as Houthis/Houthi. The guard does not guess an identity from a generic
# phrase like "militants". Evidence that is ambiguous remains unverified.
STOP = {'the','a','an','on','in','as','of','to','is','are','and','for','from','with','at',
        'claim','claims','claimed','attack','attacks','strike','strikes','hit',
        'facilities','energy','oil','sites','tanker','group','groups','saudi','new'}
def actor_tokens(text):
    return {t.rstrip('s') for t in re.findall(r'\b[A-Z][A-Za-z]{2,}\b', text)
            if t.lower() not in STOP}

def claimed_attacks(sources):
    actors = set()
    for source in sources:
        title = str(source.get('title') or '')
        if CLAIM.search(title) and ATTACK.search(title):
            actors |= {x.casefold() for x in actor_tokens(title)}
    return actors

def _has_actor(sentence, actors):
    tokens = {x.rstrip('s').casefold() for x in re.findall(r'\b[A-Za-z]{3,}\b', sentence)}
    return bool(actors & tokens)

def semantic_issue(sentence, sources=(), *, generated=True):
    sentence = normalize_text(sentence)
    # Generated macro quantities must be rendered from typed cards; don't accept
    # ambiguous country, release period, unit, or "previous vs consensus".
    if generated and METRIC.search(sentence) and QUANTITY.search(sentence):
        return 'unbound_macro_quantity'
    if YIELD.search(sentence) and YIELD_UNITS.search(sentence) and re.search(r'\d', sentence):
        return 'unbound_yield_unit'
    if ATTACK.search(sentence) and _has_actor(sentence, claimed_attacks(sources)) and not CLAIM.search(sentence):
        return 'unbound_attack_modality'
    return None

def clean_generated(text, sources=(), *, generated=True):
    if not isinstance(text, str):
        return text
    return ' '.join(s for s in split_sentences(text) if not semantic_issue(s, sources, generated=generated))

def clean_pair(it, en, sources=(), *, generated=True):
    """Drop affected aligned pairs. If alignment is uncertain, omit both fields."""
    if not isinstance(it, str) or not isinstance(en, str):
        return clean_generated(it, sources, generated=generated), clean_generated(en, sources, generated=generated)
    a, b = split_sentences(it), split_sentences(en)
    bad_a = [semantic_issue(s, sources, generated=generated) for s in a]
    bad_b = [semantic_issue(s, sources, generated=generated) for s in b]
    if not any(bad_a) and not any(bad_b):
        return it, en
    if len(a) != len(b):
        return '', ''
    keep = [(x,y) for x,y,ba,bb in zip(a,b,bad_a,bad_b) if not ba and not bb]
    return tuple(' '.join(p[i] for p in keep) for i in (0,1))

def clean_written(briefing, sources):
    for section, fields in (('sentiment', ('reason_it','reason_en')), ('market_impact_summary', ('it','en'))):
        data = briefing.get(section)
        if isinstance(data, dict):
            pair = clean_pair(*(data.get(k) for k in fields), sources)
            data.update(zip(fields, pair))
    return briefing

def clean_article_modalities(articles):
    # Original titles/snippets remain source text. For generated macro
    # quantities we do not infer country/unit from the number alone. An exact
    # source string remains available; an unsafe translation falls back.
    for a in articles:
        original = {str(a.get('title') or '').strip(), str(a.get('snippet') or '').strip()}
        claim_sensitive = bool(claimed_attacks([a]))
        def unsafe(value):
            if not isinstance(value, str) or value.strip() in original:
                return False
            return any(semantic_issue(s,[a]) or
                       claim_sensitive and ATTACK.search(s) and not CLAIM.search(s)
                       for s in split_sentences(value))
        for fields in (('title_it','title_en'), ('summary_it','summary_en'), ('impact_reason_it','impact_reason_en')):
            if not any(unsafe(a.get(k)) for k in fields):
                continue
            if fields[0].startswith('title'):
                a.update({k:a.get('title','') for k in fields})
            else:
                a.update({k:'' for k in fields})
            a['market_impact']={'direction':'mixed','magnitude':'low','assets_affected':[]}
    return articles

def _number(card, field='value'):
    match = re.fullmatch(r'([+−-]?\d+(?:[.,]\d+)?)%', str(card.get(field,'')).strip())
    return Decimal(match[1].replace('−','-').replace(',','.')) if match else None

def _period(card, today, quarter=False):
    p = str(card.get('reference_period',''))
    try:
        if quarter:
            match = re.fullmatch(r'(\d{4})-Q([1-4])',p)
            if not match: return None
            y,q = map(int, match.groups()); d=date(y,3*q-2,1)
            if not 0 <= (today-d).days <= 230: return None
            ordinal_it=("primo","secondo","terzo","quarto")[q-1]
            ordinal_en=("first","second","third","fourth")[q-1]
            return (f'{ordinal_it} trimestre del {y}',f'{ordinal_en} quarter of {y}')
        match = re.fullmatch(r'(\d{4})-(\d{2})',p)
        if not match: return None
        y,m=map(int,match.groups()); d=date(y,m,1)
        if not 0 <= (today-d).days <= 120: return None
        return (f'{MONTHS_IT[m-1]} {y}',f'{MONTHS_EN[m-1]} {y}')
    except (ValueError,TypeError):
        return None

def _card(md, key, today):
    us = key in US
    card = (md.get('macro_calendar' if us else 'macro_calendar_eu') or {}).get(key) or {}
    if not isinstance(card,dict) or card.get('status')!='released': return None
    if us and (card.get('source_series')!=US[key] or card.get('region') not in (None,'US','USA')): return None
    if not us and (card.get('region') not in ('EU','EA','Eurozone') or card.get('source_series') not in (None,EU[key])): return None
    v = _number(card)
    p = _period(card,today,key in ('gdp','gdp_eu'))
    return (v,p) if v is not None and p else None

def _fmt(v,lang):
    s = format(v.normalize(),'f')
    return (s.replace('.',',') if lang==0 else s)+'%'

def render_macro(md,today):
    """Short, explicit observations. No forecasts, consensus or date invention."""
    out=[[],[]]
    u=_card(md,'unemployment',today)
    c=_card(md,'cpi',today)
    core=_card(md,'core_cpi',today)
    pce=_card(md,'pce_core',today)
    g=_card(md,'gdp',today)
    ge=_card(md,'gdp_eu',today)
    for lang in (0,1):
        if u:
            v,p=u
            out[lang].append(f'A {p[lang]} la disoccupazione negli Stati Uniti era al {_fmt(v,lang)}.' if lang==0 else
                             f'In {p[lang]}, US unemployment was {_fmt(v,lang)}.')
        if c:
            v,p=c
            extra=(f', quella di fondo al {_fmt(core[0],lang)}' if lang==0 else f', core CPI {_fmt(core[0],lang)}') if core and core[1]==p else ''
            out[lang].append(f'Inflazione USA a {p[lang]}: {_fmt(v,lang)} su base annua{extra}.' if lang==0 else
                             f'US inflation in {p[lang]}: {_fmt(v,lang)} year on year{extra}.')
        if pce:
            v,p=pce
            out[lang].append(f'Il PCE di fondo USA a {p[lang]} era al {_fmt(v,lang)} annuo.' if lang==0 else
                             f'US core PCE in {p[lang]} was {_fmt(v,lang)} year on year.')
        if g:
            v,p=g
            direction=('aumentato' if v>=0 else 'diminuito') if lang==0 else ('rose' if v>=0 else 'fell')
            qoq=((Decimal(1)+v/100)**(Decimal(1)/4)-1)*100 if v > -100 else None
            equivalent=''
            if qoq is not None and ge and ge[1]==p:
                equiv=_fmt(qoq.quantize(Decimal('0.1'),rounding=ROUND_HALF_UP),lang)
                equivalent=f' (circa {equiv} sul trimestre)' if lang==0 else f' (about {equiv} quarter on quarter)'
            out[lang].append(f'Nel {p[lang]} il PIL USA è {direction} del {_fmt(abs(v),lang)} a ritmo annualizzato{equivalent}.' if lang==0 else
                             f'In {p[lang]}, US GDP {direction} {_fmt(abs(v),lang)} at an annualized rate{equivalent}.')
        if ge:
            v,p=ge
            direction=('aumentato' if v>=0 else 'diminuito') if lang==0 else ('rose' if v>=0 else 'fell')
            out[lang].append(f'Nel {p[lang]} il PIL dell’Eurozona è {direction} {"dello" if abs(v)<1 else "del"} {_fmt(abs(v),lang)} sul trimestre precedente.'  if lang==0 else
                             f'In {p[lang]}, Eurozone GDP {direction} {_fmt(abs(v),lang)} from the preceding quarter.')
        # Only a genuinely observed, dated policy level, never the default/manual
        # undated fallback. The policy card is separate from announcement dates.
        for region,key in (('macro_calendar','fed_funds'),('macro_calendar_eu','ecb_rate')):
            card=(md.get(region) or {}).get(key) or {}
            try:
                obs=date.fromisoformat(str(card.get('observed_on')))
                valid=card.get('status')=='released' and 0 <= (today-obs).days <= 14
            except (TypeError,ValueError):
                valid=False
            if not valid: continue
            if key=='fed_funds':
                bounds=re.fullmatch(r'(\d+(?:[.,]\d+)?)%\s*[-–]\s*(\d+(?:[.,]\d+)?)%',str(card.get('value','')))
                if not bounds: continue
                lo,hi=(Decimal(x.replace(',','.')) for x in bounds.groups())
                if lo>hi: continue
                out[lang].append(f'Intervallo dei tassi Fed: da {_fmt(lo,lang)} a {_fmt(hi,lang)}.' if lang==0 else
                                 f'Fed target range: {_fmt(lo,lang)} to {_fmt(hi,lang)}.')
            else:
                v=_number(card)
                if v is None: continue
                out[lang].append(f'Tasso sui depositi BCE: {_fmt(v,lang)}.' if lang==0 else
                                 f'ECB deposit rate: {_fmt(v,lang)}.')
    return tuple(' '.join(x) for x in out)

def finalize_chapters(italian,english,md,today,sources,*,jobless_today=False):
    """Last semantic boundary before deterministic agenda/market gates.

    Remove generated macro prose even if both languages agree; re-render from
    the raw values. Other suspect sentences are omitted in aligned pairs.
    """
    left,right=[],[]
    macro=render_macro(md,today)
    # Same-day claims appointment comes from official holiday-aware agenda.
    if jobless_today:
        macro=('In agenda oggi: le richieste settimanali di sussidi di disoccupazione USA. '+macro[0],
               'On today’s agenda: US weekly initial jobless claims. '+macro[1])
    inserted=False
    for a,b in zip(italian,english):
        if a['id']!=b['id']: raise ValueError('chapter_alignment')
        cid=a['id']
        if cid=='macro':
            if macro[0].strip():
                left.append(dict(a,text=macro[0].strip()));right.append(dict(b,text=macro[1].strip()));inserted=True
            continue
        x,y=clean_pair(a['text'],b['text'],sources)
        # Repeated close/agenda lines go away rather than repeat a data point.
        if cid=='close' and jobless_today:
            def trim(t): return ' '.join(s for s in split_sentences(t) if not re.search(r'jobless claims|sussid\w* di disoccupazione',s,re.I))
            x,y=trim(x),trim(y)
        if x.strip() and y.strip():
            left.append(dict(a,text=x));right.append(dict(b,text=y))
    if len(italian)!=len(english): raise ValueError('chapter_alignment')
    if not inserted and macro[0].strip():
        pos=next((i for i,c in enumerate(left) if c['id'] in ('crypto','close')),len(left))
        for lang,seq in enumerate((left,right)):
            seq.insert(pos,{'id':'macro','title':TITLES['macro'][lang],'text':macro[lang].strip()})
    if not any(c['id']=='close' for c in left):
        for i,seq in enumerate((left,right)):
            seq.append({'id':'close','title':TITLES['close'][i],
                        'text':('Grazie per l’attenzione e a domani.','Thank you for listening and see you tomorrow.')[i]})
    return left,right

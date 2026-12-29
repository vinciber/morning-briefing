"""Conservative source-bound guard for quantitative import/export claims.

This is deliberately not a general entailment checker. A matching number alone
never proves a trade statistic: require a single explicit metric, direction,
unit, period and geography in one source sentence; ambiguous claims are omitted.
No external inference or network calls.
"""
from dataclasses import dataclass
from decimal import Decimal
import re
from text_normalize import normalize_text, split_sentences

_TRADE = re.compile(r'\b(?:import(?:s|ed|ing|ation[s]?)?|importazion[ei]|importat[oaie]|export(?:s|ed|ing|ation[s]?)?|esportazion[ei]|esportat[oaie])\b', re.I)
_UNIT = r'(?:percentage\s+points?|percent\s+points?|punt[oi]\s+percentual[ei]|basis\s+points?|punt[oi]\s+base|bps\b|%|per\s*cento\b|per\s*cent\b|percent\b)'
_NUMBER = re.compile(r'(?<![\w.,])([+\-]?\d+(?:[.,]\d+)?)\s*(' + _UNIT + ')', re.I)
_UNIT_ONLY = re.compile(_UNIT, re.I)
_PRICE = re.compile(r'\b(?:prices?|prezz[oi]|costs?|cost[oi])\b', re.I)
_VOLUME = re.compile(r'\b(?:volumes?|volum[ei]|quantit[ày]|quantities|physical volumes?)\b', re.I)
_VALUE = re.compile(r'\b(?:values?|valor[ei]|spending|spesa)\b', re.I)
# Metric must belong to the trade noun, not merely appear elsewhere in the sentence.
_TRADE_WORD = r'(?:import(?:s|ed|ing|ation[s]?)?|importazion[ei]|importat[oaie]|export(?:s|ed|ing|ation[s]?)?|esportazion[ei]|esportat[oaie])'
_METRIC_WORDS = {'price':r'(?:prices?|prezz[oi]|costs?|cost[oi])', 'volume':r'(?:volumes?|volum[ei]|quantit[ày]|quantities)', 'value':r'(?:values?|valor[ei]|spending|spesa)'}
_METRIC_BIND = {k:re.compile(r'\b(?:' + _TRADE_WORD + r'\s+(?:(?:goods|merchandise|physical)\s+)?' + term + r'|' + term + r'\s+(?:(?:of|for|on|delle|degli|dei|della|del|all[’\']?)\s*|(?:goods|merchandise|beni|merci)\s+){0,3}' + _TRADE_WORD + r')\b',re.I) for k,term in _METRIC_WORDS.items()}
_BOUND_WORDS = {'upper':r'\b(?:up to|at most|fino a|al massimo)\b','lower':r'\b(?:at least|almeno)\b','greater':r'\b(?:more than|over|oltre|più di)\s*$', 'less':r'\b(?:less than|under|meno di)\s*$'}
_MONTHS = (('january','gennaio'),('february','febbraio'),('march','marzo'),('april','aprile'),('may','maggio'),('june','giugno'),('july','luglio'),('august','agosto'),('september','settembre'),('october','ottobre'),('november','novembre'),('december','dicembre'))
_QUARTERS = (('first','primo'),('second','secondo'),('third','terzo'),('fourth','quarto'))

def _reference(text):
    refs=set()
    for i,words in enumerate(_MONTHS,1):
        # Month name after a date preposition; avoid modal English "may".
        if re.search(r'\b(?:in|for|during|a|ad|nel|nello|del|di|a partire da)\s+(?:'+'|'.join(words)+r')\b', text,re.I): refs.add(('month',i))
    for i,words in enumerate(_QUARTERS,1):
        if re.search(r'\b(?:Q'+str(i)+r'|(?:'+'|'.join(words)+r') (?:quarter|trimestre))\b',text,re.I): refs.add(('quarter',i))
    for m in re.finditer(r'\b(?:19|20)\d{2}\b',text): refs.add(('year',int(m[0])))
    return tuple(sorted(refs))

_UP = re.compile(r'\b(?:risen|rise[sn]?|rose|rising|grew|grow\w*|grown|increas\w*|climb\w*|jump\w*|aument\w*|crescit\w*|cresciut\w*|cresc\w*|salit\w*|sale|salgono|rialz\w*)\b', re.I)
_DOWN = re.compile(r'\b(?:fall\w*|fell|fallen|decreas\w*|declin\w*|drop\w*|shrank|contract\w*|cal(?:o|a|ano|at[oaie]|are)|diminuit\w*|diminuisc\w*|ridott\w*|sces\w*|scend\w*)\b', re.I)
_FLAT = re.compile(r'\b(?:unchanged|flat|stable|invariat\w*|stabil[ei])\b', re.I)
_FORECAST = re.compile(r'\b(?:forecast\w*|expect\w*|project(?:ed|ion[s]?)|could|may|might|would|will|previst\w*|preved\w*|stimat\w*|atteso|attes[aei]|potrebb\w*|dovrebb\w*)\b', re.I)
_NEGATIVE = re.compile(r'\b(?:not|no|never|non|mai|nessun\w*)\b|n[’\']t\b', re.I)
_APPROX = re.compile(r'\b(?:about|around|approximately|roughly|circa|all.incirc[a])\b', re.I)
_PERIODS = {
    'yoy': r'\b(?:year[- ]on[- ]year|year[- ]over[- ]year|yoy|annual(?:ly| rate)?|annuo|annua|annui|annue|su base annua|rispetto all.anno precedente|annuale)\b',
    'mom': r'\b(?:month[- ]on[- ]month|month[- ]over[- ]month|mom|monthly|mensil[ei]|su base mensile|rispetto al mese precedente)\b',
    'qoq': r'\b(?:quarter[- ]on[- ]quarter|quarter[- ]over[- ]quarter|qoq|quarterly|trimestral[ei]|su base trimestrale)\b',
    'cumulative': r'\b(?:cumulativ\w*|in total|complessivamente|nel complesso)\b',
}
_WORDS = {'one':1,'uno':1,'un':1,'una':1,'two':2,'due':2,'three':3,'tre':3,'four':4,'quattro':4,'five':5,'cinque':5,'six':6,'sei':6,'seven':7,'sette':7,'eight':8,'otto':8,'nine':9,'nove':9,'ten':10,'dieci':10,'eleven':11,'undici':11,'twelve':12,'dodici':12}
_DURATION = re.compile(r'\b(?:for|over|in|during|per|durante|negli ultimi|nelle ultime)\s+(\d+|' + '|'.join(_WORDS) + r')\s+(?:(consecutive|successive)\s+)?(months?|mes[ei]|weeks?|settiman[ae]|quarters?|trimestr[ei]|years?|ann[oi])(?:\s+(consecutiv\w*|di fila))?\b', re.I)
_GEOS = {
    'eurozone': r'eurozone|euro area|eurozona|area euro',
    'eu': r'european union|unione europea|(?-i:EU|UE)',
    'europe': r'european|europe|europ[ae]|europe[oaie]',
    'china': r'china|chinese|cina|cines[ei]',
    'us': r'united states|(?-i:U\.S\.|USA|US)|stati uniti|statunitens[ei]|american[oaie]?|americani',
    'uk': r'united kingdom|(?-i:UK)|regno unito|britannic[oaie]|british',
    'japan': r'japan|japanese|giappone|giappones[ei]',
    'germany': r'germany|german|germania|tedesc[oahei]+',
    'italy': r'italy|italian|italia|italian[oaie]',
    'canada': r'canada|canadian|canades[ei]',
    'mexico': r'mexico|mexican|messico|messican[oaie]',
    'india': r'india|indian|indian[oaie]',
    'france': r'france|french|francia|frances[ei]',
    'spain': r'spain|spanish|spagna|spagnol[oaie]',
    'brazil': r'brazil|brazilian|brasile|brasilian[oaie]',
    'russia': r'russia|russian|russ[oaie]',
    'korea': r'south korea|south korean|corea del sud|sudcorean[oaie]',
    'australia': r'australia|australian|australian[oaie]',
    'turkey': r'turkey|turkish|turchia|turc[oahei]+',
}
_GEO_PATTERN = re.compile(r'(?<!\w)(?:' + '|'.join(f'(?P<{k}>{v})' for k,v in _GEOS.items()) + r')(?!\w)', re.I)
_LABELS = {'eurozone':('dell’Eurozona','Eurozone'), 'eu':('dell’Unione europea','EU'), 'europe':('dell’Europa','European'),
           'china':('della Cina','Chinese'), 'us':('degli Stati Uniti','US'), 'uk':('del Regno Unito','UK'),
           'japan':('del Giappone','Japanese'), 'germany':('della Germania','German'), 'italy':('dell’Italia','Italian'),
           'canada':('del Canada','Canadian'), 'mexico':('del Messico','Mexican'), 'india':('dell’India','Indian')}
_FROM = {'china':'dalla Cina','us':'dagli Stati Uniti','eurozone':'dall’Eurozona','eu':'dall’Unione europea','europe':'dall’Europa','uk':'dal Regno Unito','japan':'dal Giappone','germany':'dalla Germania','italy':'dall’Italia','canada':'dal Canada','mexico':'dal Messico','india':'dall’India'}
_EN_COUNTRY = {'china':'China','us':'the United States','eurozone':'the Eurozone','eu':'the EU','europe':'Europe','uk':'the United Kingdom','japan':'Japan','germany':'Germany','italy':'Italy','canada':'Canada','mexico':'Mexico','india':'India'}
_PARTNER = re.compile(r'\b(?:from|to|da|dalla|dalle|dal|dall[’\']|dagli|verso|destinat[oaie] a)\s*(?:(?:the|il|lo|la|i|gli|le)\s+)?$', re.I)

@dataclass(frozen=True)
class TradeClaim:
    trade: str
    metric: str
    direction: str
    value: Decimal
    unit: str
    periods: tuple
    durations: tuple
    approx: bool
    forecast: bool
    geo: tuple
    bounds: tuple
    reference: tuple


def relevant(sentence):
    return bool(_TRADE.search(sentence) and _UNIT_ONLY.search(sentence))


def _duration(m):
    word = m[1].lower()
    count = int(word) if word.isdigit() else _WORDS[word]
    unit = m[3].lower()
    kind = ('month' if unit.startswith(('month','mes')) else 'week' if unit.startswith(('week','settim')) else 'quarter' if unit.startswith(('quarter','trimestr')) else 'year')
    return count, kind, bool(m[2] or m[4])


def trade_claim(sentence):
    text = normalize_text(sentence)
    if not relevant(text):
        return None
    trades = {'import' if m[0].lower().startswith('import') else 'export' for m in _TRADE.finditer(text)}
    numbers = list(_NUMBER.finditer(text))
    # Reject ranges, multiple statistics, negation and competing directions.
    if len(trades) != 1 or len(numbers) != 1 or len(list(_UNIT_ONLY.finditer(text))) != 1 or _NEGATIVE.search(text):
        return None
    trade = next(iter(trades))
    metrics = [k for k,p in _METRIC_BIND.items() if p.search(text)]
    mentioned_metrics = [k for k,p in [('price',_PRICE),('volume',_VOLUME),('value',_VALUE)] if p.search(text)]
    if len(metrics)>1 or set(metrics) != set(mentioned_metrics):
        return None  # detached metric or multiple measures: no safe binding
    metric = metrics[0] if metrics else 'unspecified'
    n = numbers[0]
    # "from 5 to 10%" and "between 5 and 10%" are not single changes.
    if re.search(r'\d+(?:[.,]\d+)?\s*(?:to|and|a|e|[-–])\s*$', text[:n.start()], re.I):
        return None
    value = Decimal(n[1].replace(',','.'))
    directions = [k for k,p in [('up',_UP),('down',_DOWN),('flat',_FLAT)] if p.search(text)]
    if len(directions)!=1 or (value<0 and directions[0]!='down') or (n[1].startswith('+') and directions[0]!='up') or (directions[0]=='flat' and value!=0):
        return None
    unit_text = n[2].lower()
    unit = 'bp' if re.search(r'basis|base|bps',unit_text) else 'pp' if re.search(r'point|punt',unit_text) else 'percent'
    geos = list(_GEO_PATTERN.finditer(text))
    # Use the known partner role only if unambiguous. Europe is not Eurozone.
    partners = {m.lastgroup for m in geos if _PARTNER.search(text[:m.start()])}
    owners = {m.lastgroup for m in geos if not _PARTNER.search(text[:m.start()])}
    if len(partners)>1 or len(owners)>1 or partners & owners:
        return None
    geo = (next(iter(owners),''),next(iter(partners),''))
    # No geographic actor: avoid treating two unrecognised countries as equal.
    if not geo[0]:
        return None
    # If a geographically directed phrase has an unrecognised partner, do
    # not let it be mistaken for an aggregate claim without a partner.
    for link in re.finditer(r'\b(?:from|to|da|dalla|dalle|dal|dagli|verso)\s+(?:(?:the|il|lo|la|i|gli|le)\s+)?(?=[A-ZÀ-Ü])',text):
        if link.start() < _TRADE.search(text).end() or re.search(r'\baccording\s*$',text[:link.start()],re.I):
            continue
        if not any(m.start()==link.end() for m in geos):
            return None
    return TradeClaim(trade,metric,directions[0],abs(value),unit,
                      tuple(k for k,p in _PERIODS.items() if re.search(p,text,re.I)),
                      tuple(_duration(m) for m in _DURATION.finditer(text)),bool(_APPROX.search(text)),bool(_FORECAST.search(text)),geo,
                      tuple(k for k,p in _BOUND_WORDS.items() if re.search(p,text[:n.start()],re.I)),_reference(text))


def source_claims(article):
    # Do not concatenate headlines and snippets to create a fictional sentence.
    for key in ('title','snippet'):
        for sentence in split_sentences(str(article.get(key) or '')):
            if claim := trade_claim(sentence):
                yield claim


def _matched_sources(sentence, articles):
    from editorial_policy import source_mentioned
    # Explicit known attribution limits evidence. Otherwise require unique matching evidence.
    mentioned = [a for a in articles if a.get('source') and source_mentioned(a['source'],sentence)]
    if mentioned:
        return mentioned
    if re.search(r'\b(?:according to|secondo|stando a quanto riportato da|as reported by)\b', sentence, re.I):
        return []  # unknown attribution is not evidence
    return articles


def trade_issue(sentence, articles):
    if not relevant(sentence):
        return False
    candidate = trade_claim(sentence)
    if candidate is None:
        return True
    by_identity = {}
    for article in _matched_sources(sentence,articles):
        identity = (article.get('source',''), article.get('url') or article.get('title',''))
        by_identity.setdefault(identity, []).append(frozenset(source_claims(article)))
    matches = [identity for identity, rows in by_identity.items()
               if len(set(rows)) == 1 and candidate in rows[0]]
    return len(matches) != 1


def trade_parity(it,en):
    def signatures(text):
        claims = [trade_claim(s) for s in split_sentences(text) if relevant(s)]
        return None if any(c is None for c in claims) else claims
    left,right=signatures(it),signatures(en)
    return left is not None and right is not None and left == right


def _source_replacement(sentence, articles):
    """Recover a single verified observed YoY import-price statement, not arbitrary prose.

    This restricted grammar preserves every evidenced qualifier. Do not repair
    numerical/period/partner changes by guessing what the writer intended.
    """
    candidate = trade_claim(sentence)
    if candidate is None or candidate.forecast:
        return None
    from editorial_policy import source_mentioned
    matches = set()
    for article in articles:
        source = article.get('source','')
        if not source or not source_mentioned(source,sentence):
            continue
        for claim in source_claims(article):
            owner,partner=claim.geo
            if (claim.trade=='import' and claim.metric=='price' and claim.direction in ('up','down') and claim.unit=='percent'
                and claim.periods==('yoy',) and len(claim.durations)==1 and claim.durations[0][1:] == ('month',True)
                and owner in _LABELS and partner in _FROM and not claim.forecast and not claim.bounds and not claim.reference
                and candidate.trade==claim.trade and candidate.value==claim.value and candidate.unit==claim.unit
                and candidate.direction==claim.direction and candidate.periods==claim.periods
                and candidate.durations==claim.durations and candidate.bounds==claim.bounds and candidate.reference==claim.reference and candidate.geo[1]==partner
                and candidate.geo[0] in (owner,'europe' if owner=='eurozone' else owner)):
                matches.add((claim,source.split(' (')[0]))
    if len(matches)!=1:
        return None
    claim,source=next(iter(matches))
    if not re.fullmatch(r"[\w .&'’\-]+",source):
        return None
    owner,partner=claim.geo
    value=format(claim.value,'f'); count=claim.durations[0][0]
    approx_it='circa ' if claim.approx else ''; approx_en='about ' if claim.approx else ''
    direction_it='sono aumentati' if claim.direction=='up' else 'sono diminuiti'
    direction_en='have risen' if claim.direction=='up' else 'have fallen'
    lead = 'Secondo il Financial Times' if source == 'Financial Times' else f'Secondo quanto riportato da {source}'
    return (f'{lead}, i prezzi delle importazioni {_LABELS[owner][0]} {_FROM[partner]} {direction_it} di {approx_it}il {value.replace(".",",")}% su base annua per {count} mesi consecutivi.',
            f'According to {source}, {_LABELS[owner][1]} import prices from {_EN_COUNTRY[partner]} {direction_en} {approx_en}{value}% year on year for {count} consecutive months.')


def clean_trade_text(text, articles, *, recover=False):
    """Return text and count of rejected sentences. Recovery is audited again."""
    kept=[]; rejected=0
    for sentence in split_sentences(text):
        if not trade_issue(sentence, articles):
            kept.append(sentence); continue
        rejected+=1
        replacement=_source_replacement(sentence,articles) if recover else None
        if replacement and not trade_issue(replacement[0],articles) and replacement[0] not in kept:
            kept.append(replacement[0])
    return ' '.join(kept),rejected


def guard_trade_articles(articles):
    for a in articles:
        for field in ('title_it','title_en','summary_it','summary_en'):
            text=a.get(field)
            if not isinstance(text,str):
                continue
            cleaned, rejected = clean_trade_text(text,[a])
            if rejected:
                if field.startswith('title'):
                    a[field]=a.get('title','')  # original title retained, never invent a translation
                else:
                    a[field]=cleaned or ('Consulta l’articolo originale per i dettagli.' if field.endswith('_it') else 'See the original article for details.')
    return articles

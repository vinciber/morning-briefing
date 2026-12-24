"""Deterministic checks on central bank claims and investment advice.

A sentence that says a central bank decided, or is expected to decide, on rates
must be supported by a source sentence (or an official policy value) with the
same bank, direction and modality. Unsupported sentences are removed: this is a
narrow guard against known failure modes, not a general fact checker.
"""
import re

from text_normalize import normalize_text, split_sentences

BANKS = {
    'ecb': r'BCE|ECB|Banca centrale europea|European Central Bank|Eurotower',
    'fed': r'Fed|Federal Reserve|FOMC',
    'boe': r"BoE|Bank of England|Banca d['’]Inghilterra",
    'boj': r'BoJ|Bank of Japan|Banca del Giappone',
    'boi': r"Banca d['’]Italia|Bank of Italy|Bankitalia",
    'snb': r'SNB|Banca nazionale svizzera|Swiss National Bank',
    'pboc': r"PBoC|Banca popolare cinese|People['’]s Bank of China",
}
RATES = r'\b(?:tass[oi]|rates?|costo del denaro|borrowing costs?)\b'
ACTIONS = {
    'up': r'\b(?:alz\w+|aument\w+|rialz\w+|rais\w+|hik\w+|increas\w+|lift\w*)\b',
    'down': r'\b(?:tagli\w*|abbass\w+|ridu\w+|cut\w*|lower\w*|reduc\w+)\b',
    'hold': r'\b(?:invariat\w+|fermi?|senza variazioni|manten\w+|mantien\w+|lasciat\w+|'
            r'hold\w*|held|unchanged|kept|keeps?|steady|pause\w*)\b',
}
FORECAST = (r'\b(?:attes[oaie]|attende\w*|aspettativ\w+|aspetta\w*|prevision\w+|preved\w+|scenario|'
            r'potrebbe\w*|potrà|dovrebbe\w*|ipotesi|probabil\w+|stima\w*|scommett\w+|avrebbe|'
            r'expect\w*|could|may|might|would|forecast\w*|seen|likely|bets?|pricing|'
            r'(?:alzer|aumenter|taglier|abbasser|ridurr|manterr|lascer)\w*|will|'
            r'to (?:raise|hike|cut|lower|hold|keep))(?!\w)')
ADVICE = (r'\b(?:consigliabile|consigliamo|vi consiglio|conviene (?:comprare|vendere|investire)|'
          r'è il momento di (?:comprare|vendere)|rivedere le (?:strategie|posizioni|allocazioni)|'
          r'it is advisable|we recommend|you should (?:buy|sell|review|consider)|'
          r'time to (?:buy|sell)|review (?:your )?allocation)\b')


def claims(sentence):
    """Return {(bank, direction, modality)} for rate statements in a sentence."""
    sentence = normalize_text(sentence)
    banks = [key for key, names in BANKS.items()
             if re.search(r'(?<!\w)(?:' + names + r')(?!\w)', sentence, re.I)]
    if not banks or not re.search(RATES, sentence, re.I):
        return set()
    directions = [d for d, pattern in ACTIONS.items() if re.search(pattern, sentence, re.I)]
    modality = 'forecast' if re.search(FORECAST, sentence, re.I) else 'decision'
    return {(bank, direction, modality) for bank in banks for direction in directions}


def _number(value):
    match = re.search(r'\d+(?:[.,]\d+)?', str(value or ''))
    return float(match[0].replace(',', '.')) if match else None


def official_claims(market):
    """Decisions provable from the official policy rate cards."""
    supported = set()
    for bank, calendar, key in (('ecb', 'macro_calendar_eu', 'ecb_rate'),
                                ('fed', 'macro_calendar', 'fed_funds')):
        card = (market.get(calendar) or {}).get(key) or {}
        value, previous = _number(card.get('value')), _number(card.get('previous'))
        if value is not None and previous is not None and value != previous:
            supported.add((bank, 'up' if value > previous else 'down', 'decision'))
    return supported


def evidence(source_texts, market=None):
    """Collect what the sources support; a decision also supports a forecast."""
    supported = official_claims(market or {})
    for text in source_texts:
        for sentence in split_sentences(text):
            supported |= claims(sentence)
    supported |= {(b, d, 'forecast') for b, d, m in supported if m == 'decision'}
    return supported


def sentence_issue(sentence, supported):
    if re.search(ADVICE, sentence, re.I):
        return 'investment advice'
    found = claims(sentence)
    if not found:
        return None
    banks = {b for b, _, _ in found}
    if banks == {'boi'}:
        return 'Bank of Italy does not set policy rates'
    if any(claim not in supported for claim in found if claim[0] != 'boi'):
        return 'unsupported central bank claim'
    return None


def clean_claims(text, supported):
    if not isinstance(text, str):
        return text
    paragraphs = []
    for paragraph in text.split('\n\n'):
        kept = [s for s in split_sentences(paragraph) if not sentence_issue(s, supported)]
        if kept:
            paragraphs.append(' '.join(kept))
    return '\n\n'.join(paragraphs)


def claim_parity(source, translated):
    """The translation must keep bank, direction and modality."""
    collect = lambda text: {c for s in split_sentences(text) for c in claims(s)}
    return collect(source) == collect(translated)


def clean_briefing_claims(briefing, supported):
    """Apply the guard to every other published narrative field."""
    for section, fields in (('sentiment', ('reason_it', 'reason_en')),
                            ('market_impact_summary', ('it', 'en'))):
        data = briefing.get(section)
        if isinstance(data, dict):
            for field in fields:
                if isinstance(data.get(field), str):
                    data[field] = clean_claims(data[field], supported)
    return briefing


def clean_article_claims(articles, market):
    """Each article summary is supported only by its own source text."""
    for article in articles:
        supported = evidence([article.get('title', ''), article.get('snippet', '')], market)
        for key in ('title_it', 'title_en', 'summary_it', 'summary_en',
                    'impact_reason_it', 'impact_reason_en'):
            if isinstance(article.get(key), str) and article[key]:
                cleaned = clean_claims(article[key], supported)
                if not cleaned and key.startswith('title'):
                    cleaned = article.get('title', '')
                article[key] = cleaned
    return articles

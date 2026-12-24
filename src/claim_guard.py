"""Deterministic checks on central bank claims and investment advice.

A sentence that says a central bank decided, or is expected to decide, on rates
must be supported by a source sentence (or an official policy value) with the
same bank, direction and modality. Unsupported sentences are removed: this is a
narrow guard against known failure modes, not a general fact checker.
"""
from datetime import date, timedelta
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
    'up': r'\b(?:alz\w+|aument\w+|rialz\w+|rais\w+|hik\w+|increas\w+|lift\w*)\b'
          r'|\brates?\s+(?:rise[sn]?|rose|rising)\b|\b(?:rise[sn]?|rising)\s+in\s+(?:\w+\s+)?rates?\b|\brate\s+rises?\b',
    'down': r'\b(?:tagli\w*|abbass\w+|ridu\w+|cut\w*|lower\w*|reduc\w+)\b',
    'hold': r'\b(?:invariat\w+|fermi?|senza variazioni|manten\w+|mantien\w+|lasciat\w+|'
            r'hold\w*|held|unchanged|kept|keeps?|steady|pause\w*)\b',
}
FORECAST = (r'\b(?:attes[oaie]|attende\w*|aspettativ\w+|aspetta\w*|prevision\w+|preved\w+|previst\w+|'
            r'scenario|potrebbe\w*|potrà|dovrebbe\w*|ipotesi|probabil\w+|possibil\w+|stima\w*|scommett\w+|'
            r'avrebbe|prezza\w*|prezzano|spera\w*|speranz\w+|deciderà|decideranno|'
            r'expect\w*|unlikely|improbabile|won.t|could|may|might|would|whether|possible|forecast\w*|seen|likely|bets?|odds|hopes?|'
            r'pricing|priced|'
            r'(?:alzer|aumenter|taglier|abbasser|ridurr|manterr|lascer)\w*|will)(?!\w)')
# "to raise" alone announces an intention; after "decided"/"decision" it reports one.
INTENT = r'\bto (?:raise|hike|cut|lower|hold|keep)\b'
REPORTED = (r'\b(?:decided|voted|agreed|decision)(?:\s+[\d–-]+)?\s+(?:not\s+)?'
            r'to (?:raise|hike|cut|lower|hold|keep)\b')
# "as expected" describes a decision already taken.
AS_EXPECTED = r'\b(?:come (?:previsto|atteso)|as (?:widely )?expected)\b'
RECENT_DECISION = timedelta(days=14)
NEGATION = (r"(?:\bnot\b|n['’]t\b|\bnon\b|\bunlikely\b|\bimprobabile\b)"
            r"(?:\s+(?:ha|hanno|to|yet|di|expected|likely|seen|previsto|atteso|che))*\s+")
# A market moving is not a rate moving.
MARKET_MOVE = r'\b(?:wall street|borse|borsa|listini)\s+(?:è\s+|sono\s+)?in (?:rialzo|calo|ribasso)\b'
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
    sentence = re.sub(AS_EXPECTED + '|' + MARKET_MOVE, '', sentence, flags=re.I)
    directions = [d for d, pattern in ACTIONS.items() if re.search(pattern, sentence, re.I)]
    # A denied move means rates were left where they were.
    directions = sorted({'hold' if d != 'hold' and re.search(NEGATION + '(?:' + ACTIONS[d] + ')', sentence, re.I) else d
                         for d in directions})
    intent = re.search(INTENT, sentence, re.I) and not re.search(REPORTED, sentence, re.I)
    modality = 'forecast' if intent or re.search(FORECAST, sentence, re.I) else 'decision'
    return {(bank, direction, modality) for bank in banks for direction in directions}


def _number(value):
    match = re.search(r'\d+(?:[.,]\d+)?', str(value or ''))
    return float(match[0].replace(',', '.')) if match else None


def official_claims(market, today=None):
    """Recent decisions provable from the dated official policy rate cards."""
    today = today or date.today()
    supported = set()
    for bank, calendar, key in (('ecb', 'macro_calendar_eu', 'ecb_rate'),
                                ('fed', 'macro_calendar', 'fed_funds')):
        card = (market.get(calendar) or {}).get(key) or {}
        value, previous = _number(card.get('value')), _number(card.get('previous'))
        try:
            changed = date.fromisoformat(str(card.get('changed_on')))
        except ValueError:
            continue  # an undated difference is no proof of a recent move
        if value is not None and previous is not None and value != previous \
                and timedelta(0) <= today - changed <= RECENT_DECISION:
            supported.add((bank, 'up' if value > previous else 'down', 'decision'))
    return supported


def evidence(source_texts, market=None, today=None):
    """Collect what the sources support. A decision never supports a forecast."""
    supported = official_claims(market or {}, today)
    for text in source_texts:
        for sentence in split_sentences(text):
            found = claims(sentence)
            # "Borsa in rialzo, la Fed taglia": two directions prove neither.
            for bank in {b for b, _, _ in found}:
                if len({d for b, d, _ in found if b == bank}) == 1:
                    supported |= {claim for claim in found if claim[0] == bank}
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


def has_claim(sentence):
    return bool(claims(sentence))


def drop_claim_sentences(text):
    return ' '.join(s for s in split_sentences(text) if not has_claim(s))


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

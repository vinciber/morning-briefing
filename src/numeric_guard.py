"""Compare explicit percentage and monetary quantities across translated chapters."""
from collections import Counter
from decimal import Decimal
import re

PERCENT = re.compile(r'(?<![\w.,])([+\-−]?\d+(?:[.,]\d+)?)\s*(?:%|percent(?:o)?\b)', re.I)
MONEY = re.compile(
    r'(?:\$\s*([+\-−]?\d+(?:[.,]\d+)?)\s*([MBK])\b|'
    r'([+\-−]?\d+(?:[.,]\d+)?)\s*(milioni|miliardi|million|billion)\s+(?:di\s+)?(?:dollari|dollars)\b)', re.I)
SCALES = {'m': 1_000_000, 'million': 1_000_000, 'milioni': 1_000_000,
          'b': 1_000_000_000, 'billion': 1_000_000_000, 'miliardi': 1_000_000_000,
          'k': 1000}


def _decimal(value):
    return Decimal(value.replace('−', '-').replace(',', '.'))


def quantities(text):
    facts = [('percent', _decimal(m[1])) for m in PERCENT.finditer(text)]
    for m in MONEY.finditer(text):
        n, unit = (m[1], m[2]) if m[1] else (m[3], m[4])
        facts.append(('USD', _decimal(n) * SCALES[unit.lower()]))
    return Counter(facts)


def translation_quantities_match(source, translated):
    return quantities(source) == quantities(translated)


ASSETS = {
    'sp500': ('S&P 500',), 'nasdaq': ('Nasdaq',), 'dow': ('Dow Jones',),
    'vix': ('VIX',), 'gold': ('oro', 'gold'), 'oil_brent': ('Brent',),
    'stoxx_600': ('STOXX 600',), 'ftse_mib': ('FTSE MIB',),
    'nikkei': ('Nikkei',), 'shanghai': ('Shanghai',), 'hang_seng': ('Hang Seng',),
}
PERIOD_WORDS = {
    '24h': r'\b(?:24\s*(?:ore|hours|h)|ventiquattro ore)\b',
    'weekly': r'\b(?:settiman\w*|settimana|weekly|week)\b',
    'vs_previous_close': r'\b(?:seduta precedente|chiusura precedente|previous close|previous session|last close|daily|giornalier\w*)\b',
}


DIRECTION_UP = r'\b(?:sale|salito|salita|rialzo|cresce|crescita|aumenta|up|rose|rises|rising|gains?|gained|higher)\b'
DIRECTION_DOWN = r'\b(?:scende|sceso|scesa|calo|ribasso|diminuisce|down|fell|falls?|falling|loss|losses|lost|lower)\b'


def _market_sentence_issue(sentence, market):
    aliases = dict(ASSETS, BTC=('Bitcoin', 'BTC'), ETH=('Ethereum', 'ETH'), SOL=('Solana', 'SOL'))
    matches = [key for key, names in aliases.items() if any(
        re.search(r'(?<!\w)' + re.escape(name) + r'(?!\w)', sentence, re.I) for name in names)]
    percentages = list(PERCENT.finditer(sentence))
    if not matches or not percentages:
        return None
    periods = [p for p, pattern in PERIOD_WORDS.items() if re.search(pattern, sentence, re.I)]
    if len(matches) != 1 or len(percentages) != 1 or len(periods) != 1:
        return 'ambiguous asset or period'
    key, period = matches[0], periods[0]
    if period == 'weekly':
        item = (market.get('weekly') or {}).get('btcusd' if key == 'BTC' else key, {})
    elif key in ('BTC', 'ETH', 'SOL'):
        item = ((market.get('crypto') or {}).get('prices') or {}).get(key, {}) if period == '24h' else {}
    else:
        item = market.get(key, {}) if period == 'vs_previous_close' else {}
    change = PERCENT.search(str(item.get('change', '')))
    if not change or item.get('change_period') != period:
        return key + ': missing feed period'
    number = _decimal(percentages[0][1])
    up = bool(re.search(DIRECTION_UP, sentence, re.I))
    down = bool(re.search(DIRECTION_DOWN, sentence, re.I))
    sign = percentages[0][1][0]
    if (up and down) or (up and sign in '-−') or (down and sign == '+'):
        return key + ': conflicting direction'
    if down:
        number = -abs(number)
    elif up:
        number = abs(number)
    if number != _decimal(change[1]):
        return key + ':' + period
    return None


def script_market_issues(text, market):
    """Validate asset, period, signed percentage and direction against the feed."""
    return [issue for sentence in re.split(r'(?<=[.!?])\s+', text)
            if (issue := _market_sentence_issue(sentence, market))]


def clean_market_sentences(text, market):
    """Omit unverifiable market percentages before translation."""
    return ' '.join(sentence for sentence in re.split(r'(?<=[.!?])\s+', text)
                    if not _market_sentence_issue(sentence, market))


def _without_market_percentages(text):
    aliases = [name for names in ASSETS.values() for name in names] + ['Bitcoin', 'BTC', 'Ethereum', 'ETH', 'Solana', 'SOL']
    return ' '.join(sentence for sentence in re.split(r'(?<=[.!?])\s+', text)
                    if not (PERCENT.search(sentence) and any(
                        re.search(r'(?<!\w)' + re.escape(name) + r'(?!\w)', sentence, re.I)
                        for name in aliases)))


def clean_briefing_market_fields(briefing, market):
    """Apply the same feed checks to the bilingual JSON summary."""
    for section, fields in (('sentiment', ('reason_it', 'reason_en')),
                            ('market_impact_summary', ('it', 'en'))):
        data = briefing.get(section)
        if not isinstance(data, dict):
            continue
        for field in fields:
            if isinstance(data.get(field), str):
                data[field] = clean_market_sentences(data[field], market)
        if all(isinstance(data.get(field), str) for field in fields):
            if not translation_quantities_match(data[fields[0]], data[fields[1]]):
                for field in fields:
                    data[field] = _without_market_percentages(data[field])
    return briefing

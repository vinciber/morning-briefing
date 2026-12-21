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


def script_market_issues(text, market):
    """Check explicit single-asset percentage changes against the matching period."""
    issues = []
    aliases = dict(ASSETS, BTC=('Bitcoin', 'BTC'), ETH=('Ethereum', 'ETH'), SOL=('Solana', 'SOL'))
    for sentence in re.split(r'(?<=[.!?])\s+', text):
        matches = [key for key, names in aliases.items() if any(
            re.search(r'(?<!\w)' + re.escape(name) + r'(?!\w)', sentence, re.I) for name in names)]
        percentages = list(PERCENT.finditer(sentence))
        if len(matches) != 1 or len(percentages) != 1 or '%' not in sentence:
            continue
        key = matches[0]
        periods = [p for p, pattern in PERIOD_WORDS.items() if re.search(pattern, sentence, re.I)]
        if len(periods) != 1:
            continue
        period = periods[0]
        if period == 'weekly':
            item = (market.get('weekly') or {}).get('btcusd' if key == 'BTC' else key, {})
        elif key in ('BTC', 'ETH', 'SOL'):
            item = ((market.get('crypto') or {}).get('prices') or {}).get(key, {}) if period == '24h' else {}
        else:
            item = market.get(key, {}) if period == 'vs_previous_close' else {}
        change = PERCENT.search(str(item.get('change', '')))
        if change and _decimal(change[1]) != _decimal(percentages[0][1]):
            issues.append(key + ':' + period)
    return issues

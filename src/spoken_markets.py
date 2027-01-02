"""Deterministic, bilingual spoken groups built from already verified feed rows.

The model still passes the original one-instrument-per-sentence gates. Only this
renderer may combine market claims, and the final check re-derives each clause
and its shared time reference from the feed. No implicit date inheritance for
arbitrary model prose.
"""
from collections import defaultdict
from datetime import date
from decimal import Decimal
from audio_chapters import MONTHS_IT, MONTHS_EN
from numeric_guard import PERCENT, _assets, _decimal, script_market_issues
from text_normalize import normalize_text, split_sentences
from market_fallbacks import FALLBACK_PREFIXES, fallback_sentences

NAMES = {
    'sp500': ('L’indice S&P 500', 'The S&P 500'),
    'nasdaq': ('Il Nasdaq', 'The Nasdaq'), 'dow': ('Il Dow Jones', 'The Dow Jones'),
    'nikkei': ('Il Nikkei', 'The Nikkei'), 'shanghai': ('Shanghai', 'Shanghai'),
    'hang_seng': ('L’indice Hang Seng', 'The Hang Seng'),
    'stoxx_600': ('L’ETF EXSA che replica lo STOXX 600', 'The EXSA ETF tracking the STOXX 600'),
    'ftse_mib': ('Il FTSE MIB', 'The FTSE MIB'),
    'vix': ('Il VIX', 'The VIX'), 'gold': ('L’oro', 'Gold'), 'oil_brent': ('Il Brent', 'Brent'),
    'dxy': ('L’indice del dollaro DXY', 'The Dollar Index DXY'), 'eur_usd': ('Il cambio EUR/USD', 'EUR/USD'),
    'us_10y': ('Il rendimento del Treasury a dieci anni', 'The US ten-year Treasury yield'),
    'btp_10y': ('Il rendimento del BTP decennale', 'The Italian ten-year BTP yield'),
    'BTC': ('Bitcoin', 'Bitcoin'), 'ETH': ('Ethereum', 'Ethereum'),
    'SOL': ('Solana', 'Solana'), 'BNB': ('BNB', 'BNB'),
}
CRYPTO = ('BTC', 'ETH', 'SOL', 'BNB')
PREFIXES = ('Nella seduta del ', 'In the session on ', 'Nel bilancio della settimana:',
            'In the weekly recap:', 'Nelle ultime 24 ore:', 'Over the past 24 hours:',
            'Nella quotazione del ', 'In the quote on ')


def _row(market, key, period):
    if period == '24h':
        item = ((market.get('crypto') or {}).get('prices') or {}).get(key) or {}
    elif period == 'weekly':
        item = (market.get('weekly') or {}).get(key) or {}
        if item.get('status') not in (None, 'available'):
            return None
    else:
        item = market.get(key) or {}
    if item.get('change_period') != period:
        return None
    # The complete field must be a percentage; never take a number in prose.
    match = PERCENT.fullmatch(str(item.get('change', '')).strip())
    if not match:
        return None
    value = _decimal(match[1])
    session = None
    if period == 'vs_previous_close':
        try:
            session = date.fromisoformat(str(item.get('session_date')))
        except ValueError:
            return None
    return value, session


def _head(period, session, lang, fx=False):
    if period == '24h':
        return 'Nelle ultime 24 ore:' if lang == 0 else 'Over the past 24 hours:'
    if period == 'weekly':
        return 'Nel bilancio della settimana:' if lang == 0 else 'In the weekly recap:'
    if fx:
        if lang == 0:
            return f'Nella quotazione del {session.day} {MONTHS_IT[session.month - 1]}, rispetto alla chiusura precedente:'
        return f'In the quote on {MONTHS_EN[session.month - 1]} {session.day}, versus the previous close:'
    if lang == 0:
        return f'Nella seduta del {session.day} {MONTHS_IT[session.month - 1]}, rispetto alla chiusura precedente:'
    return f'In the session on {MONTHS_EN[session.month - 1]} {session.day}, versus the previous close:'


def _clause(key, value, lang, index):
    name = NAMES[key][lang]
    number = format(abs(value).normalize(), 'f')
    if lang == 0:
        number = number.replace('.', ',')
        if not value:
            return f'{name} resta invariato allo 0%'
        verb = (('guadagna', 'sale', 'avanza') if value > 0 else ('perde', 'cede', 'scende'))[index % 3]
        if verb in ('sale', 'avanza', 'scende'):
            article = 'dello ' if abs(value) < 1 else 'dell’' if int(abs(value)) in (1, 8, 11) else 'del '
        else:
            article = 'lo ' if abs(value) < 1 else 'l’' if int(abs(value)) in (1, 8, 11) else 'il '
        return f'{name} {verb} {article}{number}%' + (' in termini relativi' if key in ('us_10y', 'btp_10y') else '')
    if not value:
        return f'{name} is unchanged at 0%'
    verb = (('gains', 'rises', 'advances') if value > 0 else ('falls', 'loses', 'declines'))[index % 3]
    return f'{name} {verb} {number}%' + (' in relative terms' if key in ('us_10y', 'btp_10y') else '')


def render_groups(keys, market, period):
    """One group per actual session date; each asset has an explicit verb/value."""
    grouped = defaultdict(list)
    for key in keys:
        if key not in NAMES:
            continue
        row = _row(market, key, period)
        if row is not None:
            value, session = row
            grouped[(session, key == 'eur_usd' and period == 'vs_previous_close')].append((key, value))
    result = []
    for (session, fx), rows in grouped.items():
        pair = []
        for lang in (0, 1):
            head = _head(period, session, lang, fx)
            clauses = [_clause(key, value, lang, i) for i, (key, value) in enumerate(rows)]
            # Keep each clause subject, direction and value independently checked
            # by the original numeric guard before rendering the shared header.
            if any(script_market_issues(f'{clause} {head.rstrip(":")}.', market) for clause in clauses):
                raise ValueError('invalid spoken market clause')
            pair.append(head + ' ' + '; '.join(clauses) + '.')
        result.append(tuple(pair))
    return tuple(' '.join(pair[i] for pair in result) for i in (0, 1))


def notable_crypto(market):
    """Keep the existing >2% threshold, applied to the signed live 24h feed."""
    return tuple(key for key in CRYPTO[1:] if (row := _row(market, key, '24h')) is not None
                 and abs(row[0]) > Decimal('2'))


def final_market_issues(text, market, language=None):
    """Accept only exact deterministic groups, otherwise the original strict gate.

    Re-render observed instrument keys in component order. A changed sign, value,
    date, period, duplicate or arbitrary clause cannot match the expected group.
    """
    issues = []
    for sentence in split_sentences(normalize_text(text)):
        if sentence.startswith(FALLBACK_PREFIXES):
            if sentence not in fallback_sentences(market, language or 'it') and (language is not None or sentence not in fallback_sentences(market, 'en')):
                issues.append('fallback observation differs from verified reference')
            continue
        if not sentence.startswith(PREFIXES) or ": " not in sentence:
            issues.extend(script_market_issues(sentence, market))
            continue
        head, sep, body = sentence.partition(': ')
        if not sep or not body.endswith('.'):
            issues.append('invalid spoken market group')
            continue
        clauses = body[:-1].split('; ')
        subjects = [_assets(clause) for clause in clauses]
        if not subjects or any(len(keys) != 1 for keys in subjects):
            issues.append('ambiguous spoken market group')
            continue
        keys = [keys[0] for keys in subjects]
        if len(set(keys)) != len(keys):
            issues.append('duplicate spoken market subject')
            continue
        period = ('24h' if sentence.startswith(PREFIXES[4:6]) else 'weekly'
                  if sentence.startswith(PREFIXES[2:4]) else 'vs_previous_close')
        try:
            expected = render_groups(keys, market, period)
        except (ValueError, KeyError):
            expected = ()
        if sentence not in (expected if language is None else expected[:1] if language == 'it' else expected[1:]):
            issues.append('spoken market group differs from verified feed')
    return issues


def compact_verified_groups(italian, english, market, *, sunday=False):
    """Coalesce already checked price statements by actual session, not by prose.

    Preserve the verified instruments in both languages and leave nonnumeric
    commentary untouched. If the two languages disagree about the instruments
    or any row is not eligible for our renderer, leave the original text alone.
    """
    if sunday:
        return italian, english  # preserve the separately validated weekly grammar
    eligible = {'finance','asia','occidente','chiusure','wall_street','europa','commodities'}
    period = 'vs_previous_close'
    out = [[], []]
    for a,b in zip(italian,english):
        pair = [dict(a),dict(b)]
        if a['id']==b['id'] and a['id'] in eligible:
            split = [split_sentences(c['text']) for c in pair]
            keys, positions = [[],[]], [[],[]]
            for lang, parts in enumerate(split):
                for i,sentence in enumerate(parts):
                    assets = _assets(normalize_text(sentence))
                    if not assets or not PERCENT.search(sentence):
                        continue
                    if final_market_issues(sentence, market, ('it','en')[lang]):
                        continue
                    if all(_row(market,k,period) is not None for k in assets):
                        keys[lang] += assets
                        positions[lang].append(i)
            if (len(positions[0]) > 1 or len(positions[1]) > 1) and keys[0] and set(keys[0])==set(keys[1]):
                # Detection of duplicates is based on the verified asset identity.
                unique = tuple(dict.fromkeys(keys[0]))
                rendered = render_groups(unique,market,period)
                if rendered[0] and rendered[1]:
                    for i,c in enumerate(pair):
                        pos,parts=positions[i],split[i]
                        kept=[s for j,s in enumerate(parts) if j not in pos]
                        kept.insert(pos[0],rendered[i])
                        c['text']=' '.join(kept)
        for i,c in enumerate(pair):
            out[i].append(c)
    if len(italian)!=len(english):
        raise ValueError('chapter_alignment')
    return tuple(out)

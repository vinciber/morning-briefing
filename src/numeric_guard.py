"""Compare explicit percentage and monetary quantities across translated chapters."""
from collections import Counter
from decimal import Decimal, ROUND_HALF_UP
import re
from datetime import date

from text_normalize import normalize_text, split_sentences

PERCENT = re.compile(r'(?<![\w.,%])([+\-−]?\d+(?:[.,]\d+)?)\s*(?:%|per\s?cento\b|percent\b)', re.I)
# Common financial shorthand, explicit USD amounts and locale-aware grouping.
_MONEY_NUMBER = r'[+\-−]?\d+(?:[.,]\d+)*'
_MONEY_SCALE = r'(?:miliardi|miliardo|milioni|milione|bilioni|bilione|migliaia|mila|thousand|million|billion|trillion|mld|mln|bn|mn|tn|[MBKT])'
MONEY = re.compile(
    r'(?<![\w.,])(?:(?P<sign>[+\-−]?)\s*(?:\$|USD\b)\s*(?P<prefix>' + _MONEY_NUMBER +
    r')(?:\s*(?P<prefix_scale>' + _MONEY_SCALE + r')\b)?(?!\w|[.,]\d)|'
    r'(?P<suffix>' + _MONEY_NUMBER + r')(?:\s*(?P<suffix_scale>' + _MONEY_SCALE + r')\b)?'
    r'\s+(?:di\s+)?(?:US\s+)?(?:dollari|dollar[si]?|USD)\b)', re.I)
SCALES = {'m': 1_000_000, 'mn': 1_000_000, 'mln': 1_000_000, 'million': 1_000_000,
          'milioni': 1_000_000, 'milione': 1_000_000, 'b': 1_000_000_000,
          'bn': 1_000_000_000, 'mld': 1_000_000_000, 'billion': 1_000_000_000,
          'miliardi': 1_000_000_000, 'miliardo': 1_000_000_000, 'k': 1000,
          'thousand': 1000, 'mila': 1000, 'migliaia': 1000,
          'trillion': 1_000_000_000_000, 'tn': 1_000_000_000_000, 't': 1_000_000_000_000,
          'bilioni': 1_000_000_000_000, 'bilione': 1_000_000_000_000}


def _decimal(value):
    return Decimal(value.replace('−', '-').replace(',', '.'))


def _money_decimal(value, language):
    """Interpret only valid digit grouping; never parse the tail of a bad amount."""
    value = value.replace('−', '-')
    # A mixed-separator value has an unambiguous decimal separator at the end.
    if '.' in value and ',' in value:
        decimal = '.' if value.rfind('.') > value.rfind(',') else ','
    else:
        decimal = ',' if language == 'it' else '.'
    grouping = '.' if decimal == ',' else ','
    # Preserve the old allowance for an unambiguous decimal in either language.
    if grouping in value and decimal not in value and not re.fullmatch(
            r'[+-]?\d{1,3}(?:' + re.escape(grouping) + r'\d{3})+', value):
        decimal, grouping = grouping, decimal
    pattern = (r'[+-]?(?:\d+|\d{1,3}(?:' + re.escape(grouping) + r'\d{3})+)'
               r'(?:' + re.escape(decimal) + r'\d+)?')
    if not re.fullmatch(pattern, value):
        return None
    return Decimal(value.replace(grouping, '').replace(decimal, '.'))


def quantities(text, language='it'):
    text = normalize_text(text)
    facts = [('percent', _decimal(m[1])) for m in PERCENT.finditer(text)]
    for m in MONEY.finditer(text):
        n = m['prefix'] or m['suffix']
        unit = m['prefix_scale'] or m['suffix_scale']
        sign = m['sign'] or ''
        value = _money_decimal(n, language) if not (sign and n[0] in '+-−') else None
        if value is None:
            facts.append(('unparsed_money', m[0]))
        else:
            if sign in ('-', '−'):
                value = -value
            facts.append(('USD', value * SCALES.get((unit or '').lower(), 1)))
    return Counter(facts)


def translation_quantities_match(source, translated):
    italian, english = quantities(source, 'it'), quantities(translated, 'en')
    return (not any(k[0] == 'unparsed_money' for k in italian | english)
            and italian == english)


ASSETS = {
    'sp500': ('S&P 500',), 'nasdaq': ('Nasdaq',), 'dow': ('Dow Jones',),
    'vix': ('VIX',), 'gold': ('oro', 'gold', 'bullion'), 'oil_brent': ('Brent',),
    'dxy': ('DXY', 'Dollar Index', 'indice del dollaro'), 'eur_usd': ('EUR/USD', 'euro-dollaro', 'euro-dollar'),
    'usd_eur': ('USD/EUR', 'USD-EUR', 'USDEUR', 'dollaro-euro', 'dollaro/euro', 'dollar-euro', 'dollar/euro'),
    'btp_10y': ('BTP decennale', 'BTP 10Y', 'BTP a dieci anni', 'Italian ten-year BTP', 'ten-year Italian bond yield'),
    'stoxx_600': ('STOXX 600',), 'ftse_mib': ('FTSE MIB',),
    'nikkei': ('Nikkei',), 'shanghai': ('Shanghai',), 'hang_seng': ('Hang Seng',),
}
WEEKDAYS = (('lunedì', 'monday'), ('martedì', 'tuesday'), ('mercoledì', 'wednesday'),
            ('giovedì', 'thursday'), ('venerdì', 'friday'))
_DAY_IT = r'(?:luned|marted|mercoled|gioved|venerd)\w'
_DAY_EN = r'(?:mon|tues|wednes|thurs|fri)day'
# "seduta di venerdì" and its usual English renderings.
NAMED_SESSION = (r'\b(?:seduta|chiusura) di ' + _DAY_IT + r'(?!\w)|'
                 r'\b' + _DAY_EN + r'(?:[\'’]s)? (?:session|close|trading)\b|'
                 r'\b(?:session|close|trading) (?:on|of) ' + _DAY_EN + r'\b|'
                 r'\b(?:closed|ended|finished) (?:on )?' + _DAY_EN + r'\b')
# A day on its own also dates the session, unless it names the comparison close.
BARE_DAY = (r'(?<!\w)(?:luned|marted|mercoled|gioved|venerd)ì(?!\w)|\b(?:mon|tues|wednes|thurs|fri)day\b')
COMPARISON = (r'(?:\brispetto a(?:lla|l)? (?:(?:chiusura|seduta) di )?|\b(?:versus|vs\.?|compared (?:with|to)|from|since)\s+(?:the\s+)?)'
              r'(?:' + BARE_DAY + r')(?:[\'’]s)?(?: (?:session|close))?')
PERIOD_WORDS = {
    '24h': r'\b(?:24\s*(?:ore|hours|h)|ventiquattro ore)\b',
    'weekly': r'\b(?:settiman\w*|settimana|weekly|week)\b',
    'vs_previous_close': r'\b(?:seduta precedente|chiusura precedente|chiusura passata|ultima seduta|'
                         r'previous close|previous session|'
                         r'last close|last session|daily|giornalier\w*)(?!\w)|' + NAMED_SESSION,
}


# Preserve the instrument, not just the number. A ten-year yield is not a
# cumulative return over ten years or since the start of a decade.
US_10Y = (
    r"\b(?:rendiment\w*\s+(?:del\s+)?10Y|10Y\s+yield|US\s+10Y(?:\s+yield)?|(?:U\.?S\.?|US|USA|United States)\s+"
    r"(?:10|ten)[- ]year\s+(?:Treasury\s+)?(?:bond\s+)?yield|"
    r"(?:10|ten)[- ]year\s+(?:U\.?S\.?\s+)?Treasury\s+(?:bond\s+)?yield|"
    r"yield\s+on\s+(?:the\s+)?(?:U\.?S\.?\s+)?(?:10|ten)[- ]year\s+Treasur\w+|"
    r"rendiment\w*\s+(?:del\s+)?(?:titolo\s+)?(?:decennal\w+|a dieci anni|a 10 anni)\s+(?:USA|US)|"
    r"rendiment\w*\s+(?:del\s+)?(?:Treasury|titolo USA|titoli USA)\s+(?:a dieci anni|a 10 anni|decennal\w+)|"
    r"(?:Treasury|titolo USA|titoli USA)\s+(?:decennal\w+|a dieci anni|a 10 anni))\b"
)
FALSE_YIELD = r"\b(?:decade[- ]to[- ]date|(?:ten|10)[- ]year (?:total |cumulative )?return|return since the start of the decade)\b"

ASSET_ALIASES = dict(ASSETS, BTC=('Bitcoin', 'BTC'), ETH=('Ethereum', 'ETH'), SOL=('Solana', 'SOL'), BNB=('BNB',))
PERIOD_PHRASES = {
    ('vs_previous_close', 'it'): 'rispetto alla chiusura precedente',
    ('vs_previous_close', 'en'): 'versus the previous close',
    ('24h', 'it'): 'nelle 24 ore', ('24h', 'en'): 'over 24 hours',
}
FLAT_WORDS = r'\b(?:stabile|invariat\w+|steady|flat|unchanged)\b'
DIRECTION_UP = (r'\b(?:sale|salgono|salito|salita|rialzo|cresce|crescita|cresciut\w|aumenta|aumento|'
                r'guadagna\w*|guadagno|avanza\w*|up|rose|rises?|rising|gains?|gained|gaining|higher|'
                r'climb\w*|advanc\w+|rall(?:y|ies|ied)|increase[sd]?|surge[sd]?|jump\w*|soar\w*|balz\w+|recupera\w*)\b')
DIRECTION_DOWN = (r'\b(?:scende|scendono|sceso|scesa|calo|cala|calano|calato|calata|ribasso|diminu\w+|'
                  r'perde|perdono|perso|persa|perdita|cede|cedono|ceduto|arretra\w*|flessione|scivola\w*|'
                  r'down|fell|falls?|falling|loss|losses|lost|lose[sd]?|lower|declin\w+|drop\w*|slip\w*|'
                  r'shed\w*|slid\w*|retreat\w*|sank|sinks?|tumbl\w+|discesa|flett\w+|flett[eo]|crolla\w*|crollo|'
                  r'decrease[sd]?|dips?|dipped|dipping|eased|eases|slump\w*|plung\w+)\b')
# A verb in another clause ("... as the dollar slips") is about something else.
CLAUSES = r'[,;:]\s+|\s+(?:mentre|while|whereas|as|but|ma)\s+'


def _assets(sentence):
    matches = [key for key, names in ASSET_ALIASES.items() if any(
        re.search(r'(?<!\w)' + re.escape(name) + r'(?!\w)', sentence, re.I) for name in names)]
    # Allow whitespace and alternative slash/dash formatting, keeping the
    # orientation distinct. Only EUR/USD has a qualified feed in this project.
    for key, pattern in (
        ('eur_usd', r'(?<!\w)EUR\s*[/–—-]\s*USD(?!\w)'),
        ('usd_eur', r'(?<!\w)USD\s*[/–—-]\s*EUR(?!\w)|\b(?:dollaro|dollar)\s+(?:contro|against|versus)\s+(?:l[’\']?\s*|the\s+)?euro\b'),
    ):
        if key not in matches and re.search(pattern, sentence, re.I):
            matches.append(key)
    if re.search(US_10Y, sentence, re.I):
        matches.append('us_10y')
    return matches


def market_subject_parity(source, translated):
    """Compare instrument, numeric value and period of recognised market claims.

    Generic narrative without numeric market subjects is not a financial claim.
    The signatures associate numbers with instruments instead of comparing an
    unlabelled bag of numbers (which would accept swapped asset names).
    """
    def signatures(text):
        result = Counter()
        for sentence in split_sentences(normalize_text(text)):
            subjects = tuple(sorted(_assets(sentence)))
            percentages = tuple(_decimal(m[1]) for m in PERCENT.finditer(sentence))
            periods = tuple(p for p, pattern in PERIOD_WORDS.items()
                            if re.search(pattern, sentence, re.I))
            if subjects and (percentages or 'us_10y' in subjects):
                result[(subjects, percentages, periods)] += 1
        return result
    return (not (re.search(US_10Y, source, re.I) and re.search(FALSE_YIELD, translated, re.I))
            and signatures(source) == signatures(translated))


def _rounded(feed, narrated):
    """Round the feed to the narrated precision (never coarser than one decimal).

    A narrated "1%" may stand for a rounded "1.0", which the script cleanup strips.
    """
    places = max(1, -narrated.as_tuple().exponent)
    return feed.quantize(Decimal(1).scaleb(-places), rounding=ROUND_HALF_UP)


def _named_day_mismatch(sentence, item):
    """A weekday named for the session must be the one the feed reports."""
    named = re.findall(BARE_DAY, re.sub(COMPARISON, '', sentence, flags=re.I), re.I)
    try:
        session = date.fromisoformat(str(item.get('session_date'))).weekday()
    except ValueError:
        return False
    reported = WEEKDAYS[session] if session < 5 else ()
    return any(day.lower() not in reported for day in named)


_MONTHS_IT = 'gennaio febbraio marzo aprile maggio giugno luglio agosto settembre ottobre novembre dicembre'.split()
_MONTHS_EN = 'january february march april may june july august september october november december'.split()
_IT_SESSION_DATE = re.compile(r'\b(?:seduta|chiusura|quotazione) del (\d{1,2}) (' + '|'.join(_MONTHS_IT) + r')\b', re.I)
_EN_SESSION_DATE = re.compile(r'\b(?:session|close|trading|quote) (?:on|of|in the) (' + '|'.join(_MONTHS_EN) + r') (\d{1,2})\b|\b(' + '|'.join(_MONTHS_EN) + r') (\d{1,2}) (?:session|close|trading)\b', re.I)


def _explicit_session_date_mismatch(sentence, item):
    try:
        day = date.fromisoformat(str(item.get('session_date')))
    except ValueError:
        day = None
    claims = [(int(n), _MONTHS_IT.index(m.lower()) + 1) for n, m in _IT_SESSION_DATE.findall(sentence)]
    for match in _EN_SESSION_DATE.finditer(sentence):
        month, n = (match[1], match[2]) if match[1] else (match[3], match[4])
        claims.append((int(n), _MONTHS_EN.index(month.lower()) + 1))
    return bool(claims) and (not day or any((day.day, day.month) != c for c in claims))


# Direct market assertions in prose must not manufacture absolute quotes or
# unquantified performance. Percentage changes are handled by the existing
# metric/period/sign gate. Absolute levels instead belong to the deterministic
# renderer; this avoids accepting a matching but misattributed number.
_LEVEL = re.compile(r"\b(?:a|at|quota|quoted at|trades? at|trading at|ha chiuso a|closed at|is at|è a|vale|stands? at|stood at|around|near|intorno a|sui|sul|to)\s+(?:[$€]\s*)?(?:\d|(?:un[oa]?|due|tre|quattro|cinque|sei|sette|otto|nove|dieci|cento|mille|[a-z]*(?:cento|mila|milione|miliardo)[a-z]*|venti|trenta|quaranta|cinquanta|sessanta|settanta|ottanta|novanta|one|two|three|four|five|six|seven|eight|nine|ten|hundred|thousand)\b)", re.I)
_GENERIC_OIL = re.compile(r'\b(?:petrolio|greggio|crude oil|oil|WTI|West Texas Intermediate)\b', re.I)


def _level_issue(sentence, market, matches):
    # Generic oil is not proof of the Brent instrument (and WTI is different).
    oil = bool(_GENERIC_OIL.search(sentence))
    direction = bool(re.search(DIRECTION_UP + '|' + DIRECTION_DOWN + '|' + FLAT_WORDS, sentence, re.I))
    has_pct = bool(PERCENT.search(sentence))
    level = bool(_LEVEL.search(PERCENT.sub(' [percent] ', sentence)) or MONEY.search(sentence))
    bare_level = False
    bare_text = re.sub(PERIOD_WORDS['24h'], ' [period] ', PERCENT.sub(' [percent] ', sentence), flags=re.I)
    for names in [ASSET_ALIASES.get(k, ()) for k in matches] + [('petrolio', 'oil', 'greggio', 'WTI')]:
        for name in names:
            if re.search(r'(?<!\w)' + re.escape(name) + r'(?:\s+(?:price|prezzo|quotazione))?\s*[:=]?\s*[$€]?\s*\d+(?:[.,]\d+)*(?=$|[\s.!?;,:])', bare_text, re.I):
                bare_level = True
    level = level or bare_level
    # Spot and futures, even for the same commodity, are different measures.
    if (re.search(r'\b(?:XAU\s*/?\s*USD|spot\s+(?:gold|brent)|(?:gold|oro|brent|petrolio)\s+spot)\b', sentence, re.I)
            and (level or has_pct or direction)):
        return 'commodity: unqualified spot benchmark'
    if re.search(r'\b(?:WTI|West Texas Intermediate)\b', sentence, re.I) and (has_pct or direction or level):
        return 'oil: unqualified WTI benchmark'
    if oil and 'oil_brent' not in matches and (level or has_pct or direction):
        return 'oil: ambiguous or unsupported benchmark'
    if not matches:
        return None
    # Don't interpret a percentage value introduced by "at" as a price.
    masked = PERCENT.sub(' [percent] ', sentence)
    # Instrument labels themselves can contain numbers or «a dieci anni».
    masked = re.sub(US_10Y, ' [instrument] ', masked, flags=re.I)
    for key in matches:
        for name in ASSET_ALIASES.get(key, ()):
            masked = re.sub(r'(?<!\w)' + re.escape(name) + r'(?!\w)', ' [instrument] ', masked, flags=re.I)
    if _LEVEL.search(masked) or MONEY.search(masked) or bare_level:
        return 'market: absolute level reserved for source renderer'
    if not has_pct and direction:
        if re.search(r'\b(?:potrebbe|potrebbero|could|might|may)\b', sentence, re.I):
            return None
        # A bare direction can be news context, but no current market movement
        # without an explicit dated period and validated numerical change.
        # Direct quotes are removed and reconstructed from the rows.
        return 'market: unquantified direction'
    return None


def _market_sentence_issue(sentence, market, strict=False):
    sentence = normalize_text(sentence)
    # "Stable" is a claim too: without a feed change it cannot be said.
    if re.search(r'\bBTP\b', sentence) and re.search(FLAT_WORDS, sentence, re.I) and \
            not PERCENT.search(str((market.get('btp_10y') or {}).get('change', ''))):
        return 'btp_10y: change not available'
    matches = _assets(sentence)
    if __issue := _level_issue(sentence, market, matches):
        return __issue
    # A reciprocal is not the same instrument. Do not copy its sign or
    # calculate a rounded inverse from the displayed rounded percentage.
    # Leave only the canonical EUR/USD row, even if an inverse is plausible.
    if 'usd_eur' in matches and (PERCENT.search(sentence) or
            re.search(DIRECTION_UP + '|' + DIRECTION_DOWN + '|' + FLAT_WORDS, sentence, re.I)):
        return 'usd_eur: inverse pair not independently qualified'
    # Feed changes are relative percentages, never an asserted number of basis
    # points or percentage points. A yield level/delta requires separate data.
    if set(matches) & {'us_10y', 'btp_10y'} and re.search(r'\b(?:basis points?|percentage points?|punti base|punti percentuali|bps?|pb)\b', sentence, re.I):
        return 'yield: unsupported change unit'
    percentages = list(PERCENT.finditer(sentence))
    if not matches or not percentages:
        return None
    periods = [p for p, pattern in PERIOD_WORDS.items() if re.search(pattern, sentence, re.I)]
    if len(matches) != 1 or len(percentages) != 1 or len(periods) != 1:
        return 'ambiguous asset or period'
    key, period = matches[0], periods[0]
    if period == 'weekly':
        item = (market.get('weekly') or {}).get('btcusd' if key == 'BTC' else key, {})
    elif key in ('BTC', 'ETH', 'SOL', 'BNB'):
        item = ((market.get('crypto') or {}).get('prices') or {}).get(key, {}) if period == '24h' else {}
    else:
        item = market.get(key, {}) if period == 'vs_previous_close' else {}
    change = PERCENT.search(str(item.get('change', '')))
    if not change or item.get('change_period') != period:
        return key + ': missing feed period'
    if period == 'vs_previous_close' and (_named_day_mismatch(sentence, item) or _explicit_session_date_mismatch(sentence, item)):
        return key + ': session day'
    number = _decimal(percentages[0][1])
    clause = next((c for c in re.split(CLAUSES, sentence) if PERCENT.search(c)), sentence)
    if not (re.search(DIRECTION_UP, clause, re.I) or re.search(DIRECTION_DOWN, clause, re.I)):
        clause = sentence
    up = bool(re.search(DIRECTION_UP, clause, re.I))
    down = bool(re.search(DIRECTION_DOWN, clause, re.I))
    sign = percentages[0][1][0]
    if (up or down) and number == 0:
        return key + ': conflicting direction'
    if strict and number and not (up or down) and sign not in '+-−':
        return key + ': direction not stated'
    if (up and down) or (up and sign in '-−') or (down and sign == '+'):
        return key + ': conflicting direction'
    if down:
        number = -abs(number)
    elif up:
        number = abs(number)
    if number != _rounded(_decimal(change[1]), number):
        return key + ':' + period
    return None


def script_market_issues(text, market):
    """Validate asset, period, signed percentage and direction against the feed."""
    return [issue for sentence in split_sentences(text)
            if (issue := _market_sentence_issue(sentence, market))]


def label_market_periods(text, market, language='it'):
    """Name the feed period when a sentence omits it and its number matches it."""
    result = []
    for sentence in split_sentences(text):
        matches = _assets(normalize_text(sentence))
        if len(matches) == 1 and not any(re.search(p, sentence, re.I) for p in PERIOD_WORDS.values()):
            period = '24h' if matches[0] in ('BTC', 'ETH', 'SOL', 'BNB') else 'vs_previous_close'
            end = sentence[-1] if sentence[-1] in '.!?' else '.'
            labelled = sentence.rstrip('.!?') + ', ' + PERIOD_PHRASES[period, language] + end
            if PERCENT.search(sentence) and not _market_sentence_issue(labelled, market):
                sentence = labelled
        result.append(sentence)
    return ' '.join(result)


def clean_market_sentences(text, market):
    """Omit unverifiable market percentages before translation."""
    return ' '.join(sentence for sentence in re.split(r'(?<=[.!?])\s+', text)
                    if not _market_sentence_issue(sentence, market, strict=True))


def _without_market_percentages(text):
    return ' '.join(sentence for sentence in split_sentences(text)
                    if not (re.search(FALSE_YIELD, sentence, re.I) or
                            ('us_10y' in _assets(normalize_text(sentence))) or
                            (PERCENT.search(sentence) and _assets(normalize_text(sentence)))))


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
            if (not translation_quantities_match(data[fields[0]], data[fields[1]])
                    or not market_subject_parity(data[fields[0]], data[fields[1]])):
                for field in fields:
                    data[field] = _without_market_percentages(data[field])
    return briefing

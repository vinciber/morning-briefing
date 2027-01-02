"""Source-bound market overview and narrow rolling-return narrative guard.

The written overview is deterministic: it does not infer a rate trend, a
causal relationship or a completed session from a qualitative model phrase.
It is not a general financial fact checker.
"""
from datetime import date
import re

from audio_chapters import MONTHS_IT, MONTHS_EN
from editorial_policy import market_row_state, narration_market_view
from numeric_guard import PERCENT, _decimal, _assets, DIRECTION_UP, DIRECTION_DOWN
from text_normalize import split_sentences

LABELS = {
    'sp500': ('S&P 500', 'S&P 500'),
    'vix': ('VIX', 'VIX'),
    'us_10y': ('Rendimento Treasury decennale', 'Ten-year Treasury yield'),
    'dxy': ('Indice del dollaro', 'Dollar index'),
    'eur_usd': ('Cambio EUR/USD', 'EUR/USD'),
}
# Avoid causal/temporal conflation of a rolling price return with a separately
# dated article/announcement. No timestamped event-to-return attribution feed.
_LINK = re.compile(r'\b(?:dopo (?:che|i|il|la|le|l[’\']|un[oa]?)|in seguito a|a seguito di|'
                   r'in risposta a|a causa di|per via di|sulla scia di|grazie a|'
                   r'after|following|in response to|as a result of|due to|because of|because|'
                   r'on the back of|driven by|triggered by|amid)\b', re.I)
_ROLLING = re.compile(r'\b(?:24\s*(?:ore|hours|h)|ventiquattro ore)\b', re.I)
_CRYPTO = {'BTC', 'ETH', 'SOL', 'BNB'}


def rolling_link_issue(sentence):
    return bool(_CRYPTO.intersection(_assets(sentence)) and _ROLLING.search(sentence)
                and PERCENT.search(sentence) and
                re.search(DIRECTION_UP + '|' + DIRECTION_DOWN, sentence, re.I)
                and _LINK.search(sentence))


def clean_rolling_links(text):
    return ' '.join(s for s in split_sentences(text) if not rolling_link_issue(s))


def _fmt(v, lang):
    return format(abs(v).normalize(), 'f').replace('.', ',' if lang == 0 else '.') + '%'


def written_snapshot(market, day, *, sunday=False):
    """Report each selected row with its own date and directional percentage."""
    period = 'weekly' if sunday else 'vs_previous_close'
    rows = (market.get('weekly') or {}) if sunday else market
    out = [[], []]
    for key, names in LABELS.items():
        row = rows.get(key)
        if market_row_state(row, period, day) != 'available_dated':
            continue
        v = _decimal(PERCENT.fullmatch(str(row['change']).strip())[1])
        d = date.fromisoformat(row['session_end' if sunday else 'session_date'])
        for lang in (0, 1):
            month = (MONTHS_IT if lang == 0 else MONTHS_EN)[d.month - 1]
            when = f'{d.day} {month} {d.year}' if lang == 0 else f'{month} {d.day}, {d.year}'
            if sunday:
                start = date.fromisoformat(row['session_start'])
                sm = (MONTHS_IT if lang == 0 else MONTHS_EN)[start.month - 1]
                before = f'{start.day} {sm} {start.year}' if lang == 0 else f'{sm} {start.day}, {start.year}'
                when = f'{before} → {when}'
            elif key == 'eur_usd':
                when = ('quotazione del ' if lang == 0 else 'quote on ') + when
            sign = '+' if v > 0 else '-' if v < 0 else ''
            relative = (' relativo' if lang == 0 else ' relative') if key == 'us_10y' else ''
            out[lang].append(f'{names[lang]} ({when}): {sign}{_fmt(v, lang)}{relative}.')
    if not out[0]:
        return ('Dati di mercato datati insufficienti per una sintesi verificabile.',
                'Insufficient dated market data for a verified overview.')
    return tuple(' '.join(t) for t in out)


def ground_written_overview(briefing, market, day, *, sunday=False):
    """Keep the editorial sentiment label/score; ground its explanation and
    written market recap in actual comparable rows, never raw model inference."""
    it, en = written_snapshot(market, day, sunday=sunday)
    from market_fallbacks import fallback_sentences
    it = ' '.join([it] + fallback_sentences(narration_market_view(market, day), 'it'))
    en = ' '.join([en] + fallback_sentences(narration_market_view(market, day), 'en'))
    briefing['market_impact_summary'] = {'it': it, 'en': en}
    sentiment = briefing.get('sentiment')
    if isinstance(sentiment, dict):
        sentiment['reason_it'] = 'Valutazione editoriale del rischio; dati osservati: ' + it
        sentiment['reason_en'] = 'Editorial risk assessment; observed data: ' + en
    return briefing

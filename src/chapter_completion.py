"""Guarantee that the market chapters of an edition carry verified figures.

Runs after translation: a chapter without a figure for its own instruments is
completed in both languages with sentences written from the feed, so they never
depend on the translator. Every daily figure names its session date. When the
feed cannot fill a required chapter, the edition is refused.
"""
from datetime import date

from audio_chapters import MONTHS_EN, MONTHS_IT, TITLES
from numeric_guard import ASSETS, PERCENT, _assets, _decimal
from text_normalize import normalize_text, split_sentences

ALL = ('sp500', 'nasdaq', 'dow', 'stoxx_600', 'ftse_mib', 'nikkei', 'shanghai', 'hang_seng')
ASIA = ('nikkei', 'shanghai', 'hang_seng')
WEST = ('sp500', 'nasdaq', 'stoxx_600', 'ftse_mib')
ORDER = ('intro', 'finance', 'chiusure', 'notizie', 'wall_street', 'europa', 'asia', 'occidente',
         'geopolitica', 'commodities', 'macro', 'crypto', 'close')
NAMES = {key: (names[0], names[0]) for key, names in ASSETS.items()}
# The feed figure is the EXSA ETF, not the index.
NAMES['stoxx_600'] = ('Il proxy EXSA dello STOXX 600', 'The EXSA proxy for STOXX 600')
NAMES['BTC'] = ('Bitcoin', 'Bitcoin')
NAMES['us_10y'] = ('Il rendimento del Treasury a dieci anni', 'The US ten-year Treasury yield')


def _required(chapters, saturday, sunday):
    if any(c['id'] == 'finance' for c in chapters):
        required = {'finance': ASIA + WEST}
    elif saturday:
        required = {'chiusure': ALL}
    elif sunday:
        required = {'wall_street': ('sp500', 'nasdaq', 'dow'), 'europa': ('stoxx_600', 'ftse_mib'), 'asia': ASIA}
    else:
        required = {'asia': ASIA, 'occidente': WEST}
    required['crypto'] = ('BTC', 'ETH', 'SOL')
    return required


def _periods(item, period):
    if period == '24h':
        return 'nelle 24 ore', 'over 24 hours'
    if period == 'weekly':
        return 'nella settimana', 'over the week'
    try:
        day = date.fromisoformat(str(item.get('session_date')))
    except ValueError:
        return None  # an undated close could be read as today's
    return (f'rispetto alla chiusura precedente, nella seduta del {day.day} {MONTHS_IT[day.month - 1]}',
            f'versus the previous close, in the {MONTHS_EN[day.month - 1]} {day.day} session')


def _sentences(key, item, period):
    match = PERCENT.search(str((item or {}).get('change', '')))
    if not match or item.get('change_period') != period or not (tail := _periods(item, period)):
        return None
    value = _decimal(match[1])
    number = f'{value:+}' if value else '0'
    words = (('in rialzo', 'up') if value > 0 else ('in calo', 'down') if value < 0
             else ('invariato', 'unchanged'))
    return (f"{NAMES[key][0]} {words[0]}, {number.replace('.', ',')}% {tail[0]}.",
            f'{NAMES[key][1]} {words[1]}, {number}% {tail[1]}.')


def _fallback(chapter_id, keys, market, sunday):
    if chapter_id == 'crypto':
        item = ((market.get('crypto') or {}).get('prices') or {}).get('BTC')
        pairs = [_sentences('BTC', item, '24h')]
    else:
        source = (market.get('weekly') or {}) if sunday else market
        period = 'weekly' if sunday else 'vs_previous_close'
        pairs = [_sentences(key, source.get(key), period) for key in keys]
    pairs = [p for p in pairs if p]
    return tuple(' '.join(p[i] for p in pairs) for i in (0, 1))


def _has_figure(text, keys):
    return any(set(_assets(s)) & set(keys) and PERCENT.search(s)
               for s in split_sentences(normalize_text(text)))


def complete_chapters(italian, english, market, *, saturday=False, sunday=False):
    """Return (italian, english, missing ids). Missing ids mean: do not publish."""
    by_it = {c['id']: dict(c) for c in italian}
    by_en = {c['id']: dict(c) for c in english}
    missing = []
    for chapter_id, keys in _required(italian, saturday, sunday).items():
        chapter = by_it.get(chapter_id)
        if chapter and _has_figure(chapter['text'], keys):
            continue
        extra = _fallback(chapter_id, keys, market, sunday)
        if not extra[0]:
            # The Sunday recap may stand on its narrative when weekly data is absent.
            if not (chapter and sunday and chapter_id != 'crypto'):
                missing.append(chapter_id)
            continue
        for index, (chapters, text) in enumerate(zip((by_it, by_en), extra)):
            if chapter_id in chapters:
                chapters[chapter_id]['text'] = f"{chapters[chapter_id]['text']} {text}".strip()
            else:
                chapters[chapter_id] = {'id': chapter_id, 'title': TITLES[chapter_id][index], 'text': text}
    # A weekly US yield change belongs in Wall Street, explicitly distinguished
    # from the percentage yield level or a bond's total return. The sentence
    # is bilingual and deterministic even if the translated yield was rejected.
    if sunday and 'wall_street' in by_it and 'wall_street' in by_en:
        item = (market.get('weekly') or {}).get('us_10y')
        pair = _sentences('us_10y', item, 'weekly')
        if pair:
            for index, chapters in enumerate((by_it, by_en)):
                chapter = chapters['wall_street']
                kept = [sentence for sentence in split_sentences(chapter['text'])
                        if 'us_10y' not in _assets(normalize_text(sentence))]
                chapter['text'] = ' '.join(kept + [pair[index]])
    ordered = lambda chapters: sorted(chapters.values(), key=lambda c: ORDER.index(c['id']))
    return ordered(by_it), ordered(by_en), sorted(missing)

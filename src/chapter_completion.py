"""Guarantee that the market chapters of an edition carry verified figures.

A chapter the checks left without any figure is completed with sentences built
from the feed. When the feed cannot fill an empty chapter, the edition is refused.
"""
from audio_chapters import TITLES
from numeric_guard import ASSETS, PERCENT, _assets, _decimal, _market_sentence_issue
from text_normalize import normalize_text, split_sentences

ALL = ('sp500', 'nasdaq', 'dow', 'stoxx_600', 'ftse_mib', 'nikkei', 'shanghai', 'hang_seng')
ASIA = ('nikkei', 'shanghai', 'hang_seng')
WEST = ('sp500', 'nasdaq', 'stoxx_600', 'ftse_mib')
ORDER = ('intro', 'finance', 'chiusure', 'notizie', 'wall_street', 'europa', 'asia', 'occidente',
         'geopolitica', 'commodities', 'macro', 'crypto', 'close')


def _required(chapters, saturday, sunday):
    if any(c['id'] == 'finance' for c in chapters):
        return {'finance': ASIA + WEST}
    if saturday:
        return {'chiusure': ALL}
    if sunday:
        return {'wall_street': ('sp500', 'nasdaq', 'dow'), 'europa': ('stoxx_600', 'ftse_mib'), 'asia': ASIA}
    return {'asia': ASIA, 'occidente': WEST}


def _sentence(name, item, period, tail, market):
    match = PERCENT.search(str((item or {}).get('change', '')))
    if not match or item.get('change_period') != period:
        return None
    value = _decimal(match[1])
    word = 'in rialzo' if value > 0 else 'in calo' if value < 0 else 'invariato'
    number = (f'{value:+}' if value else '0,0').replace('.', ',')
    sentence = f'{name} {word}, {number}% {tail}.'
    return None if _market_sentence_issue(sentence, market) else sentence


def _fallback(chapter_id, keys, market, sunday):
    if chapter_id == 'crypto':
        item = ((market.get('crypto') or {}).get('prices') or {}).get('BTC')
        return _sentence('Bitcoin', item, '24h', 'nelle 24 ore', market) or ''
    sentences = []
    for key in keys:
        item = (market.get('weekly') or {}).get(key) if sunday else market.get(key)
        period, tail = (('weekly', 'nella settimana') if sunday else
                        ('vs_previous_close', 'rispetto alla chiusura precedente'))
        sentences.append(_sentence(ASSETS[key][0], item, period, tail, market))
    return ' '.join(s for s in sentences if s)


def _has_figure(text):
    return any(_assets(s) and PERCENT.search(s) for s in split_sentences(normalize_text(text)))


def complete_chapters(chapters, market, *, saturday=False, sunday=False):
    """Return (chapters, missing ids). `missing` non-empty means do not publish."""
    by_id = {c['id']: c for c in chapters}
    required = _required(chapters, saturday, sunday)
    required['crypto'] = ()
    missing = []
    for chapter_id, keys in required.items():
        chapter = by_id.get(chapter_id)
        if chapter and _has_figure(chapter['text']):
            continue
        extra = _fallback(chapter_id, keys, market, sunday)
        if chapter and extra:
            chapter['text'] = f"{chapter['text']} {extra}".strip()
        elif extra:
            by_id[chapter_id] = {'id': chapter_id, 'title': TITLES[chapter_id][0], 'text': extra}
        elif not chapter:
            missing.append(chapter_id)
    return sorted(by_id.values(), key=lambda c: ORDER.index(c['id'])), sorted(missing)

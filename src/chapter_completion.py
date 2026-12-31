"""Guarantee that the market chapters of an edition carry verified figures.

Runs after translation: a chapter without a figure for its own instruments is
completed in both languages with sentences written from the feed, so they never
depend on the translator. Every daily figure names its session date. When the
feed cannot fill a required chapter, the edition is refused.
"""
from datetime import date
import re

from audio_chapters import MONTHS_EN, MONTHS_IT, TITLES
from numeric_guard import ASSETS, PERCENT, _assets, _decimal
from text_normalize import normalize_text, split_sentences
from spoken_markets import render_groups, notable_crypto
from editorial_policy import EXTRA_WEST, SUNDAY_WALL, SUNDAY_EUROPE, SUNDAY_COMMODITIES

ALL = ('sp500', 'nasdaq', 'dow', 'stoxx_600', 'ftse_mib', 'nikkei', 'shanghai', 'hang_seng')
ASIA = ('nikkei', 'shanghai', 'hang_seng')
WEST = ('sp500', 'nasdaq', 'stoxx_600', 'ftse_mib')
ORDER = ('intro', 'finance', 'chiusure', 'wall_street', 'europa', 'asia', 'occidente',
         'geopolitica', 'commodities', 'notizie', 'macro', 'crypto', 'close')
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
    period = '24h' if chapter_id == 'crypto' else 'weekly' if sunday else 'vs_previous_close'
    return render_groups(keys, market, period)


def _has_figure(text, keys):
    return any(set(_assets(s)) & set(keys) and PERCENT.search(s)
               for s in split_sentences(normalize_text(text)))


def _unsupported_altcoin_absence(sentence):
    # Broad no-movement claims are unnecessary, and may be false when the
    # model overlooks a coin or its data is absent. Only remove the stock phrase.
    return bool(re.search(r'\baltcoins?\b', sentence, re.I) and re.search(
        r'\b(?:nessun\w*|non\s+(?:si\s+)?(?:sono|hanno|registr\w+|osserv\w+)|no)\b.*?'
        r'\b(?:moviment\w*|movement\w*|moves?|variation\w*|variazion\w*)\b', sentence, re.I))


# These are the provider's recurring filler templates, not a general NLP rewrite.
_STOCK_SENTIMENT = re.compile(r'^(?:Il sentiment di mercato (?:è marcato|è caratterizzato) da un valore|Market sentiment is (?:marked|characterized) by a value|Il Fear & Greed è a|Fear & Greed(?: index)? is at|The Fear & Greed(?: index)? is at)\b', re.I)
_FEAR_CLASSES = {'extreme fear': ('paura estrema', 'extreme fear'), 'fear': ('paura', 'fear'),
                 'neutral': ('neutralità', 'neutral'), 'greed': ('avidità', 'greed'),
                 'extreme greed': ('avidità estrema', 'extreme greed')}


def _shorten_stock_sentiment(italian, english, market):
    if not italian or not english:
        return
    sentiment = (market.get('crypto') or {}).get('fear_greed') or {}
    value = str(sentiment.get('value', ''))
    label = _FEAR_CLASSES.get(str(sentiment.get('class', '')).lower())
    if not re.fullmatch(r'\d{1,3}', value) or not 0 <= int(value) <= 100 or not label:
        return  # do not manufacture a sentiment reading
    parts = [split_sentences(c['text']) for c in (italian, english)]
    matches = [[i for i, sentence in enumerate(sentences) if _STOCK_SENTIMENT.match(sentence)] for sentences in parts]
    if any(len(indices) != 1 for indices in matches):
        return
    # Only replace when both languages express this reading, not a different fact.
    if any(not re.search(r'(?<!\d)' + re.escape(value) + r'(?!\d)', sentences[indices[0]])
           for sentences, indices in zip(parts, matches)):
        return
    replacements = (f'L’indice di paura e avidità è a {value}, in zona di {label[0]}.',
                    f'The Fear and Greed Index is at {value}, in the {label[1]} range.')
    for c, sentences, indices, replacement in zip((italian, english), parts, matches, replacements):
        sentences[indices[0]] = replacement
        c['text'] = ' '.join(sentences)


def complete_chapters(italian, english, market, *, saturday=False, sunday=False):
    """Return (italian, english, missing ids). Missing ids mean: do not publish."""
    by_it = {c['id']: dict(c) for c in italian}
    by_en = {c['id']: dict(c) for c in english}
    missing = []
    for chapter_id, keys in _required(italian, saturday, sunday).items():
        chapter = by_it.get(chapter_id)
        if chapter_id == 'crypto':
            _shorten_stock_sentiment(by_it.get(chapter_id), by_en.get(chapter_id), market)
            # Report all material 24h moves from the structured feed, not a
            # generic "no notable moves" from the model. Preserve other prose.
            for chapters in (by_it, by_en):
                if chapter_id in chapters:
                    current = chapters[chapter_id]
                    current['text'] = ' '.join(sentence for sentence in split_sentences(current['text'])
                                               if not _unsupported_altcoin_absence(sentence))
            if not (chapter and _has_figure(chapter['text'], ('BTC', 'ETH', 'SOL', 'BNB'))) and not render_groups(('BTC',), market, '24h')[0]:
                missing.append(chapter_id)
                continue
            keys = ('BTC',) + notable_crypto(market)
            if chapter and chapter['text']:
                keys = tuple(key for key in keys if not _has_figure(chapter['text'], (key,)))
            if not keys:
                continue
        else:
            # Preserve the original publication gate for core equity chapters,
            # even if an optional asset happens to be available. Recover all
            # other verified required/optional figures, not merely one per group.
            if not (chapter and _has_figure(chapter['text'], keys)) and not _fallback(chapter_id, keys, market, sunday)[0]:
                if not (chapter and sunday):
                    missing.append(chapter_id)
                    continue
            if chapter_id in ('finance', 'chiusure', 'occidente') and not sunday:
                keys = tuple(dict.fromkeys(keys + EXTRA_WEST))
            elif sunday and chapter_id == 'wall_street':
                keys = SUNDAY_WALL
            elif sunday and chapter_id == 'europa':
                keys = SUNDAY_EUROPE
            if chapter and chapter['text']:
                # Avoid repeating assets already narrated in another chapter.
                all_text = ' '.join(c['text'] for c in by_it.values())
                keys = tuple(key for key in keys if not _has_figure(all_text, (key,)))
            if not keys:
                continue
        extra = _fallback(chapter_id, keys, market, sunday)
        if not extra[0]:
            # A pre-existing verified crypto figure is enough when other rows
            # are unavailable. Do not invent missing data.
            if chapter_id == 'crypto' and chapter and _has_figure(chapter['text'], ('BTC', 'ETH', 'SOL', 'BNB')):
                continue
            # Existing verified core figure remains sufficient when optional rows are absent.
            if chapter_id != 'crypto' and chapter and _has_figure(chapter['text'], _required(italian, saturday, sunday)[chapter_id]):
                continue
            # The Sunday recap may stand on its narrative when weekly data is absent.
            if not (chapter and sunday and chapter_id != 'crypto'):
                missing.append(chapter_id)
            continue
        for index, (chapters, text) in enumerate(zip((by_it, by_en), extra)):
            if chapter_id in chapters:
                if chapter_id == 'crypto':
                    sentences = split_sentences(chapters[chapter_id]['text'])
                    position = next((i for i, sentence in enumerate(sentences) if re.search(
                        r'\b(?:sentiment|fear|paura)\b', sentence, re.I)), len(sentences))
                    sentences.insert(position, text)
                    chapters[chapter_id]['text'] = ' '.join(sentences).strip()
                else:
                    chapters[chapter_id]['text'] = f"{chapters[chapter_id]['text']} {text}".strip()
            else:
                chapters[chapter_id] = {'id': chapter_id, 'title': TITLES[chapter_id][index], 'text': text}
    if sunday:
        all_text = ' '.join(c['text'] for c in by_it.values())
        keys = tuple(key for key in SUNDAY_COMMODITIES if not _has_figure(all_text, (key,)))
        pair = render_groups(keys, market, 'weekly')
        if pair[0]:
            for i, chapters in enumerate((by_it, by_en)):
                if 'commodities' in chapters:
                    chapters['commodities']['text'] += ' ' + pair[i]
                else:
                    chapters['commodities'] = {'id': 'commodities', 'title': TITLES['commodities'][i], 'text': pair[i]}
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

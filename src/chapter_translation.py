"""Translate narration chapters, retrying only the chapters that do not conform."""
import json
import logging

from audio_chapters import TITLES, validate_narrative
from claim_guard import claim_parity, drop_claim_sentences
from numeric_guard import PERCENT, _assets, script_market_issues, translation_quantities_match
from text_normalize import normalize_text, split_sentences

MAX_CHAPTER_RETRIES = 3
LOG = logging.getLogger(__name__)


class TranslationError(ValueError):
    """Carries a content-free fingerprint for the attempt ledger."""

    def __init__(self, problems):
        # An unreadable or partial response is a provider fault, not a rejected translation.
        faults = {'unreadable', 'missing', 'empty', 'duplicate'}
        kind = 'transient' if faults & set(problems.values()) else 'semantic'
        self.fingerprint = f'{kind}:translation:' + ','.join(
            f'{cid}={code}' for cid, code in sorted(problems.items()))
        super().__init__('English audio chapters are not conforming: ' + self.fingerprint)


def _items(response):
    """Raise ValueError when the chapter list cannot be read as JSON."""
    value = response.get('audio_chapters_en') if isinstance(response, dict) else None
    if isinstance(value, str):
        value = json.loads(value)
    return [c for c in value if isinstance(c, dict)] if isinstance(value, list) else []


def check_chapter(source, items, market):
    """Return (chapter, None) or (None, problem code)."""
    matches = [c for c in items if c.get('id') == source['id']]
    if len(matches) != 1:
        return None, 'duplicate' if matches else 'missing'
    valid = validate_narrative(matches, 'en')
    if not valid:
        return None, 'empty'
    text = valid[0]['text']
    if not translation_quantities_match(source['text'], text):
        return None, 'quantities'
    if script_market_issues(text, market):
        return None, 'market_period'
    if not claim_parity(source['text'], text):
        return None, 'claims'
    return dict(valid[0], title=TITLES[source['id']][1]), None


# A chapter of figures only can be dropped: it is rebuilt from the feed afterwards.
MARKET_CHAPTERS = ('finance', 'chiusure', 'wall_street', 'europa', 'asia', 'occidente', 'crypto')
RECOVERABLE = ('claims', 'market_period', 'quantities')


def _drop_market_sentences(text):
    return ' '.join(s for s in split_sentences(text)
                    if not (PERCENT.search(s) and _assets(normalize_text(s))))


def _log_cut(chapter_id, problem, before, after):
    """Content-free trace of what the safety net removed (Italian sentences)."""
    LOG.warning('Briefing cut: chapter=%s reason=%s sentences_removed=%d of %d', chapter_id, problem,
                len(split_sentences(before)) - len(split_sentences(after)), len(split_sentences(before)))


def _last_resort(source, items, problem, market):
    """Drop the offending statements from both languages and keep the rest.

    Return the translated chapter, 'drop' to leave the chapter out, or None.
    """
    matches = [c for c in items or [] if c.get('id') == source['id']]
    if len(matches) != 1 or not isinstance(matches[0].get('text'), str):
        return None
    italian, english = source['text'], matches[0]['text']
    tried, reason = set(), problem
    while problem in RECOVERABLE:
        drop = drop_claim_sentences if problem == 'claims' else _drop_market_sentences
        if drop in tried:
            break
        tried.add(drop)
        italian, english = drop(italian), drop(english)
        if not italian or not english:
            _log_cut(source['id'], reason, source['text'], '')
            return 'drop'
        result, problem = check_chapter(dict(source, text=italian), [dict(matches[0], text=english)], market)
        if result:
            _log_cut(source['id'], reason, source['text'], italian)
            source['text'] = italian
            return result
    if source['id'] in MARKET_CHAPTERS and problem != 'claims':
        _log_cut(source['id'], reason, source['text'], '')
        return 'drop'
    return None


def translate_chapters(call, source, market, logger=None):
    """`call(chapters)` returns the parsed model JSON. Fail closed if incomplete.

    A source chapter may be shortened in place (see `_last_resort`).
    """
    def attempt(chapters):
        try:
            items = _items(call(chapters))
        except ValueError:
            items = None
        if logger:
            logger.info('Translation requested=%s returned=%s',
                        [c['id'] for c in chapters], [c.get('id') for c in items or [] if c.get('id') in TITLES])
        return items

    candidates = {}

    def check(chapter, items):
        if items is None:
            return None, 'unreadable'
        result, problem = check_chapter(chapter, items, market)
        if problem in RECOVERABLE:
            candidates[chapter['id']] = items
        return result, problem

    if not source:
        return []
    done, problems = {}, {}
    items = attempt(source)
    for chapter in source:
        result, problem = check(chapter, items)
        if result:
            done[chapter['id']] = result
        else:
            problems[chapter['id']] = problem

    retries = MAX_CHAPTER_RETRIES
    # One pass per chapter first, then a second one if budget remains.
    for _ in range(2):
        for chapter in source:
            if chapter['id'] not in problems or not retries:
                continue
            retries -= 1
            result, problem = check(chapter, attempt([chapter]))
            if result:
                done[chapter['id']] = result
                del problems[chapter['id']]
            else:
                problems[chapter['id']] = problem
    for chapter in list(source):
        if problems.get(chapter['id']) in RECOVERABLE:
            result = _last_resort(chapter, candidates.get(chapter['id']), problems[chapter['id']], market)
            if result == 'drop':
                source.remove(chapter)
                del problems[chapter['id']]
            elif result:
                done[chapter['id']] = result
                del problems[chapter['id']]
    if problems:
        raise TranslationError(problems)
    return [done[c['id']] for c in source]

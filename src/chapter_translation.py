"""Translate narration chapters, retrying only the chapters that do not conform."""
import json

from audio_chapters import TITLES, validate_narrative
from claim_guard import claim_parity
from numeric_guard import script_market_issues, translation_quantities_match

MAX_CHAPTER_RETRIES = 3


class TranslationError(ValueError):
    """Carries a content-free fingerprint for the attempt ledger."""

    def __init__(self, problems):
        # An unreadable response is a provider fault, not a rejected translation.
        kind = 'transient' if 'unreadable' in problems.values() else 'semantic'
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


def translate_chapters(call, source, market, logger=None):
    """`call(chapters)` returns the parsed model JSON. Fail closed if incomplete."""
    def attempt(chapters):
        try:
            items = _items(call(chapters))
        except ValueError:
            items = None
        if logger:
            logger.info('Translation requested=%s returned=%s',
                        [c['id'] for c in chapters], [c.get('id') for c in items or [] if c.get('id') in TITLES])
        return items

    def check(chapter, items):
        return (None, 'unreadable') if items is None else check_chapter(chapter, items, market)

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
    if problems:
        raise TranslationError(problems)
    return [done[c['id']] for c in source]

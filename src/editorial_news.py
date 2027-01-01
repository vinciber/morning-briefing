"""Conservative bilingual fallback from the existing article summaries.

This is not a general entailment checker. Source excerpts must be present in
original input, both summaries must pass the existing quantity/claim gates, and
no new causal or numeric claims may be introduced by the fallback renderer.
"""
from collections import Counter
from decimal import Decimal
import re
from claim_guard import evidence, sentence_issue, claim_parity
from numeric_guard import (quantities, translation_quantities_match, market_subject_parity,
                           script_market_issues)
from text_normalize import normalize_text, split_sentences
from editorial_policy import canonical_url, source_mentioned, evidence_identity
from news_metric_guard import trade_issue, trade_parity
from editorial_semantics import semantic_issue
from market_direction import rolling_link_issue


def _normalized(value):
    return ' '.join(normalize_text(str(value or '')).split())


def _numbers(text):
    return Counter(Decimal(s.replace(',', '.')) for s in re.findall(r'(?<![\w.,])\d+(?:[.,]\d+)?', text))


def verified_source_excerpt(article, proposed):
    excerpt = _normalized(proposed)
    title = _normalized(article.get('title'))
    snippet = _normalized(str(article.get('snippet') or '')[:180])
    if 5 <= len(excerpt.split()) <= 20 and (excerpt in snippet or excerpt in title):
        return excerpt
    return None


def safe_summary_pair(article, market):
    """Use an article summary only when its explicit supporting excerpt exists.

    This is an evidence/format check, not certification of every paraphrase.
    Raw fallback snippets and unsigned translated quantities are not trusted.
    """
    snippet = _normalized(article.get('snippet'))[:240]
    title = _normalized(article.get('title'))
    excerpt = verified_source_excerpt(article, article.get('source_evidence'))
    if not excerpt:
        return None
    it, en = (_normalized(article.get(f'summary_{lang}')) for lang in ('it', 'en'))
    if not all(6 <= len(s.split()) <= 35 and not re.search(r'https?://|\n|\b(?:see|consulta) (?:the|l[’\'])', s, re.I) for s in (it,en)):
        return None
    if it.casefold() == en.casefold() or it.casefold() == snippet.casefold() and en.casefold() == snippet.casefold():
        return None
    # To avoid injecting a new numerical claim, both languages must agree and
    # all numbers in a summary must be present in the original article excerpt/title.
    raw = title + ' ' + snippet
    raw_numbers = _numbers(raw)
    if _numbers(it) - raw_numbers or _numbers(en) - raw_numbers:
        return None
    if not translation_quantities_match(it, en) or not market_subject_parity(it, en) or not claim_parity(it, en) or not trade_parity(it, en):
        return None
    source_quantities = quantities(raw, 'it') | quantities(raw, 'en')
    if quantities(it, 'it') - source_quantities or quantities(en, 'en') - source_quantities:
        return None
    supported = evidence([raw], market)
    if any(script_market_issues(s, market) or sentence_issue(s, supported) or trade_issue(s,[article]) or semantic_issue(s,[article]) or rolling_link_issue(s) for s in split_sentences(it) + split_sentences(en)):
        return None
    return (it.rstrip('.!?') + '.', en.rstrip('.!?') + '.')


def restore_source_context(italian, english, candidates, articles, market, *, max_stories=3, recovered_evidence_ids=None, target='notizie'):
    """Only add source-attributed safe bilingual summaries for missing source coverage.

    Actual model-authored passages are preserved. Source names are a conservative
    dedup key; never assert market impact or editorial completeness from a title.
    """
    from audio_chapters import TITLES
    it, en = [dict(c) for c in italian], [dict(c) for c in english]
    if target not in ('notizie','crypto'):
        raise ValueError('unsupported context target')
    used_it = ' '.join(c['text'] for c in it if c['id']=='crypto') if target=='crypto' else ' '.join(c['text'] for c in it if c['id'] not in ('crypto','close'))
    used_en = ' '.join(c['text'] for c in en if c['id']=='crypto') if target=='crypto' else ' '.join(c['text'] for c in en if c['id'] not in ('crypto','close'))
    by_url = {}
    for a in articles:
        url = canonical_url(a.get('url'))
        if url: by_url.setdefault(url, []).append(a)
    additions = [[], []]
    sources = set()
    for row in candidates:
        source = row['source']
        if source in sources or source_mentioned(source, used_it) or source_mentioned(source, used_en):
            continue
        identity = evidence_identity(row)
        if not identity or row.get('evidence_id') != identity:
            continue
        # Never choose the last record for a URL. Require one coherent identity
        # AND source excerpt/title; conflicts are explicitly unavailable.
        matches = by_url.get(row['url'], [])
        if matches:
            identities = {(evidence_identity(a), _normalized(a.get('title')), _normalized(a.get('snippet'))[:240],
                           _normalized(a.get('summary_it')), _normalized(a.get('summary_en')), _normalized(a.get('source_evidence'))) for a in matches}
            if len(identities) != 1:
                continue
            article = matches[0]
            if evidence_identity(article) != identity or _normalized(article.get('title')) != _normalized(row.get('title')) or _normalized(article.get('snippet'))[:240] != _normalized(row.get('snippet')):
                continue
        else:
            article = row  # a self-contained qualified archive candidate
        pair = safe_summary_pair(article, market)
        if not pair:
            continue
        name = source.split(' (')[0]
        if not name or len(name) > 80 or not re.fullmatch(r"[\w àèéìòù&.'’-]+", name):
            continue
        if target == 'crypto':
            from editorial_policy import strict_datetime
            from audio_chapters import MONTHS_IT, MONTHS_EN
            published = strict_datetime(row.get('published_at'))
            if not published:
                continue
            # A story about yesterday's $50k is not a real-time quote today.
            additions[0].append(f'Il {published.day} {MONTHS_IT[published.month-1]}, {name} riportava: {pair[0]}')
            additions[1].append(f'On {MONTHS_EN[published.month-1]} {published.day}, {name} reported: {pair[1]}')
        else:
            additions[0].append(f'{name} riferisce: {pair[0]}')
            additions[1].append(f'{name} reports: {pair[1]}')
        sources.add(source)
        if recovered_evidence_ids is not None:
            recovered_evidence_ids.append(identity)
        if len(sources) >= max_stories:
            break
    for lang, chapters in enumerate((it, en)):
        text = ' '.join(additions[lang])
        if not text:
            continue
        existing = next((c for c in chapters if c['id'] == target), None)
        if existing:
            existing['text'] += ' ' + text
        else:
            item = {'id': target, 'title': TITLES[target][lang], 'text': text}
            following = ('close',) if target == 'crypto' else ('macro', 'crypto', 'close')
            pos = next((i for i, c in enumerate(chapters) if c['id'] in following), len(chapters))
            chapters.insert(pos, item)
    return it, en, sorted(sources)

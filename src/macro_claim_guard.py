"""No inference of macro surprises from a prior observation.

This pipeline has actual and previous macro values, not a verified consensus
feed. Keep factual market movements, but do not publish model-invented
comparisons to forecasts in generated summaries or narration.
"""
import re
from text_normalize import split_sentences

_MACRO = re.compile(r'\b(?:inflazion\w*|inflation|CPI|IPCA|HICP|PCE|PIL|GDP|NFP|payrolls?|'
                    r'disoccupazion\w*|unemployment|occupazion\w*|employment|'
                    r'consumer prices|prezzi al consumo|dato|statistica|reading|economic data)\b', re.I)
_SURPRISE = re.compile(
    r'\b(?:sotto|sopra|inferior\w*|superior\w*|al di (?:sotto|sopra)|in linea|oltre|'
    r'meno|più|piu|meglio|peggio|batt\w*|delud\w*|conform\w*)\s+(?:(?:di|a|del|delle|dei|alle|ai|le|i|con|rispetto|quanto|dalle|dal)\s+){0,5}'
    r'(?:attes\w*|prevision\w*|consensus|consenso|stim[ae]|previst\w*)\b'
    r'|\b(?:below|above|under|over|ahead of|in line with|matched|met|beat|missed|exceeded|'
    r'lower than|higher than|better than|worse than|less than|more than|weaker than|stronger than|'
    r'short of)\s+(?:(?:the|market|market.s|economists.|analysts.|prior)\s+){0,4}'
    r'(?:expectations?|forecasts?|consensus|estimates?|expected)\b'
    r'|\b\d+(?:[.,]\d+)?\s*%\s*(?:atteso|attesa|previsto|prevista|forecast|expected|consensus)\b'
    r'|\b(?:as expected|come attes[oa]|come previst[oa])\b'
    r'|\b(?:consens[ou]s?|attes[eo]|previsione|forecast|expected)\s+(?:di|of|at|was|era|pari a)?\s*\d+(?:[.,]\d+)?\s*%', re.I)


def macro_surprise_issue(sentence):
    return bool(_MACRO.search(sentence) and _SURPRISE.search(sentence))


def macro_keep_mask(text):
    """Recognize cross-sentence context, without discarding unrelated facts."""
    macro_context = bool(_MACRO.search(text or ''))
    return [not (macro_surprise_issue(sentence) or
                 (macro_context and _SURPRISE.search(sentence)))
            for sentence in split_sentences(text)]


def clean_macro_surprises(text):
    if not isinstance(text, str):
        return text
    mask = macro_keep_mask(text)
    if all(mask):
        return text
    return ' '.join(s for s, keep in zip(split_sentences(text), mask) if keep)


def clean_macro_fields(briefing):
    """Refuse the same unsupported proposition in both written languages."""
    for section, fields in (('sentiment', ('reason_it', 'reason_en')),
                            ('market_impact_summary', ('it', 'en'))):
        data = briefing.get(section)
        if not isinstance(data, dict):
            continue
        texts = [data.get(field) for field in fields]
        cleaned = [clean_macro_surprises(text) for text in texts]
        if cleaned == texts:
            continue
        if not all(isinstance(text, str) for text in texts):
            for field, text in zip(fields, cleaned):
                data[field] = text
            continue
        parts = [split_sentences(text) for text in texts]
        if len(parts[0]) != len(parts[1]):
            data.update({field: '' for field in fields})
            continue
        masks = [macro_keep_mask(text) for text in texts]
        kept = [pair for pair, keep_it, keep_en in zip(zip(*parts), *masks) if keep_it and keep_en]
        for i, field in enumerate(fields):
            data[field] = ' '.join(pair[i] for pair in kept)
    return briefing

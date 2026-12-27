"""Conservative headline protection for production-rate figures.

An original headline alone is not evidence that a production rate belongs to
a field, company or country, nor that it is already achieved. In this narrow
domain use a neutral bilingual headline when generated copy contains a rate;
the original article still remains available via its source link.
"""
import re

from text_normalize import split_sentences

# Detect units even if the model writes the number in words, inserts "di",
# or uses financial shorthand. The scope/modality is still unverified.
_RATE = re.compile(
    r'\b(?:bpd|b/d|bopd|(?:barrels?|baril[ei])\s+(?:of oil\s+|di petrolio\s+)?'
    r'(?:per day|a day|al giorno|giornalier\w*|/day|/giorno))\b', re.I)
# Country is retained only where explicitly named in the original headline.
_COUNTRIES = (
    (r'\bIraq\b', 'Iraq', 'Iraq'),
    (r'\b(?:Saudi Arabia|Arabia Saudita)\b', 'Arabia Saudita', 'Saudi Arabia'),
    (r'\b(?:United Arab Emirates|UAE|Emirati Arabi Uniti)\b', 'Emirati Arabi Uniti', 'United Arab Emirates'),
    (r'\b(?:United States|Stati Uniti|USA)\b', 'Stati Uniti', 'United States'),
    (r'\bIran\b', 'Iran', 'Iran'),
    (r'\bVenezuela\b', 'Venezuela', 'Venezuela'),
    (r'\b(?:Brazil|Brasile)\b', 'Brasile', 'Brazil'),
)


def guard_article_quantities(articles):
    for article in articles:
        title = article.get('title') or ''
        # Scope cannot be inferred merely from a number matching the source.
        if any(_RATE.search(article.get(field) or '') for field in ('title_it', 'title_en')):
            country = next(((it, en) for pattern, it, en in _COUNTRIES
                            if re.search(pattern, title, re.I)), ('', ''))
            article['title_it'] = (country[0] + ': ' if country[0] else '') + 'Prospettive della produzione petrolifera'
            article['title_en'] = (country[1] + ': ' if country[1] else '') + 'Oil production outlook'
        # Neither an exact figure nor the headline establishes a scope/modal
        # match in a summary. Omit the unverified sentence and retain the link.
        for key, fallback in (
            ('summary_it', 'Per i dettagli sulla produzione, consulta l’articolo originale.'),
            ('summary_en', 'See the original article for production details.'),
        ):
            value = article.get(key)
            if isinstance(value, str) and _RATE.search(value):
                article[key] = ' '.join(s for s in split_sentences(value) if not _RATE.search(s)) or fallback
    return articles

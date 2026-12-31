"""Prepare and inspect text sent to speech synthesis. No audio is evaluated."""
import re
from datetime import date

from text_normalize import normalize_text

ACRONYMS = {
    'it': {'ETF': 'fondo negoziato in borsa', 'BCE': 'Banca centrale europea',
           'ECB': 'Banca centrale europea', 'CPI': 'indice dei prezzi al consumo',
           'PIL': 'prodotto interno lordo', 'PCE': 'indice delle spese per consumi personali', 'QoQ': 'sul trimestre precedente', 'GNL': 'gas naturale liquefatto', 'LNG': 'gas naturale liquefatto'},
    'en': {'ETF': 'exchange traded fund', 'ECB': 'European Central Bank',
           'BCE': 'European Central Bank', 'CPI': 'consumer price index',
           'GDP': 'gross domestic product', 'PCE': 'personal consumption expenditures price index', 'QoQ': 'quarter on quarter', 'LNG': 'liquefied natural gas'},
}


def prepare_voice_text(text, language):
    text = normalize_text(text)
    it = language == 'it'
    months = (('gennaio febbraio marzo aprile maggio giugno luglio agosto settembre ottobre novembre dicembre').split()
              if it else ('January February March April May June July August September October November December').split())
    def spoken_date(m):
        try:
            d = date.fromisoformat(m[0])
        except ValueError:
            return m[0]
        return f'{d.day} {months[d.month - 1]} {d.year}' if it else f'{months[d.month - 1]} {d.day}, {d.year}'
    text = re.sub(r'\b\d{4}-\d{2}-\d{2}\b', spoken_date, text)
    text = text.replace('BCE/ECB', 'BCE' if it else 'ECB')
    # Join thousands groups first, so they are never read as decimals.
    if it:
        # An English-formatted figure inside Italian text (1,432.4).
        text = re.sub(r'(?<![\d.,])(\d{1,3}),(\d{3})\.(\d+)', r'\1\2,\3', text)
        text = re.sub(r'(?<![\d.,])\d{1,3}(?:\.\d{3})+(?![\d%])(?!\.\d)(?!\s*%)',
                      lambda m: m[0].replace('.', ''), text)
    else:
        text = re.sub(r'(?<![\d.,])\d{1,3}(?:,\d{3})+(?!\d)', lambda m: m[0].replace(',', ''), text)
    # Currency sign can precede or follow the numeric sign.
    pattern = (r'(?<!\w)([+-]?)(?:\$|USD\b)\s*([+-]?)(\d+(?:[.,]\d+)?)'
               r'(?:\s*(million|billion|trillion|thousand|milioni|miliardi|bilioni|mila|mln|mld|mn|bn|tn|[MBKT])\b)?'
               r'(?!\w|[.,]\d)')
    def money(m):
        sign = m[1] or m[2]
        n = m[3].replace('.', ' virgola ' if it else ' point ').replace(',', ' virgola ' if it else ' point ')
        prefix = ({'+': 'più ', '-': 'meno '} if it else {'+': 'plus ', '-': 'minus '}).get(sign, '')
        units = {'M': 'milioni', 'B': 'miliardi', 'K': 'mila', 'T': 'bilioni'} if it else {
            'M': 'million', 'B': 'billion', 'K': 'thousand', 'T': 'trillion'}
        aliases = {'MILLION': 'M', 'MILIONI': 'M', 'MLN': 'M', 'MN': 'M',
                   'BILLION': 'B', 'MILIARDI': 'B', 'MLD': 'B', 'BN': 'B',
                   'THOUSAND': 'K', 'MILA': 'K', 'TRILLION': 'T', 'BILIONI': 'T', 'TN': 'T'}
        raw_unit = (m[4] or '').upper()
        unit = units.get(aliases.get(raw_unit, raw_unit))
        return prefix + n + (' ' + unit if unit else '') + (' di dollari' if it and unit else
               ' dollari' if it else ' dollars')
    text = re.sub(pattern, money, text, flags=re.IGNORECASE)
    def percent(m):
        sign, whole, frac = m.groups()
        prefix = ({'+': 'più ', '-': 'meno '} if it else {'+': 'plus ', '-': 'minus '}).get(sign, '')
        return prefix + whole + ((' virgola ' if it else ' point ') + frac if frac else '') + (
            ' percento' if it else ' percent')
    text = re.sub(r'(?<![\w.,])([+-]?)(\d+)(?:[.,](\d+))?\s*%', percent, text)
    text = re.sub(r'(?<![\w.,])([+-])(\d+)[.,](\d+)(?=\s+(?:milioni|miliardi|million|billion)\b)',
                  lambda m: ({'+': 'più ', '-': 'meno '} if it else {'+': 'plus ', '-': 'minus '})[m[1]]
                  + m[2] + (' virgola ' if it else ' point ') + m[3], text, flags=re.I)
    # Any other signed figure (points, basis points, index levels).
    text = re.sub(r'(?<![\w\d-])([+-])\s?(?=\d)',
                  lambda m: ({'+': 'più ', '-': 'meno '} if it else {'+': 'plus ', '-': 'minus '})[m[1]], text)
    text = re.sub(r'(?<![\w.,])(\d+)[.,](\d+)(?!\w|[.,]\d)',
                  lambda m: m[1] + (' virgola ' if it else ' point ') + m[2], text)
    # The Italian article must agree with the expanded spoken noun.
    if it:
        text = re.sub(r"\b([Ll])['’]\s*ETF\b", lambda m: ('Il' if m[1] == 'L' else 'il') + ' fondo negoziato in borsa', text)
    for acronym, spoken in ACRONYMS[language].items():
        text = re.sub(r'\b' + acronym + r'\b', spoken, text)
    return text


def voice_issues(text, language):
    """Check targeted unresolved speech notation after normalization."""
    issues = []
    if re.search(r'(?<![\w\d-])[+\-\u2212]\s*\d|\$\s*[+-]?\d|\d\s*%', text):
        issues.append('unresolved sign or unit')
    if re.search(r'\d[.,]\d', text):
        issues.append('unresolved decimal')
    if any(re.search(r'\b' + a + r'\b', text) for a in ACRONYMS[language]):
        issues.append('unresolved acronym')
    return issues

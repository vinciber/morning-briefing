#!/usr/bin/env python3
"""
site_generator.py — Generatore Sito Statico + RSS + API JSON
Genera: index.html, YYYY-MM-DD.html, feed.xml, api/today.json
Output in docs/ per GitHub Pages.
"""

import json
import logging
import os
from datetime import datetime, timezone
from pathlib import Path
from email.utils import format_datetime
from collections import defaultdict

import yaml
from jinja2 import Environment, FileSystemLoader

# ---------------------------------------------------------------------------
# Setup
# ---------------------------------------------------------------------------
logging.basicConfig(level=logging.INFO, format='%(asctime)s [%(levelname)s] %(message)s')
logger = logging.getLogger(__name__)

ROOT = Path(__file__).resolve().parent.parent
INPUT_PATH = ROOT / 'data' / 'briefing_today.json'
DOCS_DIR = ROOT / 'docs'
TEMPLATES_DIR = ROOT / 'templates'
CONFIG_PATH = ROOT / 'config.yml'


def load_config() -> dict:
    with open(CONFIG_PATH, 'r', encoding='utf-8') as f:
        return yaml.safe_load(f)


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------
def build_market_strip(market_data, lang='it'):
    order = [
        ('eur_usd',   'EUR/USD'),
        ('dxy',       'DXY'),
        ('sp500',     'S&P 500'),
        ('nasdaq',    'NASDAQ'),
        ('dow',       'DOW JONES'),
        ('stoxx_600', 'STOXX 600'),
        ('ftse_mib',  'FTSE MIB'),
        ('nikkei',    'NIKKEI'),
        ('shanghai',  'SHANGHAI'),
        ('hang_seng', 'HANG SENG'),
        ('vix',       'VIX'),
        ('us_10y',    'US 10Y'),
        ('btp_10y',   'BTP 10Y'),
        ('btp_bund_spread', 'SPREAD BTP-BUND'),
        ('tlt',       'TLT'),
        ('gold',      'GOLD'),
        ('oil_brent', 'BRENT'),
        ('btcusd',    'BTC'),
        ('eth',       'ETH'),
        ('fear_greed', 'FEAR & GREED'),
        ('btc_etf_flow', 'BTC ETF'),
        ('global_m2', 'M2 USA (PROXY)' if lang == 'it' else 'US M2 (PROXY)'),
    ]
    # Voci derivate dalla sezione crypto (annidata)
    data = dict(market_data)
    crypto = market_data.get('crypto') or {}
    eth = (crypto.get('prices') or {}).get('ETH')
    if eth:
        data['eth'] = eth
    fg = crypto.get('fear_greed') or {}
    if fg.get('value') not in (None, '', 'N/A'):
        fg_class = str(fg.get('class', ''))
        data['fear_greed'] = {
            'value': f"{fg.get('value')} {fg_class}".strip(),
            'change': '',
            'positive': 'Greed' in fg_class,
            'negative': 'Fear' in fg_class,
        }

    # Domenica: il blocco 'weekly' esiste solo nel run domenicale → variazioni settimanali
    weekly = market_data.get('weekly') or {}
    wk_suffix = ' sett.' if lang == 'it' else ' wk'

    strip = []
    for key, label in order:
        item = data.get(key, {})
        if isinstance(item, str):
            val = item
            chg = 'N/A'
        else:
            val = item.get('value', 'N/A')
            chg = item.get('change', 'N/A')
        if key in weekly:
            week = weekly[key] or {}
            wk_chg = week.get('change')
            if week.get('status') == 'available' and wk_chg not in (None, '', 'N/A'):
                # The weekly change and the displayed price must refer to the
                # same completed close (particularly for BTC on Sunday).
                val = week.get('value', val)
                chg = f'{wk_chg}{wk_suffix}'
            elif week.get('status') == 'unavailable':
                # Never show a daily percentage as a substitute for missing
                # weekly history; leave the last known level visible.
                chg = 'n/d sett.' if lang == 'it' else 'n/a wk'
            elif wk_chg and wk_chg != 'N/A':
                # Historical archives predate the explicit session metadata.
                chg = f'{wk_chg}{wk_suffix}'
        if val and val != 'N/A':
            # Per BTC ETF e simili, il segno è nel valore (es. $+10.2M$ o $-5.0M$)
            # Per gli altri è nel change (es. $+0.5\%$)
            positive = (isinstance(chg, str) and '+' in chg) or (key == 'btc_etf_flow' and isinstance(val, str) and '+' in val)
            negative = (isinstance(chg, str) and '-' in chg) or (key == 'btc_etf_flow' and isinstance(val, str) and '-' in val)
            if key == 'btc_etf_flow':
                positive = isinstance(val, str) and '+' in val
                negative = isinstance(val, str) and '-' in val
            if isinstance(item, dict) and 'positive' in item:
                positive, negative = item['positive'], item.get('negative', False)

            strip.append({
                'label':    label,
                'value':    val,
                'change':   chg if chg and chg != 'N/A' else '',
                'positive': positive,
                'negative': negative,
            })
    return strip


# Direzione "positiva" per l'economia/mercati di ogni indicatore macro:
# inflazione e disoccupazione in calo = good, occupazione e PIL in crescita = good.
LOWER_IS_GOOD  = {'cpi', 'core_cpi', 'pce_core', 'unemployment', 'cpi_eu', 'unemployment_eu'}
HIGHER_IS_GOOD = {'nfp', 'gdp', 'gdp_eu'}


def _num(s):
    try:
        return float(str(s).replace('%', '').replace('K', '').replace('+', '').replace(',', '').strip())
    except (ValueError, TypeError):
        return None


def annotate_macro_tones(briefing):
    """
    Aggiunge item['tone'] = 'good'|'bad' ai dati macro USA/EU (valore vs previous,
    nella direzione giusta per ogni indicatore) e alle card crypto (variazione prezzi,
    Fear&Greed, ETF flow). Il template colora il bordo: good=verde, bad=rosso,
    invariato/non classificabile = colore di base.
    """
    md = briefing.get('market_data_raw') or {}
    for cal in ('macro_calendar', 'macro_calendar_eu'):
        for key, item in (md.get(cal) or {}).items():
            if item.get('status') != 'released':
                continue
            if key in LOWER_IS_GOOD:
                lower_good = True
            elif key in HIGHER_IS_GOOD:
                lower_good = False
            else:
                continue  # tassi e indicatori senza direzione univoca: colore base
            v, p = _num(item.get('value')), _num(item.get('previous'))
            if v is None or p is None or v == p:
                continue
            improved = (v < p) if lower_good else (v > p)
            item['tone'] = 'good' if improved else 'bad'

    crypto = md.get('crypto') or {}
    fg = crypto.get('fear_greed')
    if fg:
        cls = str(fg.get('class', ''))
        if 'Greed' in cls:
            fg['tone'] = 'good'
        elif 'Fear' in cls:
            fg['tone'] = 'bad'
    for _, info in (crypto.get('prices') or {}).items():
        chg = _num(info.get('change'))
        if chg:
            info['tone'] = 'good' if str(info.get('change', '')).startswith('+') else 'bad'
    flow = md.get('btc_etf_flow')
    if flow:
        v = str(flow.get('value', ''))
        if '+' in v:
            flow['tone'] = 'good'
        elif '-' in v:
            flow['tone'] = 'bad'


# ---------------------------------------------------------------------------
# Generators
# ---------------------------------------------------------------------------
def group_articles_into_sections(articles, lang):
    """Gruppa gli articoli per categoria e ordina le sezioni."""
    cat_map_en = {
        'mercati': 'markets',
        'geopolitica': 'geopolitics',
        'macro_economia': 'macro',
        'energia': 'energy',
        'tecnologia': 'technology',
        'cripto': 'crypto'
    }
    
    articles_by_cat = defaultdict(list)
    # Mappa categorie non previste (finanza) verso le 5 principali
    category_remap = {'finanza': 'macro_economia'}
    for art in articles:
        cat = art.get('category', 'mercati')
        cat = category_remap.get(cat, cat)
        articles_by_cat[cat].append(art)

    sections = []
    cat_order = ['mercati', 'geopolitica', 'macro_economia', 'energia', 'crypto']
    for cat in cat_order:
        if cat in articles_by_cat:
            sections.append({
                'name': cat,
                'display_name': cat_map_en.get(cat, cat) if lang == 'en' else cat,
                'items': articles_by_cat[cat]
            })
    for cat, items in articles_by_cat.items():
        if cat not in cat_order:
            sections.append({
                'name': cat,
                'display_name': cat_map_en.get(cat, cat) if lang == 'en' else cat,
                'items': items
            })
    return sections


def generate_daily_page(briefing: dict, env: Environment, base_url: str, lang: str = 'it'):
    """Genera la pagina del briefing del giorno: docs/[en/]YYYY-MM-DD.html"""
    date = briefing.get('date', datetime.now(timezone.utc).strftime('%Y-%m-%d'))
    template = env.get_template('site_daily.html')

    sentiment = briefing.get('sentiment', {})
    sentiment_label = sentiment.get('label', 'neutral')
    
    # Text overrides for language
    lang_info = {
        'title': 'The Morning Brief' if lang == 'en' else 'Morning Briefing',
        'sentiment_text': sentiment.get(f'reason_{lang}', '')
    }
    
    all_articles = briefing.get('articles', [])
    sections = group_articles_into_sections(all_articles, lang)

    template_vars = {
        'briefing': briefing,
        'date': date,
        'lang': lang,
        'lang_info': lang_info,
        'sentiment': sentiment,
        'market_strip': build_market_strip(briefing.get('market_data_raw', briefing.get('market_data', {})), lang),
        'sections': sections,
        'all_articles': all_articles,
        'audio_url': f'audio/briefing_{date.replace("-", "")}.mp3' if lang == 'it' else f'../audio/briefing_{date.replace("-", "")}_en.mp3',
        'rss_url': 'feed.xml' if lang == 'it' else '../feed_en.xml',
        'api_url': 'api/today.json' if lang == 'it' else '../api/today.json',
        'index_url': 'index.html' if lang == 'it' else 'index.html',
        'it_url': f'{date}.html' if lang == 'it' else f'../{date}.html',
        'en_url': f'en/{date}.html' if lang == 'it' else f'{date}.html',
        'favicon_url': 'https://vinciber.github.io/morning-briefing/favicon.ico'
    }

    html = template.render(**template_vars)

    out_dir = DOCS_DIR if lang == 'it' else DOCS_DIR / 'en'
    out_dir.mkdir(parents=True, exist_ok=True)
    
    output_path = out_dir / f'{date}.html'
    with open(output_path, 'w', encoding='utf-8') as f:
        f.write(html)
    logger.info(f'✅ Pagina generata ({lang}): {output_path}')

    # Also write a no-dash alias (e.g. 20260415.html) for backward compat with older app builds
    nodash = date.replace('-', '')
    nodash_path = out_dir / f'{nodash}.html'
    with open(nodash_path, 'w', encoding='utf-8') as f:
        f.write(html)
    logger.info(f'✅ Alias no-dash generato ({lang}): {nodash_path}')


def generate_index(briefing: dict, env: Environment, base_url: str, lang: str = 'it'):
    """Genera la homepage: docs/[en/]index.html con le ultime notizie."""
    template = env.get_template('site_index.html')
    date = briefing.get('date', datetime.now(timezone.utc).strftime('%Y-%m-%d'))
    sentiment = briefing.get('sentiment', {})
    sentiment_color = {
        'risk_on': '#22c55e',
        'risk_off': '#ef4444',
        'neutral': '#eab308',
    }.get(sentiment.get('label', 'neutral'), '#eab308')

    # Prep articles for index
    all_articles = briefing.get('articles', [])
    cat_map_en = {
        'mercati': 'markets',
        'geopolitica': 'geopolitics',
        'macro_economia': 'macro',
        'energia': 'energy',
        'tecnologia': 'technology',
        'cripto': 'crypto'
    }
    # No modifications to articles here, Jinja2 template handles display labels
    # by checking for _en or _it suffixes, or falling back to generic fields.

    # Hierarchical archive
    archive_dir = DOCS_DIR if lang == 'it' else DOCS_DIR / 'en'
    all_dates = sorted(
        [f.stem for f in archive_dir.glob('20*.html')],
        reverse=True
    )
    
    hierarchical_raw = defaultdict(lambda: defaultdict(list))
    for d in all_dates:
        parts = d.split('-')
        if len(parts) == 3:
            year, month, _ = parts
            hierarchical_raw[year][month].append(d)
    
    hierarchical_archive = []
    for year in sorted(hierarchical_raw.keys(), reverse=True):
        months_list = []
        for month in sorted(hierarchical_raw[year].keys(), reverse=True):
            months_list.append({
                'month': month,
                'dates': hierarchical_raw[year][month]
            })
        hierarchical_archive.append({
            'year': year,
            'months': months_list
        })

    lang_info = {
        'title': 'The Morning Brief' if lang == 'en' else 'Morning Briefing',
        'sentiment_text': sentiment.get(f'reason_{lang}', '')
    }

    template_vars = {
        'briefing': briefing,
        'date': date,
        'lang': lang,
        'lang_info': lang_info,
        'sentiment': sentiment,
        'all_articles': all_articles,
        'market_strip': build_market_strip(briefing.get('market_data_raw', briefing.get('market_data', {})), lang),
        'audio_url': f'audio/briefing_{date.replace("-", "")}.mp3' if lang == 'it' else f'../audio/briefing_{date.replace("-", "")}_en.mp3',
        'rss_url': 'feed.xml' if lang == 'it' else '../feed_en.xml',
        'api_url': 'api/today.json' if lang == 'it' else '../api/today.json',
        'index_url': 'index.html' if lang == 'it' else 'index.html',
        'it_url': f'{date}.html' if lang == 'it' else f'../{date}.html',
        'en_url': f'en/{date}.html' if lang == 'it' else f'{date}.html',
        'hierarchical_archive': hierarchical_archive,
        'favicon_url': 'https://vinciber.github.io/morning-briefing/favicon.ico',
        'base_url': base_url
    }

    html = template.render(**template_vars)

    out_dir = DOCS_DIR if lang == 'it' else DOCS_DIR / 'en'
    out_dir.mkdir(parents=True, exist_ok=True)
    
    output_path = out_dir / 'index.html'
    with open(output_path, 'w', encoding='utf-8') as f:
        f.write(html)
    logger.info(f'✅ Homepage generata ({lang}): {output_path}')


def generate_rss(briefing: dict, base_url: str, max_items: int = 30, lang: str = 'it'):
    """Genera feed RSS: docs/feed.xml e docs/feed_en.xml"""
    date = briefing.get('date', datetime.now(timezone.utc).strftime('%Y-%m-%d'))
    now_rfc822 = format_datetime(datetime.now(timezone.utc))

    items_xml = []
    for art in briefing.get('articles', []):
        # Use localized fields with generic fallbacks to prevent empty cards
        if lang == 'it':
            title = art.get('title_it') or art.get('title_en') or art.get('title', '')
            summary = art.get('summary_it') or art.get('summary_en') or art.get('snippet', '')
        else:
            title = art.get('title_en') or art.get('title_it') or art.get('title', '')
            summary = art.get('summary_en') or art.get('summary_it') or art.get('snippet', '')
        
        # Link della news originale
        source_url = art.get('source_url', f'{base_url}/{date}.html')

        items_xml.append(f'''    <item>
      <title>{_xml_escape(title)}</title>
      <link>{_xml_escape(source_url)}</link>
      <description>{_xml_escape(summary)}</description>
      <pubDate>{now_rfc822}</pubDate>
      <guid>{_xml_escape(source_url)}</guid>
      <category>{art.get("category", "mercati")}</category>
    </item>''')

    title_suffix = " (EN)" if lang == 'en' else ""
    desc_lang = "en-US" if lang == 'en' else "it-IT"
    filename = "feed_en.xml" if lang == 'en' else "feed.xml"

    rss = f'''<?xml version="1.0" encoding="UTF-8"?>
<rss version="2.0" xmlns:atom="http://www.w3.org/2005/Atom">
  <channel>
    <title>Morning Briefing — Finance &amp; Geopolitics{title_suffix}</title>
    <link>{base_url}</link>
    <description>Daily AI-curated financial &amp; geopolitical briefing</description>
    <language>{desc_lang}</language>
    <lastBuildDate>{now_rfc822}</lastBuildDate>
    <atom:link href="{base_url}/{filename}" rel="self" type="application/rss+xml"/>
{chr(10).join(items_xml[:max_items])}
  </channel>
</rss>'''

    output_path = DOCS_DIR / filename
    with open(output_path, 'w', encoding='utf-8') as f:
        f.write(rss)
    logger.info(f'✅ RSS generato: {output_path}')


def generate_api_json(briefing: dict):
    """Genera docs/api/today.json — il file consumato da Price Alert."""
    api_dir = DOCS_DIR / 'api'
    api_dir.mkdir(parents=True, exist_ok=True)

    # Schema Canonico: Rimuovere ridondanze
    briefing_clone = json.loads(json.dumps(briefing)) # Deep copy
    
    # 1. Rimuovere market_data (usare solo market_data_raw)
    if 'market_data' in briefing_clone:
        del briefing_clone['market_data']
    
    # 2. Rimuovere sections
    if 'sections' in briefing_clone:
        del briefing_clone['sections']

    # 3. Pulizia articoli
    for art in briefing_clone.get('articles', []):
        # Rimuovere campi non previsti
        for field in ['display_title', 'display_summary', 'display_category', 'importance']:
            if field in art:
                del art[field]
        
        # Assicurarsi che url esista
        if 'source_url' in art and 'url' not in art:
            art['url'] = art['source_url']

    output_path = api_dir / 'today.json'
    with open(output_path, 'w', encoding='utf-8') as f:
        json.dump(briefing_clone, f, ensure_ascii=False, indent=2)
    logger.info(f'✅ API JSON generato (Schema Canonico): {output_path}')

    date = briefing.get('date', datetime.now(timezone.utc).strftime('%Y-%m-%d'))
    index_path = api_dir / 'index.json'

    index = []
    if index_path.exists():
        try:
            with open(index_path, 'r', encoding='utf-8') as f:
                index = json.load(f)
        except Exception:
            index = []

    index = [b for b in index if b.get('date') != date]
    index.insert(0, {
        'date': date,
        'sentiment': briefing.get('sentiment', {}).get('label', 'neutral'),
        'items_count': len(briefing.get('articles', [])),
    })

    index = index[:30] # Retention 1 mese

    with open(index_path, 'w', encoding='utf-8') as f:
        json.dump(index, f, ensure_ascii=False, indent=2)


def generate_archive(briefing: dict):
    """Archivia in docs/archive/YYYY-MM-DD.json con schema canonico."""
    archive_dir = DOCS_DIR / 'archive'
    archive_dir.mkdir(parents=True, exist_ok=True)
    date = briefing.get('date', datetime.now(timezone.utc).strftime('%Y-%m-%d'))
    
    # Use same cleanup logic as for today.json
    briefing_clone = json.loads(json.dumps(briefing))
    if 'market_data' in briefing_clone: del briefing_clone['market_data']
    if 'sections' in briefing_clone: del briefing_clone['sections']
    for art in briefing_clone.get('articles', []):
        for field in ['display_title', 'display_summary', 'display_category', 'importance']:
            if field in art: del art[field]
        if 'source_url' in art and 'url' not in art: art['url'] = art['source_url']

    output_path = archive_dir / f'{date}.json'
    with open(output_path, 'w', encoding='utf-8') as f:
        json.dump(briefing_clone, f, ensure_ascii=False, indent=2)


def _xml_escape(text: str) -> str:
    return (text
            .replace('&', '&amp;')
            .replace('<', '&lt;')
            .replace('>', '&gt;')
            .replace('"', '&quot;')
            .replace("'", '&apos;'))


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------
def run():
    if not INPUT_PATH.exists():
        logger.error(f'❌ File non trovato: {INPUT_PATH}')
        return False

    with open(INPUT_PATH, 'r', encoding='utf-8') as f:
        briefing = json.load(f)

    config = load_config()
    base_url = config.get('output', {}).get('site', {}).get('base_url', 'https://vinciber.github.io/morning-briefing')
    max_feed_items = config.get('output', {}).get('site', {}).get('max_items_feed', 30)

    DOCS_DIR.mkdir(parents=True, exist_ok=True)
    env = Environment(loader=FileSystemLoader(str(TEMPLATES_DIR)))

    logger.info('🌐 Generazione sito...')
    # Bordi colorati card macro/crypto (good/bad vs previous)
    annotate_macro_tones(briefing)

    # Generazione IT
    generate_daily_page(briefing, env, base_url, lang='it')
    generate_index(briefing, env, base_url, lang='it')
    
    # Generazione EN
    generate_daily_page(briefing, env, base_url, lang='en')
    generate_index(briefing, env, base_url, lang='en')
    
    generate_rss(briefing, base_url, max_feed_items, lang='it')
    generate_rss(briefing, base_url, max_feed_items, lang='en')
    generate_api_json(briefing)
    generate_archive(briefing)

    logger.info('✅ Sito completamente aggiornato')
    return True


if __name__ == '__main__':
    run()

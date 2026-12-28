"""Offline regression fixtures for the 27 December editorial failures."""
import pytest
from article_quantity_guard import guard_article_quantities
from chapter_completion import complete_chapters
from chapter_translation import check_chapter, translate_chapters
from numeric_guard import market_subject_parity, script_market_issues
from spoken_markets import final_market_issues

def chapter(cid, text):
    return {'id': cid, 'title': cid, 'text': text}

def weekly(change):
    return {'change': change, 'change_period': 'weekly'}

MARKET = {'weekly': {'us_10y': weekly('+1.15%'), 'sp500': weekly('+1.78%'),
                     'nasdaq': weekly('+1.20%'), 'stoxx_600': weekly('+1.0%'),
                     'nikkei': weekly('+1.0%')},
          'crypto': {'prices': {'BTC': {'change': '+1.0%', 'change_period': '24h'}}}}
IT = 'Il rendimento decennale USA è in rialzo del 1,2% nella settimana.'
BAD = 'The US decade-to-date return is up 1.2% this week.'
GOOD = 'The US ten-year Treasury yield rose 1.2% this week.'

def test_yield_translation_cannot_turn_into_decade_return():
    assert not market_subject_parity(IT, BAD)
    source = chapter('wall_street', IT)
    assert check_chapter(source, [chapter('wall_street', BAD)], MARKET)[1] == 'market_subject'
    assert check_chapter(source, [chapter('wall_street', GOOD)], MARKET)[1] is None

def test_swapped_instruments_fail_even_with_same_bag_of_percentages():
    assert not market_subject_parity(
        'S&P 500 in rialzo, +1,78% nella settimana. Nasdaq sale del 1,20% nella settimana.',
        'Nasdaq rose +1.78% over the week. S&P 500 rose 1.20% over the week.')

def test_actual_yield_mistranslation_retries_then_rebuilds_both_languages():
    source = [chapter('wall_street', IT)]
    calls = []
    def bad(_):
        calls.append(True)
        return {'audio_chapters_en': [chapter('wall_street', BAD)]}
    translated = translate_chapters(bad, source, MARKET)
    assert len(calls) == 3
    italian, english, missing = complete_chapters(source, translated, MARKET, sunday=True)
    assert not missing
    assert [c['id'] for c in italian] == [c['id'] for c in english]
    wall_it, wall_en = italian[0]['text'], english[0]['text']
    assert 'Treasury a dieci anni' in wall_it
    assert 'ten-year Treasury yield' in wall_en
    assert 'decade-to-date' not in wall_en
    assert '+1,15%' in wall_it and '+1.15%' in wall_en
    assert not final_market_issues(wall_it, MARKET, language="it")
    assert not final_market_issues(wall_en, MARKET, language="en")
    assert market_subject_parity(wall_it, wall_en)

@pytest.mark.parametrize('bad_title', [
    "Dentro il progetto petrolifero USA: l'enorme giacimento iracheno da 12 milioni di barili al giorno",
    "Un giacimento iracheno da dodici milioni di barili al giorno",
])
def test_oil_quantity_matching_source_number_does_not_establish_scope(bad_title):
    a = {'title': 'Inside The U.S. Oil Play Unlocking Iraq’s 12 Million Bpd Megafield Reset',
         'snippet': "The country's potential output could rise to 12 million bpd.",
         'title_it': bad_title, 'title_en': 'A field producing 12 million bpd',
         'summary_it': 'Un giacimento produce 12 milioni di barili al giorno.',
         'summary_en': 'The field produces 12 million barrels per day.',
         'url': 'https://example.invalid/oil'}
    result = guard_article_quantities([a])[0]
    assert result['title_it'].startswith('Iraq:')
    assert result['title_en'].startswith('Iraq:')
    for field in ('title_it', 'title_en', 'summary_it', 'summary_en'):
        assert '12' not in result[field]
        assert 'field' not in result[field]
        assert 'giacimento' not in result[field]
    assert result['url'] == 'https://example.invalid/oil'

def test_guard_scoped_to_production_rate_not_unrelated_news():
    a = {'title': 'Inflation slows', 'title_it': 'Inflazione al 3,7%',
         'title_en': 'Inflation at 3.7%', 'summary_it': 'CPI al 3,7%'}
    original = dict(a)
    assert guard_article_quantities([a])[0] == original


def test_sunday_pipeline_replays_both_editorial_failures(monkeypatch, tmp_path):
    import json
    from datetime import datetime, timezone
    from types import SimpleNamespace
    import summarizer

    class Sunday(datetime):
        @classmethod
        def now(cls, tz=None):
            value = datetime(2026, 12, 27, 6, 45, tzinfo=timezone.utc)
            return value.astimezone(tz) if tz else value.replace(tzinfo=None)

    monkeypatch.setattr(summarizer, 'datetime', Sunday)
    monkeypatch.setattr(summarizer, 'briefing_date', lambda: '2026-12-27')
    monkeypatch.setattr(summarizer, 'Groq', lambda **_: object())
    monkeypatch.setattr(summarizer, 'GROQ_API_KEYS', [('SYNTHETIC', 'not-a-key')])
    monkeypatch.setattr(summarizer, 'GEMINI_API_KEYS', [])
    monkeypatch.setattr(summarizer, 'ROOT', tmp_path)
    monkeypatch.setattr(summarizer, 'record_failure', lambda reason: pytest.fail(reason))
    for name in ('INPUT_PATH', 'MARKET_DATA_PATH', 'HISTORY_PATH', 'OUTPUT_PATH'):
        monkeypatch.setattr(summarizer, name, tmp_path / f'{name}.json')
    summarizer.INPUT_PATH.write_text(json.dumps([{
        'title': 'Inside Iraq’s 12 Million Bpd Megafield Reset',
        'snippet': 'The country could produce 12 million bpd in a future scenario.',
        'source': 'Synthetic', 'category': 'energia', 'relevance_score': 1,
        'url': 'https://example.invalid/oil'
    }]))
    market = {'btc_etf_data': {'status': 'unverified', 'fallbacks': []},
              **MARKET, 'weekly': {k: {**v, 'status': 'available',
                 'session_start': '2026-12-18', 'session_end': '2026-12-24',
                 'value': '100'} for k, v in MARKET['weekly'].items()}}
    summarizer.MARKET_DATA_PATH.write_text(json.dumps(market))
    calls = []

    def model(*args, purpose, **kwargs):
        if purpose == 'analysis':
            data = {'sentiment': {'label': 'neutral', 'reason_it': 'Mercati.', 'reason_en': 'Markets.'}}
        elif purpose == 'article_impacts':
            data = {'article_impacts': [{'id': 1, 'title_it': 'Giacimento da 12 milioni di barili al giorno',
                                         'title_en': 'A field producing 12 million bpd',
                                         'summary_it': 'Il giacimento produce 12 milioni di barili al giorno.',
                                         'summary_en': 'The field produces 12 million bpd.'}]}
        elif purpose.startswith('audio_it_finance'):
            data = {'apertura': 'Buongiorno.', 'wall_street': IT,
                    'europa': 'Seduta regolare.', 'asia': 'Seduta regolare.',
                    'macro': 'Dati in aggiornamento.'}
        elif purpose == 'audio_it_crypto':
            data = {'crypto': 'Passiamo ora alle criptovalute.'}
        elif purpose == 'audio_it_close':
            data = {'close': 'Grazie.'}
        else:
            source = json.loads(kwargs['messages'][1]['content'].split(':\n\n',1)[1].split('\n\nREQUISITO')[0])
            calls.append([c['id'] for c in source])
            english = {'intro': 'Good morning.', 'wall_street': BAD, 'europa': 'Regular session.',
                       'asia': 'Regular session.', 'macro': 'Data being updated.',
                       'crypto': 'Now to cryptocurrency.', 'close': 'Thank you.'}
            data = {'audio_chapters_en': [dict(c, text=english[c['id']]) for c in source]}
        return SimpleNamespace(choices=[SimpleNamespace(message=SimpleNamespace(content=json.dumps(data)))])

    monkeypatch.setattr(summarizer, 'complete_with_morning_fallback', model)
    result = summarizer.run()
    assert result is not None and summarizer.OUTPUT_PATH.exists()
    assert calls[1:] == [['wall_street'], ['wall_street']]
    assert 'decade-to-date' not in result['audio_script_en']
    assert 'ten-year Treasury yield' in result['audio_script_en']
    assert '+1.15%' in result['audio_script_en']
    assert 'Treasury a dieci anni' in result['audio_script_it']
    assert '12' not in result['articles'][0]['title_it']
    assert result['articles'][0]['title_it'] == 'Iraq: Prospettive della produzione petrolifera'
    assert result['articles'][0]['url'] == 'https://example.invalid/oil'


def test_optional_news_subject_mismatch_also_preserves_the_edition():
    source = [chapter('notizie', IT)]
    def bad(_):
        return {'audio_chapters_en': [chapter('notizie', BAD)]}
    translated = translate_chapters(bad, source, MARKET)
    assert 'non ha superato la verifica' in source[0]['text']
    assert 'did not pass the numerical verification' in translated[0]['text']
    assert 'decade-to-date' not in translated[0]['text']


def test_summary_also_rejects_mistranslated_yield():
    from numeric_guard import clean_briefing_market_fields
    result = clean_briefing_market_fields(
        {'market_impact_summary': {'it': IT, 'en': BAD}}, MARKET)
    assert not result['market_impact_summary']['it']
    assert not result['market_impact_summary']['en']

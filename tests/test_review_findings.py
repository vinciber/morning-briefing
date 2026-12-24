"""One regression per finding of the 2026-12-24 review."""
from datetime import date

import pytest

from chapter_completion import complete_chapters
from chapter_translation import TranslationError, translate_chapters
from claim_guard import claim_parity, claims, clean_claims, evidence, official_claims
from numeric_guard import script_market_issues

FT = 'Bank of England to raise rates in February, markets expect.'
FEED = {key: {'change': change, 'change_period': 'vs_previous_close'} for key, change in (
    ('sp500', '+0.82%'), ('hang_seng', '+0.46%'), ('nasdaq', '-0.80%'), ('nikkei', '+1.46%'))}
FEED['crypto'] = {'prices': {'BTC': {'change': '-2.53%', 'change_period': '24h'}}}


@pytest.mark.parametrize('italian,english', [
    ('La BCE ha deciso di alzare i tassi.', 'The ECB decided to raise rates.'),
    ('Dopo la decisione della Fed di aumentare i tassi.', "After the Fed's decision to raise rates."),
    ('La Fed dovrebbe tagliare i tassi.', 'The Fed is expected to cut rates.'),
    ('È previsto un rialzo dei tassi della BCE.', 'A rise in ECB rates is expected.'),
    ('I mercati prezzano un rialzo dei tassi della Fed.', 'Markets are pricing in a Fed rate hike.'),
    ('La BCE ha deciso di non alzare i tassi.', 'The ECB decided not to raise rates.'),
])
def test_italian_and_english_statements_have_the_same_meaning(italian, english):
    assert claims(italian) and claim_parity(italian, english)


def test_a_forecast_source_never_supports_an_english_decision():
    supported = evidence([FT])
    text = "The Bank of England's decision to raise rates in February was announced."
    assert clean_claims(text, supported) == ''
    assert clean_claims('The Bank of England is expected to raise rates.', supported)


def test_only_a_recent_dated_change_proves_a_decision_and_never_a_forecast():
    card = {'value': '2.75%', 'previous': '2.50%', 'changed_on': '2026-12-23'}
    market = {'macro_calendar_eu': {'ecb_rate': card}}
    assert official_claims(market, date(2026, 12, 24)) == {('ecb', 'up', 'decision')}
    assert not official_claims(market, date(2027, 3, 1))
    assert not official_claims({'macro_calendar_eu': {'ecb_rate': dict(card, changed_on=None)}}, date(2026, 12, 24))
    supported = evidence([], market, date(2026, 12, 24))
    assert clean_claims('La BCE alzerà i tassi a febbraio.', supported) == ''


@pytest.mark.parametrize('sentence', [
    'S&P 500 è in rialzo dello 0,8% rispetto alla chiusura precedente.',
    'Hang Seng ha chiuso in rialzo dello 0,5% rispetto alla chiusura precedente.',
    'Nikkei in rialzo dell’1,5% rispetto alla chiusura precedente.',
    'Il Nasdaq cede lo 0,8% rispetto alla chiusura precedente.',
    'Nasdaq declined 0.8% versus the previous close.',
])
def test_rounded_figures_and_falling_verbs_match_the_feed(sentence):
    assert script_market_issues(sentence, FEED) == []


@pytest.mark.parametrize('sentence', [
    'S&P 500 è in rialzo dello 0,9% rispetto alla chiusura precedente.',
    'S&P 500 è in rialzo dell’1% rispetto alla chiusura precedente.',
    'S&P 500 cede lo 0,8% rispetto alla chiusura precedente.',
])
def test_wrong_figures_are_still_refused(sentence):
    assert script_market_issues(sentence, FEED)


def chapter(cid, text):
    return {'id': cid, 'title': cid, 'text': text}


def test_missing_market_chapters_are_built_from_the_feed():
    chapters, missing = complete_chapters([chapter('macro', 'Nessun dato macro in uscita oggi.'),
                                           chapter('crypto', 'Passiamo ora al comparto degli asset digitali.')], FEED)
    assert not missing
    assert [c['id'] for c in chapters] == ['asia', 'occidente', 'macro', 'crypto']
    for item in chapters:
        assert script_market_issues(item['text'], FEED) == []
    assert 'Nikkei in rialzo, +1,46%' in chapters[0]['text']
    assert 'Bitcoin in calo, -2,53% nelle 24 ore.' in chapters[3]['text']


def test_an_edition_without_data_for_a_required_chapter_is_refused():
    _, missing = complete_chapters([chapter('macro', 'Testo.')], {})
    assert missing == ['asia', 'crypto', 'occidente']


def test_missing_translation_is_transient_and_rate_mismatch_drops_the_sentence_in_both():
    source = [chapter('asia', 'Seduta regolare. La BCE ha alzato i tassi.')]
    with pytest.raises(TranslationError) as error:
        translate_chapters(lambda _: {'audio_chapters_en': []}, source, {})
    assert error.value.fingerprint.startswith('transient:')
    wrong = {'audio_chapters_en': [chapter('asia', 'Regular session. The ECB cut rates.')]}
    result = translate_chapters(lambda _: wrong, source, {})
    assert result[0]['text'] == 'Regular session.' and source[0]['text'] == 'Seduta regolare.'


def test_calendar_end_forbids_the_no_release_statement():
    import sys
    import types
    groq = types.ModuleType('groq')
    groq.Groq = object
    sys.modules.setdefault('groq', groq)
    import summarizer
    assert not summarizer.macro_calendar_covered(date(2027, 1, 4))
    assert summarizer.drop_no_release_sentences('Nessun dato macro rilevante in uscita oggi. Resta il resto.') == 'Resta il resto.'


def test_a_figure_written_with_special_spaces_is_not_repeated():
    text = 'Il S&P\u202f500 è in rialzo dello 0,8\u202f% rispetto alla chiusura precedente.'
    chapters, _ = complete_chapters([chapter('occidente', text)], FEED)
    assert next(c for c in chapters if c['id'] == 'occidente')['text'] == text

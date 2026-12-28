"""One regression per finding of the 2026-12-24 review."""
from datetime import date

import pytest

from chapter_completion import complete_chapters
from chapter_translation import TranslationError, translate_chapters
from claim_guard import claim_parity, claims, clean_claims, evidence, official_claims
from numeric_guard import clean_market_sentences, script_market_issues
from spoken_markets import final_market_issues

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


def dated(feed):
    return {k: dict(v, session_date='2026-12-23') if v.get('change_period') == 'vs_previous_close' else v
            for k, v in feed.items()}


def test_missing_market_chapters_are_built_from_the_feed_in_both_languages():
    italian = [chapter('macro', 'Nessun dato macro in uscita oggi.'),
               chapter('crypto', 'Passiamo ora al comparto degli asset digitali.')]
    english = [chapter('macro', 'No data.'), chapter('crypto', 'Now to digital assets.')]
    it, en, missing = complete_chapters(italian, english, dated(FEED))
    assert not missing
    assert [c['id'] for c in it] == [c['id'] for c in en] == ['asia', 'occidente', 'macro', 'crypto']
    for item in it:
        assert final_market_issues(item['text'], dated(FEED)) == []
    assert 'Nella seduta del 23 dicembre, rispetto alla chiusura precedente: Il Nikkei guadagna l’1,46%' in it[0]['text']
    assert it[0]['text'].count('chiusura precedente') == 1
    assert 'In the session on December 23, versus the previous close: The Nikkei gains 1.46%' in en[0]['text']
    assert 'Nelle ultime 24 ore: Bitcoin perde il 2,53%.' in it[3]['text']
    assert 'Over the past 24 hours: Bitcoin falls 2.53%.' in en[3]['text']


def test_a_close_without_a_session_date_is_not_narrated():
    _, _, missing = complete_chapters([chapter('macro', 'Testo.')], [chapter('macro', 'Text.')], FEED)
    assert missing == ['asia', 'occidente']


def test_stoxx_600_is_named_as_the_exsa_proxy():
    feed = {'stoxx_600': {'change': '+0.20%', 'change_period': 'vs_previous_close', 'session_date': '2026-12-23'}}
    it, en, _ = complete_chapters([], [], feed)
    assert 'L’ETF EXSA che replica lo STOXX 600 guadagna' in it[0]['text']
    assert 'The EXSA ETF tracking the STOXX 600 gains' in en[0]['text']


def test_an_edition_without_data_for_a_required_chapter_is_refused_even_if_narrated():
    text = [chapter(cid, 'Testo senza cifre.') for cid in ('asia', 'occidente', 'crypto')]
    _, _, missing = complete_chapters(text, text, {})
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
    it, _, _ = complete_chapters([chapter('occidente', text)], [chapter('occidente', 'S&P.')], dated(FEED))
    actual = next(c for c in it if c['id'] == 'occidente')['text']
    assert actual.startswith(text) and actual.count('S&P') == 1
    assert 'Nasdaq perde lo 0,8%' in actual


@pytest.mark.parametrize('title', [
    'Fed to cut rates in December decision, Goldman says.',
    'Fed to cut rates in close vote.',
    'ECB not expected to cut rates.',
    'Fed unlikely to cut rates.',
])
def test_a_forecast_or_denial_never_proves_a_rate_cut(title):
    supported = evidence([title])
    for sentence in ('La Fed ha tagliato i tassi.', 'La BCE ha tagliato i tassi.'):
        assert not clean_claims(sentence, supported)


def test_a_denied_rise_counts_as_unchanged():
    assert claims('La BCE non ha alzato i tassi.') == {('ecb', 'hold', 'decision')}
    assert claims('There is no rate rise from the ECB.') != {('ecb', 'hold', 'decision')}


def test_a_market_rising_is_not_a_rate_rise():
    assert not clean_claims('La Fed ha alzato i tassi.', evidence(['Stocks rise as Fed holds rates steady.']))
    cut = evidence(['Wall Street rose after the Fed cut rates.'])
    assert clean_claims('Wall Street sale dopo il taglio dei tassi della Fed.', cut)


def test_a_rate_decision_as_expected_is_still_a_decision():
    assert clean_claims('La BCE ha alzato i tassi, come previsto.', evidence(['ECB raises rates.']))


@pytest.mark.parametrize('sentence', [
    'Il Nasdaq è in discesa dello 0,8% rispetto alla chiusura precedente.',
    'Nasdaq eased 0.8% versus the previous close.',
    'Il Nasdaq flette dello 0,8% rispetto alla chiusura precedente.',
    'Il Nasdaq è in calo dello 0,0% rispetto alla chiusura precedente.',
])
def test_a_wrong_direction_is_refused(sentence):
    feed = {'nasdaq': {'change': '+0.82%', 'change_period': 'vs_previous_close'}}
    assert script_market_issues(sentence, feed)


def test_the_direction_is_read_from_the_clause_with_the_figure():
    feed = {'gold': {'change': '+0.50%', 'change_period': 'vs_previous_close'}}
    assert not script_market_issues('Gold rises 0.5% as the dollar slips, versus the previous close.', feed)


def test_an_italian_figure_without_sign_or_direction_is_dropped():
    feed = {'nasdaq': {'change': '-0.82%', 'change_period': 'vs_previous_close'}}
    assert clean_market_sentences('Il Nasdaq segna lo 0,8% rispetto alla chiusura precedente.', feed) == ''


def test_a_chapter_made_only_of_an_unsupported_rate_sentence_is_dropped():
    source = [chapter('macro', 'La BCE ha alzato i tassi.')]
    wrong = {'audio_chapters_en': [chapter('macro', 'The ECB cut rates.')]}
    assert translate_chapters(lambda _: wrong, source, {}) == [] and source == []




def test_the_session_date_is_the_day_the_close_was_first_printed():
    import market_fetcher
    day = 86400
    result = {'meta': {'gmtoffset': 3600}, 'timestamp': [20_800 * day + h for h in (28800,)] +
              [20_801 * day + 28800, 20_802 * day + 28800],
              'indicators': {'quote': [{'close': [100.0, 101.0, 101.0]}]}}
    assert market_fetcher._session_date(result) == date.fromordinal(date(1970, 1, 1).toordinal() + 20_801).isoformat()


def test_the_ecb_change_date_reaches_the_evidence_check():
    import sys
    import types
    groq = types.ModuleType('groq')
    groq.Groq = object
    sys.modules.setdefault('groq', groq)
    import summarizer
    md = {}
    summarizer._set_policy_rate_cards(
        md, ecb_deposit='2.75%', ecb_refi='2.90%', fed_rate_range='4.00-4.25%', ecb_last=None, ecb_next=None,
        fed_last=None, fed_next=None,
        source_dfr={'value': '2.75%', 'previous': '2.50%', 'changed_on': '2026-12-23'})
    assert official_claims(md, date(2026, 12, 24)) == {('ecb', 'up', 'decision')}


def test_an_unavailable_calendar_is_never_reported_as_empty():
    import sys
    import types
    groq = types.ModuleType('groq')
    groq.Groq = object
    sys.modules.setdefault('groq', groq)
    import summarizer
    for sentence in ('Non ci sono release di primo piano in agenda.', 'There are no major releases this week.'):
        assert summarizer.drop_no_release_sentences(sentence) == ''


def session(change, day):
    return {'change': change, 'change_period': 'vs_previous_close', 'session_date': day}


SATURDAY = {'sp500': session('+1.52%', '2026-12-18'), 'nasdaq': session('-0.40%', '2026-12-18'),
            'crypto': {'prices': {'BTC': {'change': '-2.53%', 'change_period': '24h'}}}}


@pytest.mark.parametrize('english', [
    "In Friday\u2019s session, the S&P 500 closed up 1.5%.",
    'The S&P 500 closed Friday up 1.5%.',
    'In the session on Friday, the S&P 500 rose 1.5%.',
    "At Friday's close the S&P 500 was up 1.5%.",
])
def test_a_saturday_translation_naming_friday_is_accepted(english):
    source = [chapter('chiusure', "Nella seduta di venerdì, l'S&P 500 ha chiuso in rialzo dell'1,5%.")]
    result = translate_chapters(lambda _: {'audio_chapters_en': [chapter('chiusure', english)]}, source, SATURDAY)
    assert result[0]['text'] == english


def test_an_unforeseen_english_period_drops_the_figure_and_the_feed_rebuilds_it():
    source = [chapter('chiusure', "Le borse hanno chiuso la settimana. "
                                  "Nella seduta di venerdì, l'S&P 500 ha chiuso in rialzo dell'1,5%."),
              chapter('crypto', 'Il Bitcoin scende del 2,5% nelle 24 ore.')]
    wrong = {'audio_chapters_en': [chapter('chiusure', 'Markets closed the week. S&P 500 up 1.5% on the prior close.'),
                                   chapter('crypto', 'Bitcoin fell 2.5% over the last day.')]}
    english = translate_chapters(lambda _: wrong, source, SATURDAY)
    assert [c['text'] for c in english] == ['Markets closed the week.']
    assert [c['id'] for c in source] == ['chiusure']
    it, en, missing = complete_chapters(source, english, SATURDAY, saturday=True)
    assert not missing
    assert [c['id'] for c in it] == [c['id'] for c in en] == ['chiusure', 'crypto']
    assert 'seduta del 18 dicembre' in it[0]['text'] and 'session on December 18' in en[0]['text']


def test_a_sunday_edition_uses_the_weekly_figures():
    weekly = {'weekly': {k: {'change': '+1.20%', 'change_period': 'weekly'} for k in ('sp500', 'ftse_mib', 'nikkei')},
              'crypto': SATURDAY['crypto']}
    it, en, missing = complete_chapters([], [], weekly, sunday=True)
    assert not missing and [c['id'] for c in it] == ['wall_street', 'europa', 'asia', 'crypto']
    assert 'bilancio della settimana' in it[0]['text'] and 'weekly recap' in en[0]['text']


def test_friday_is_refused_when_the_last_session_was_thursday():
    feed = {'sp500': session('+0.82%', '2026-12-24')}
    assert script_market_issues("Nella seduta di venerdì l'S&P 500 ha chiuso in rialzo dello 0,8%.", feed)
    assert script_market_issues('The S&P 500 closed Friday up 0.8%.', feed)
    assert not script_market_issues("Nella seduta di giovedì l'S&P 500 ha chiuso in rialzo dello 0,8%.", feed)


@pytest.mark.parametrize('sentence', [
    'Nasdaq up 0.8% on monetary easing, versus the previous close.',
    'Nasdaq up 0.8% on increased tensions, versus the previous close.',
    'Il Nasdaq è in rialzo dello 0,8% rispetto alla chiusura precedente e dipende dal Dipartimento.',
])
def test_a_cause_is_not_read_as_the_direction(sentence):
    assert not script_market_issues(sentence, {'nasdaq': session('+0.82%', '2026-12-23')})


@pytest.mark.parametrize('source,invented', [
    ('Piazza Affari chiude in rialzo, la Fed taglia i tassi.', 'La Fed ha alzato i tassi.'),
    ('Treasury yields lower after Fed holds rates.', 'La Fed ha tagliato i tassi.'),
])
def test_a_source_with_two_directions_proves_neither(source, invented):
    assert not clean_claims(invented, evidence([source]))


@pytest.mark.parametrize('sentence', [
    "Venerdì l'S&P 500 è salito dello 0,8%, rispetto alla chiusura precedente.",
    'On Friday the S&P 500 rose 0.8% versus the previous close.',
    "Venerdì l'oro è salito dello 0,8%, rispetto alla chiusura precedente.",
])
def test_a_day_on_its_own_must_be_the_session_day(sentence):
    feed = {key: session('+0.82%', '2026-12-24') for key in ('sp500', 'gold')}
    assert script_market_issues(sentence, feed)


@pytest.mark.parametrize('sentence', [
    'Nikkei up 0.8% versus Friday\u2019s close, in the previous session.',
    "Il Nikkei sale dello 0,8% rispetto alla chiusura di venerdì, nell'ultima seduta.",
])
def test_the_comparison_day_is_not_the_session_day(sentence):
    assert not script_market_issues(sentence, {'nikkei': session('+0.82%', '2026-12-28')})


def test_every_tracked_instrument_with_a_figure_has_a_session_date():
    import market_fetcher
    assert {'vix', 'gold', 'oil_brent'} <= set(market_fetcher.FEED_SYMBOLS)


def test_a_cut_made_by_the_safety_net_is_logged_without_content(caplog):
    source = [chapter('chiusure', "Le borse hanno chiuso. Nella seduta di venerdì, l'S&P 500 è salito dell'1,5%.")]
    wrong = {'audio_chapters_en': [chapter('chiusure', 'Markets closed. S&P 500 up 1.5% on the prior close.')]}
    translate_chapters(lambda _: wrong, source, SATURDAY)
    assert 'chapter=chiusure reason=market_period sentences_removed=1 of 2' in caplog.text
    assert 'borse' not in caplog.text

import base64
import json
from datetime import datetime
from unittest.mock import Mock

import pytest
import requests

import admission
from admission import AttemptLedger, ROME, decide, empty_ledger


class GitHubFile:
    """In-memory Contents API with SHA compare-and-swap."""
    def __init__(self):
        self.content, self.version = None, 0
        self.before_put = None
        self.lose_response = False

    def get(self, url, **kwargs):
        if self.content is None:
            return Mock(status_code=404)
        payload = {'sha': str(self.version),
                   'content': base64.b64encode(self.content.encode()).decode()}
        return Mock(status_code=200, json=lambda: payload)

    def put(self, url, json=None, **kwargs):
        if self.before_put:
            hook, self.before_put = self.before_put, None
            hook()
        expected = str(self.version) if self.content is not None else None
        if json.get('sha') != expected:
            return Mock(status_code=409)
        self.content = base64.b64decode(json['content']).decode()
        self.version += 1
        if self.lose_response:
            self.lose_response = False
            raise requests.Timeout()
        return Mock(status_code=200)

    def keys(self):
        return [a['key'] for a in json.loads(self.content)['attempts']]


def at(value):
    return datetime.fromisoformat(value).replace(tzinfo=ROME)


def ledger(store, date='2026-12-24'):
    return AttemptLedger(date, session=store, repo='synthetic/repo', token='synthetic')


@pytest.mark.parametrize('day', ['2026-07-01', '2026-12-01'])
@pytest.mark.parametrize('clock,allowed', [('07:39', False), ('07:40', True),
                                           ('09:30', True), ('09:31', False)])
def test_window_is_rome_time_in_summer_and_winter(day, clock, allowed):
    assert decide(empty_ledger(day), at(f'{day}T{clock}'), key='1-1')[0] is allowed


def test_delayed_backup_cron_cannot_generate():
    assert ledger(GitHubFile(), '2026-12-23').admit(
        key='507-1', event='schedule', now=at('2026-12-23T13:41')) == (False, 'outside_window')


def test_three_attempts_with_cooldown_then_cap_even_when_forced():
    store = GitHubFile()
    admit = lambda key, clock, force=False: ledger(store).admit(
        key=key, event='workflow_dispatch', now=at(f'2026-12-24T{clock}'), force=force)
    assert admit('1-1', '07:43') == (True, 'admitted')
    assert admit('2-1', '07:50') == (False, 'cooldown')
    assert admit('2-1', '08:00')[0] and admit('3-1', '08:20')[0]
    assert admit('4-1', '08:40') == (False, 'attempt_cap_reached')
    assert admit('4-1', '14:00', True) == (False, 'attempt_cap_reached')
    assert store.keys() == ['1-1', '2-1', '3-1']


def test_concurrent_admission_cannot_exceed_the_cap():
    store = GitHubFile()
    for key, clock in (('1-1', '07:40'), ('2-1', '08:00')):
        ledger(store).admit(key=key, event='x', now=at(f'2026-12-24T{clock}'))
    store.before_put = lambda: ledger(store).admit(
        key='other-1', event='x', now=at('2026-12-24T08:20'))
    assert ledger(store).admit(key='mine-1', event='x', now=at('2026-12-24T08:20'))[0] is False
    assert store.keys() == ['1-1', '2-1', 'other-1']


def test_lost_write_response_counts_once_and_rerun_attempt_is_not_admitted():
    store = GitHubFile()
    store.lose_response = True
    assert ledger(store).admit(key='9-1', event='x', now=at('2026-12-24T07:40'))[0]
    assert store.keys() == ['9-1']
    assert ledger(store).holds('9-1') and not ledger(store).holds('9-2')


def test_identical_semantic_failures_stop_but_transient_ones_do_not():
    for reason, allowed in (('semantic:translation:crypto', False), ('transient:provider', True)):
        store = GitHubFile()
        for key, clock in (('1-1', '07:40'), ('2-1', '08:00')):
            ledger(store).admit(key=key, event='x', now=at(f'2026-12-24T{clock}'))
            assert ledger(store).finish(key, 'failed', reason)
        assert ledger(store).admit(key='3-1', event='x', now=at('2026-12-24T08:20'))[0] is allowed


def test_new_day_has_a_new_budget_and_unreadable_ledger_refuses():
    assert decide(empty_ledger('2026-12-25'), at('2026-12-25T07:40'), key='5-1')[0]
    broken = Mock()
    broken.get.return_value = Mock(status_code=500)
    with pytest.raises(RuntimeError):
        ledger(broken).admit(key='1-1', event='x', now=at('2026-12-24T07:40'))


def test_force_needs_a_manual_dispatch(monkeypatch, tmp_path):
    store = GitHubFile()
    for name, value in {'GITHUB_REPOSITORY': 'synthetic/repo', 'GITHUB_TOKEN': 'synthetic',
                        'GITHUB_RUN_ID': '7', 'GITHUB_OUTPUT': str(tmp_path / 'out'),
                        'GITHUB_STEP_SUMMARY': str(tmp_path / 'sum'), 'BRIEFING_FORCE': 'true',
                        'GITHUB_EVENT_NAME': 'schedule'}.items():
        monkeypatch.setenv(name, value)
    admission.main(['admit'], now=at('2026-12-24T13:41'), session=store)
    assert 'admitted=false' in (tmp_path / 'out').read_text()
    monkeypatch.setenv('GITHUB_EVENT_NAME', 'workflow_dispatch')
    admission.main(['admit'], now=at('2026-12-24T13:41'), session=store)
    assert 'admitted=true' in (tmp_path / 'out').read_text()


def test_retry_is_not_refused_by_queue_jitter_inside_the_watchdog_lock():
    from datetime import datetime, timedelta, timezone
    import admission
    first = datetime(2026, 12, 24, 6, 45, tzinfo=timezone.utc)
    ledger = {'attempts': [{'key': '1-1', 'admitted_at': first.isoformat()}]}
    assert admission.decide(ledger, first + timedelta(minutes=14), key='2-1') == (True, 'admitted')
    assert admission.decide(ledger, first + timedelta(minutes=9), key='2-1') == (False, 'cooldown')

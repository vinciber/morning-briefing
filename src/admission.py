"""Single admission point for generation attempts.

The workflow is the only writer of data/attempts/{date}.json. Every trigger
(watchdog, backup cron, manual dispatch) passes here before any fetch, AI or
TTS work, and an attempt is counted exactly once, here. The GitHub Contents
SHA is the compare-and-swap; any doubt refuses the generation.
"""
import base64
import json
import os
import sys
from datetime import datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

import requests

ROME = ZoneInfo('Europe/Rome')
WINDOW_START = 7 * 60 + 40
WINDOW_END = 9 * 60 + 30
MAX_ATTEMPTS = 3
# Below the watchdog's 15-minute dispatch lock, so queue jitter cannot refuse a retry.
COOLDOWN = timedelta(minutes=10)
CAS_RETRIES = 3


def in_window(now):
    local = now.astimezone(ROME)
    return WINDOW_START <= local.hour * 60 + local.minute <= WINDOW_END


def rome_date(now):
    return now.astimezone(ROME).date().isoformat()


def empty_ledger(date):
    return {'schema_version': 1, 'date': date, 'attempts': []}


def decide(ledger, now, *, key, force=False):
    """Return (admitted, reason). `force` lifts the time window, never the cap."""
    attempts = ledger['attempts']
    if any(a['key'] == key for a in attempts):
        return True, 'already_admitted'
    if not force and not in_window(now):
        return False, 'outside_window'
    if len(attempts) >= MAX_ATTEMPTS:
        return False, 'attempt_cap_reached'
    semantic = [a.get('reason') for a in attempts
                if str(a.get('reason') or '').startswith('semantic:')]
    if not force and len(semantic) != len(set(semantic)):
        return False, 'repeated_semantic_failure'
    if not force and attempts:
        last = datetime.fromisoformat(attempts[-1]['admitted_at'])
        if now - last < COOLDOWN:
            return False, 'cooldown'
    return True, 'admitted'


class AttemptLedger:
    def __init__(self, date, session=requests, repo=None, token=None):
        repo = repo or os.environ.get('GITHUB_REPOSITORY', '')
        token = token or os.environ.get('GITHUB_TOKEN', '')
        if not repo or not token:
            raise RuntimeError('Attempt ledger credentials unavailable')
        self.date = date
        self.session = session
        self.url = f'https://api.github.com/repos/{repo}/contents/data/attempts/{date}.json'
        self.headers = {'Authorization': f'Bearer {token}', 'Accept': 'application/vnd.github+json'}
        self.sha = None

    def load(self):
        response = self.session.get(self.url, headers=self.headers, params={'ref': 'main'}, timeout=15)
        if response.status_code == 404:
            self.sha = None
            return empty_ledger(self.date)
        if response.status_code != 200:
            raise RuntimeError(f'Cannot read attempt ledger: HTTP {response.status_code}')
        payload = response.json()
        ledger = json.loads(base64.b64decode(payload['content']))
        if ledger.get('date') != self.date or not isinstance(ledger.get('attempts'), list):
            raise RuntimeError('Attempt ledger is malformed')
        self.sha = payload['sha']
        return ledger

    def _save(self, ledger):
        body = {'message': f'briefing attempts: {self.date}', 'branch': 'main',
                'content': base64.b64encode(json.dumps(ledger, sort_keys=True).encode()).decode()}
        if self.sha:
            body['sha'] = self.sha
        try:
            response = self.session.put(self.url, headers=self.headers, json=body, timeout=15)
        except requests.RequestException:
            return False  # Unknown outcome: the reload below finds our key if it landed.
        return response.status_code in (200, 201)

    def admit(self, *, key, event, now, force=False):
        for _ in range(CAS_RETRIES):
            ledger = self.load()
            admitted, reason = decide(ledger, now, key=key, force=force)
            if not admitted or reason == 'already_admitted':
                return admitted, reason
            ledger['attempts'].append({
                'key': key, 'event': event, 'forced': bool(force),
                'admitted_at': now.astimezone(ROME).isoformat(timespec='seconds'),
                'outcome': None, 'reason': None})
            if self._save(ledger):
                return True, 'admitted'
        ledger = self.load()
        if any(a['key'] == key for a in ledger['attempts']):
            return True, 'admitted'
        return False, 'ledger_conflict'

    def holds(self, key):
        return any(a['key'] == key for a in self.load()['attempts'])

    def finish(self, key, outcome, reason=None):
        for _ in range(CAS_RETRIES):
            ledger = self.load()
            entry = next((a for a in ledger['attempts'] if a['key'] == key), None)
            if entry is None:
                return False
            entry['outcome'], entry['reason'] = outcome, reason
            if self._save(ledger):
                return True
        return False


def failure_path():
    return Path(os.environ.get('RUNNER_TEMP', '/tmp')) / 'briefing_failure_reason'


def record_failure(reason):
    """Store a short, content-free fingerprint for the finish step."""
    try:
        failure_path().write_text(str(reason)[:120], encoding='utf-8')
    except OSError:
        pass


def run_key(environ=None):
    environ = os.environ if environ is None else environ
    return f"{environ['GITHUB_RUN_ID']}-{environ.get('GITHUB_RUN_ATTEMPT', '1')}"


def main(argv, *, now=None, session=requests):
    now = now or datetime.now(ROME)
    command = argv[0]
    ledger = AttemptLedger(rome_date(now), session)
    key = run_key()
    if command == 'admit':
        force = os.environ.get('BRIEFING_FORCE') == 'true' and \
            os.environ.get('GITHUB_EVENT_NAME') == 'workflow_dispatch'
        admitted, reason = ledger.admit(
            key=key, event=os.environ.get('GITHUB_EVENT_NAME', ''), now=now, force=force)
        output = os.environ.get('GITHUB_OUTPUT')
        if output:
            with open(output, 'a') as handle:
                handle.write(f'admitted={str(admitted).lower()}\nreason={reason}\n')
        summary = os.environ.get('GITHUB_STEP_SUMMARY')
        if summary:
            with open(summary, 'a') as handle:
                handle.write(f"### Generation {'admitted' if admitted else 'skipped'}: {reason}\n")
        print(f"admission={'yes' if admitted else 'skipped'} reason={reason}")
        return 0
    if command == 'verify':
        # "Re-run failed jobs" reuses old job outputs with a new run attempt.
        if ledger.holds(key):
            return 0
        print('This run attempt was never admitted: start a new run instead.')
        return 1
    if command == 'finish':
        outcome = 'success' if argv[1] == 'success' else 'failed'
        reason = None
        if outcome == 'failed':
            try:
                reason = failure_path().read_text(encoding='utf-8').strip() or 'unknown'
            except OSError:
                reason = 'unknown'
        return 0 if ledger.finish(key, outcome, reason) else 1
    raise ValueError(f'Unknown command {command}')


if __name__ == '__main__':
    sys.exit(main(sys.argv[1:]))

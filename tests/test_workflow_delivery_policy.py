from pathlib import Path

import yaml


WORKFLOW = Path(__file__).resolve().parents[1] / '.github/workflows/briefing.yml'


def test_telegram_delivery_does_not_gate_a_published_briefing():
    workflow = yaml.safe_load(WORKFLOW.read_text())
    steps = workflow['jobs']['notify']['steps']
    delivery = next(step for step in steps if step.get('id') == 'telegram_delivery')
    report = next(
        step for step in steps
        if step.get('name') == 'Report pending Telegram retry'
    )

    assert delivery['continue-on-error'] is True
    assert delivery['run'] == 'python src/telegram_bot.py --send --published'
    assert report['if'] == "steps.telegram_delivery.outcome == 'failure'"
    assert workflow['jobs']['admit']['if'] == "needs.check.outputs.content_ready != 'true'"
    assert workflow['jobs']['briefing']['if'] == "needs.admit.outputs.admitted == 'true'"
    assert 'needs.briefing.result' in workflow['jobs']['deploy']['if']
    assert 'always()' in workflow['jobs']['notify']['if']


def test_nothing_is_fetched_or_generated_before_admission():
    jobs = yaml.safe_load(WORKFLOW.read_text())['jobs']
    steps = [step.get('run', '') for step in jobs['briefing']['steps']]
    verify = next(i for i, run in enumerate(steps) if 'admission.py verify' in run)
    first_work = next(i for i, run in enumerate(steps) if 'src/fetcher.py' in run)
    assert verify < first_work
    assert jobs['briefing']['needs'] == ['check', 'admit']
    assert not any('fetcher.py' in s.get('run', '') for s in jobs['republish']['steps'])

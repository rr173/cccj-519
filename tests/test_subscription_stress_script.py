"""Run the subscription budget scenario as a pytest case.

The scenario itself lives in ``scripts/verify_subscriptions.py`` (it spawns
its own setup/run/reopen/verify subprocesses and enforces the 12 MiB peak
allocated-space budget over 128 full-batch replacements). This wrapper keeps
the whole verification one command away:

    python3 -m pytest tests/test_subscription_stress_script.py -q
"""
import subprocess
import sys

from tests.test_draft_stress_script import REPO_ROOT

SCRIPT = REPO_ROOT + '/scripts/verify_subscriptions.py'


def test_verify_subscriptions_stress_all(tmp_path):
    directory = str(tmp_path / 'subscription-stress')
    rv = subprocess.run(
        [sys.executable, SCRIPT, 'all', '--dir', directory],
        cwd=REPO_ROOT, timeout=900,
        stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
    )
    output = rv.stdout.decode(errors='replace')
    assert rv.returncode == 0, output
    assert 'SUBSCRIPTION BUDGET OK' in output, output
    assert 'ALL SUBSCRIPTION CHECKS PASSED' in output, output
    # The budget line must report an increment under the 12 MiB budget
    assert 'increment=' in output, output

"""Run the large in-service draft budget scenario as a pytest case.

The scenario itself lives in ``scripts/verify_drafts.py`` (it spawns its own
setup/draft/publish/verify subprocesses and enforces the 32 MiB peak
allocated-space budget). This wrapper keeps the whole verification one
command away:

    python3 -m pytest tests/test_draft_stress_script.py -q
"""
import os
import subprocess
import sys

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SCRIPT = os.path.join(REPO_ROOT, 'scripts', 'verify_drafts.py')


def test_verify_drafts_stress_all(tmp_path):
    directory = str(tmp_path / 'draft-stress')
    rv = subprocess.run(
        [sys.executable, SCRIPT, 'all', '--dir', directory],
        cwd=REPO_ROOT, timeout=900,
        stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
    )
    output = rv.stdout.decode(errors='replace')
    assert rv.returncode == 0, output
    assert 'DRAFT BUDGET OK' in output, output
    assert 'ALL DRAFT CHECKS PASSED' in output, output
    # The budget line must report an increment strictly under 32 MiB; the
    # script already asserts it, but keep the number visible in failures.
    assert 'increment=' in output

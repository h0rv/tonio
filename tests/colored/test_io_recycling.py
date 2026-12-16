import subprocess
import sys
from pathlib import Path

import pytest
from recycling_scenario import scenario


if sys.platform == 'win32':
    pytest.skip('socketpair readiness entries are Unix only', allow_module_level=True)


def test_recycled_entries_never_report_stale_readiness_or_foreign_wakes(run):
    run(scenario())


def test_recycled_entries_on_the_current_thread_runtime():
    script = Path(__file__).with_name('recycling_scenario.py')
    done = subprocess.run(  # noqa: S603
        [sys.executable, str(script)], capture_output=True, text=True, timeout=120, check=False
    )
    assert done.returncode == 0, done.stderr
    assert done.stdout.strip() == 'ok'

import pathlib
import shutil
import subprocess

import pytest

ROOT = pathlib.Path(__file__).resolve().parent.parent


def test_console_has_no_html_sinks():
    src = (ROOT / "gateway/static/app.js").read_text()
    code = "\n".join(l for l in src.splitlines() if not l.lstrip().startswith("//"))
    for sink in ("innerHTML", "outerHTML", "insertAdjacentHTML", "document.write"):
        assert sink not in code, sink


@pytest.mark.skipif(shutil.which("node") is None, reason="node not installed")
def test_console_renders_hostile_kafka_strings_as_text():
    r = subprocess.run(["node", str(ROOT / "tests/console_render.test.js")], capture_output=True, text=True)
    assert r.returncode == 0, r.stderr + r.stdout

import json
import subprocess
import sys
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

name = sys.argv[1]
here = Path(__file__).resolve().parent
out_dir = here.parent / "evidence"
out_dir.mkdir(exist_ok=True)


def run(script):
    r = subprocess.run([sys.executable, str(here / script)], capture_output=True, text=True,
                       encoding="utf-8", errors="replace")
    return (r.stdout + r.stderr).rstrip(), r.returncode


parts = [f"# {name}   {datetime.now(timezone.utc):%Y-%m-%d %H:%M:%S} UTC", ""]
try:
    with urllib.request.urlopen("http://localhost:8083/jobs/overview", timeout=10) as response:
        jobs = json.load(response)["jobs"]
    parts.append("Flink jobs: " + (", ".join(f"{j['name']}={j['state']}" for j in jobs) or "none"))
except Exception as exc:
    parts.append(f"Flink REST unreachable: {exc}")
for script in ("reconcile_layers.py", "check_windows.py"):
    text, code = run(script)
    parts += ["", f"## {script} (exit code {code})", text]
text = "\n".join(parts)
(out_dir / f"{name}.txt").write_text(text, encoding="utf-8")
print(text)
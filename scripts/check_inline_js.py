"""Syntax-check the <script> blocks inside templates/*.html with Node."""

import pathlib
import re
import subprocess
import sys
import tempfile

root = pathlib.Path(__file__).resolve().parent.parent
failed = False
checked = 0
with tempfile.TemporaryDirectory() as tmp:
    for page in sorted((root / "templates").glob("*.html")):
        blocks = re.findall(r"<script(?![^>]*\bsrc=)[^>]*>(.*?)</script>", page.read_text(encoding="utf-8"), re.S)
        for index, code in enumerate(blocks):
            target = pathlib.Path(tmp) / f"{page.stem}_{index}.js"
            target.write_text(code, encoding="utf-8")
            result = subprocess.run(["node", "--check", str(target)], capture_output=True, text=True)
            checked += 1
            if result.returncode:
                failed = True
                print(f"{page.name}, script {index + 1}:\n{result.stderr}")
print(f"Checked {checked} script blocks.")
sys.exit(1 if failed else 0)

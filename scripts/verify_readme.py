"""Checks that the Java in README.md is the Java we compile and test: every java block has to be a
region of an example, and every region has to be in the README.

Usage, from the project root: python3 scripts/verify_readme.py .
"""
import pathlib
import re
import sys
import textwrap

root = pathlib.Path(sys.argv[1])
readme = (root / "README.md").read_text()
marker = re.compile(r"\s*// (end)?region \S+\s*$")

# ReportsIT is still in drafts/examples, because compiling it needs Spring.
examples = [p for folder in ("src/test/java/example", "drafts/examples") for p in (root / folder).glob("*.java")]
regions = {}
for path in sorted(examples):
    lines = path.read_text().splitlines()
    starts = {}
    for i, line in enumerate(lines):
        if m := re.match(r"\s*// region (\S+)\s*$", line):
            starts[m.group(1)] = i
        elif m := re.match(r"\s*// endregion (\S+)\s*$", line):
            name = m.group(1)
            body = [l for l in lines[starts.pop(name) + 1 : i] if not marker.match(l)]
            regions[name] = textwrap.dedent("\n".join(body)).strip("\n")

blocks = re.findall(r"```java\n(.*?)\n```", readme, re.S)
failures = 0
for name, text in regions.items():
    ok = text in blocks
    failures += not ok
    print(f"{'OK  ' if ok else 'FAIL'} region {name} ({len(text.splitlines())} lines) is in the README")
for i, block in enumerate(blocks):
    ok = block in regions.values()
    failures += not ok
    print(f"{'OK  ' if ok else 'FAIL'} README java block {i + 1} comes from a compiled region")
if not blocks:
    failures += 1
    print("FAIL no java blocks found in the README")
sys.exit(1 if failures else 0)

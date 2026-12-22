"""Checks that every example region appears verbatim in README.md, and that every java block in
README.md comes from a compiled region. Examples move from drafts/examples/ to src/test/java/example/
once they run against a real cluster."""
import pathlib
import re
import sys
import textwrap

root = pathlib.Path(sys.argv[1])  # project root, e.g. python3 drafts/checks/verify_readme.py .
readme = (root / "README.md").read_text()
marker = re.compile(r"\s*// (end)?region \S+\s*$")

regions = {}
examples = [p for folder in ("drafts/examples", "src/test/java/example") for p in (root / folder).rglob("*.java")]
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
    print(f"{'OK  ' if ok else 'FAIL'} region {name} ({len(text.splitlines())} lines)")
for i, block in enumerate(blocks):
    ok = block in regions.values()
    failures += not ok
    print(f"{'OK  ' if ok else 'FAIL'} README java block {i + 1} comes from a compiled region")
sys.exit(1 if failures else 0)

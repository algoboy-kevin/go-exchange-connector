#!/usr/bin/env bash
# lane-report — the default lane with per-package timing against the cap.
#
# Runs exactly the default lane (go test -count=1 -p 2 -timeout <cap> ./...),
# but with -json so every test package's own elapsed time is visible. Prints
# the packages slowest first with a PASS/OVER marker against the cap, and exits
# non-zero when the lane fails or any package exceeds the cap. The cap is
# applied by go test per test binary; this script only measures and reports.
#
# Usage: scripts/lane-report.sh [seconds]     (default 30)
set -u

CAP="${1:-30}"
CAP="${CAP%s}"                     # accept "30" or "30s"
case "$CAP" in
  '' | *[!0-9]*) echo "lane-report: cap must be a number of seconds: '$1'" >&2; exit 2 ;;
esac

cd "$(dirname "${BASH_SOURCE[0]}")/.." || exit 2

if ! command -v go >/dev/null 2>&1; then
  echo "lane-report: go not found in PATH" >&2
  exit 2
fi
if ! command -v python3 >/dev/null 2>&1; then
  echo "lane-report: python3 not found in PATH" >&2
  exit 2
fi

json=$(mktemp -t lane-report.XXXXXX.json)
err=$(mktemp -t lane-report.XXXXXX.err)
trap 'rm -f "$json" "$err"' EXIT

start=$(date +%s)
GOMAXPROCS="${GOMAXPROCS:-2}" go test -count=1 -p "${P:-2}" -timeout "${CAP}s" \
  -json ./... >"$json" 2>"$err"
rc=$?
wall=$(( $(date +%s) - start ))

python3 - "$json" "$CAP" "$rc" "$wall" "$err" "${P:-2}" <<'PY'
import json
import sys

path, cap, rc, wall, err_path, procs = sys.argv[1], int(sys.argv[2]), int(sys.argv[3]), int(sys.argv[4]), sys.argv[5], sys.argv[6]
pkgs = {}          # package -> elapsed
failed_tests = {}  # package -> [test names]
pkgs_with_tests = set()
outputs = {}       # (package, test or "") -> [lines]

for line in open(path, encoding="utf-8", errors="replace"):
    line = line.strip()
    if not line.startswith("{"):
        continue
    try:
        e = json.loads(line)
    except json.JSONDecodeError:
        continue
    act, pkg = e.get("Action"), e.get("Package", "")
    test = e.get("Test") or ""
    if act == "output":
        outputs.setdefault((pkg, test), []).append(e.get("Output", ""))
    elif act in ("pass", "fail", "skip") and not test:
        pkgs[pkg] = e.get("Elapsed", 0)
        if act == "fail":
            failed_tests.setdefault(pkg, [])
    elif act == "fail" and test:
        failed_tests.setdefault(pkg, []).append(test)
        pkgs_with_tests.add(pkg)
    elif act in ("pass", "skip") and test:
        pkgs_with_tests.add(pkg)

over = [(p, t) for p, t in pkgs.items() if t > cap]
print(f"lane-report: default lane, -p {procs}, -timeout {cap}s per binary, {len(pkgs)} packages, wall {wall}s")
print()
print(f"{'elapsed':>9}  {'package':<46}  result")
for p, t in sorted(pkgs.items(), key=lambda kv: (-kv[1], kv[0])):
    short = p.split("/connector/")[-1]
    print(f"{t:8.2f}s  {short:<46}  {'OVER' if t > cap else 'PASS'}")
print()
print(f"{len(over)}/{len(pkgs)} package(s) over the {cap}s cap; lane exit {rc}")
print(f"{len(pkgs_with_tests)} of {len(pkgs)} packages carry tests; the rest report no test files")
if over:
    print("over: " + ", ".join(f"{p.split('/connector/')[-1]} {t:.2f}s" for p, t in sorted(over, key=lambda kv: -kv[1])))

if rc != 0:
    print()
    print("lane failed; failing tests and their last output:")
    shown = set()
    for pkg, tests in sorted(failed_tests.items()):
        for t in tests:
            if t == "":
                continue
            shown.add((pkg, t))
            print(f"  {pkg.split('/connector/')[-1]}: {t}")
            for l in outputs.get((pkg, t), [])[-15:]:
                print(f"    {l.rstrip()}")
    for pkg, tests in sorted(failed_tests.items()):
        if tests:
            continue
        shown.add((pkg, ""))
        print(f"  {pkg.split('/connector/')[-1]}: (package failed; no test output)")
        for l in outputs.get((pkg, ""), [])[-15:]:
            print(f"    {l.rstrip()}")
    if not shown:
        for (pkg, t), lines in list(outputs.items())[-20:]:
            print(f"  {pkg.split('/connector/')[-1]}: {t or '(package)'}")
            for l in lines[-15:]:
                print(f"    {l.rstrip()}")
    if not outputs:
        try:
            print(open(err_path, encoding="utf-8", errors="replace").read().rstrip())
        except OSError:
            pass

sys.exit(1 if (rc != 0 or over) else 0)
PY
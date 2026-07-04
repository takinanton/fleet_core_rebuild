""
import sys, re, pathlib
REPO = sys.argv[1] if len(sys.argv) > 1 else "."
sys.path.insert(0, REPO)
from hyperliquid.utils.signing import float_to_usd_int

PATHOLOGICAL = 72.95652778947826
fails = []

try:
    float_to_usd_int(PATHOLOGICAL)
    fails.append("raw float did NOT raise — SDK precondition changed; revisit guard")
except ValueError:
    pass

try:
    float_to_usd_int(round(float(PATHOLOGICAL), 6))
except ValueError as e:
    fails.append("round(usd,6) still raised: %s" % (e,))

src = pathlib.Path(REPO, "bot/exchange_hl.py").read_text()
m = re.search(r"def add_isolated_margin\b.*?(?:\n    def |\Z)", src, re.S)
body = m.group(0) if m else ""
if "update_isolated_margin(" not in body:
    fails.append("add_isolated_margin: update_isolated_margin call not found")
elif not re.search(r"update_isolated_margin\(\s*round\(", body):
    fails.append("add_isolated_margin: SDK call NOT wrapped in round() — float-round regression!")

if fails:
    print("FAILED:"); [print("  -", f) for f in fails]; sys.exit(1)
print("ALL REMEDY-A FLOAT-ROUND GUARD TESTS PASSED")

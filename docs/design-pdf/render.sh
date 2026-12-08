#!/usr/bin/env bash
# Builds DESIGN.pdf (two A4 pages, repository root) from DESIGN.html with headless Chrome,
# checks that nothing overflows a page, and sets the PDF's document information.
# Needs Google Chrome or Chromium and python3. Fonts (IBM Plex) load from Google Fonts.
set -euo pipefail
cd "$(dirname "$0")"
CHROME="${CHROME:-/Applications/Google Chrome.app/Contents/MacOS/Google Chrome}"
OUT=../../DESIGN.pdf
RAW="$(mktemp "${TMPDIR:-/tmp}/design.XXXXXX")"
trap 'rm -f "$RAW"' EXIT

# 1. Layout check: the page's own script reports space left on each page.
report="$("$CHROME" --headless=new --disable-gpu --virtual-time-budget=20000 --window-size=794,1123 \
  --dump-dom "file://$PWD/DESIGN.html" 2>/dev/null | grep -o 'data-check="[^"]*"' | sed 's/&quot;/"/g')"
echo "$report"
if [[ -z "$report" || "$report" == *needs* || "$report" == *"too wide"* ]]; then
  echo "layout check failed" >&2; exit 1
fi

# 2. Print to A4.
"$CHROME" --headless=new --disable-gpu --no-pdf-header-footer --virtual-time-budget=20000 \
  --run-all-compositor-stages-before-draw --print-to-pdf="$RAW" "file://$PWD/DESIGN.html" >/dev/null 2>&1

# 3. Document information, appended as an incremental update (the page content is untouched).
python3 -I - "$RAW" "$OUT" <<'PY'
import re, sys, time
src, dst = sys.argv[1], sys.argv[2]
data = open(src, "rb").read()
trailer = data[data.rindex(b"trailer"):]
size = int(re.search(rb"/Size (\d+)", trailer).group(1))
root = re.search(rb"/Root (\d+ \d+ R)", trailer).group(1)
prev = int(re.search(rb"startxref\s+(\d+)", trailer).group(1))
def s(v):
    if all(ord(c) < 128 for c in v):
        return b"(" + v.replace("\\", "\\\\").replace("(", "\\(").replace(")", "\\)").encode() + b")"
    return b"<FEFF" + v.encode("utf-16-be").hex().upper().encode() + b">"
tz = time.strftime("%z")
now = time.strftime("D:%Y%m%d%H%M%S") + tz[0] + tz[1:3] + "'" + tz[3:5] + "'"
info = {
    "Title": "Headway — Design document",
    "Author": "JeyaViknan",
    "Subject": "Multi-tenant event delivery: assumptions, components, data model, consistency, failure modes, scope",
    "Keywords": "event delivery, webhooks, per-key ordering, deficit round robin, leases, fencing, PostgreSQL",
    "Creator": "docs/design-pdf/DESIGN.html, printed with headless Chrome",
    "Producer": "Skia/PDF",
}
body = b"<<" + b"".join(b"/" + k.encode() + b" " + s(v) for k, v in info.items())
body += b"/CreationDate (" + now.encode() + b")/ModDate (" + now.encode() + b")>>"
if not data.endswith(b"\n"):
    data += b"\n"
off = len(data)
obj = b"%d 0 obj\n" % size + body + b"\nendobj\n"
xref = len(data) + len(obj)
tail = b"xref\n%d 1\n%010d 00000 n \n" % (size, off)
tail += b"trailer\n<</Size %d /Root %s /Info %d 0 R /Prev %d>>\nstartxref\n%d\n%%%%EOF\n" % (size + 1, root, size, prev, xref)
open(dst, "wb").write(data + obj + tail)
PY

command -v pdfinfo >/dev/null && pdfinfo "$OUT" | grep -E '^(Title|Author|Pages|Page size):'
echo "wrote $OUT"

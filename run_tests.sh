#!/bin/sh
# Run every example's offline test suite. Needs: pip install metatraderapi pytest
set -e
for d in trade-copier trading-journal telegram-alerts; do
  echo "== $d"
  (cd "$d" && python -m pytest)
done

#!/usr/bin/env bash
# Downloads the DOL LCA disclosure files into data/landing.
# One file per fiscal quarter, holding the cases DOL decided in that quarter.
#
#   ./scripts/download_lca.sh                      # default set below
#   ./scripts/download_lca.sh FY2027_Q1            # just one new quarter
set -euo pipefail

# DOL moved newer files to /media; older ones are still under the old path
BASES=("https://www.dol.gov/media" "https://www.dol.gov/sites/dolgov/files/ETA/oflc/pdfs")
DEST="$(dirname "$0")/../data/landing"
mkdir -p "$DEST"

if [ "$#" -gt 0 ]; then
  PERIODS=("$@")
else
  # two full fiscal years, Oct 2024 - Sep 2026: 8 files, ~1.2M cases
  PERIODS=(FY2025_Q1 FY2025_Q2 FY2025_Q3 FY2025_Q4 FY2026_Q1 FY2026_Q2 FY2026_Q3 FY2026_Q4)
fi

for p in "${PERIODS[@]}"; do
  file="LCA_Disclosure_Data_${p}.xlsx"
  if [ -f "$DEST/$file" ]; then
    echo "have $file"
    continue
  fi
  for base in "${BASES[@]}"; do
    echo "trying $base/$file"
    if curl -fL --retry 3 -o "$DEST/$file.part" "$base/$file"; then
      mv "$DEST/$file.part" "$DEST/$file"
      break
    fi
  done
  [ -f "$DEST/$file" ] || { echo "could not find $file on dol.gov" >&2; exit 1; }
done

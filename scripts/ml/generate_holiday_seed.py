"""
Generate dbt/seeds/reference/holidays.csv: US federal and New Jersey state
public holidays (docs/governance/decisions/0015, section 3).

The CSV is committed and reviewed like any reference data (decision 0009).
Rerun this script to add years:
    uv run python scripts/ml/generate_holiday_seed.py
"""

import csv
from pathlib import Path
from datetime import date, timedelta

import holidays

YEARS = range(2021, 2028)
SEED_PATH = Path(__file__).resolve().parents[2] / "dbt" / "seeds" / "reference" / "holidays.csv"

def nj_election_day(year: int) -> date:
    """General Election Day: the first Tuesday after the first Monday in November.

    N.J.S.A. 36:1-1 makes any general election day a New Jersey legal holiday,
    and New Jersey holds a general election every year (state offices in odd
    years). python-holidays only lists it in even years, so it is added here.
    """
    first = date(year, 11, 1)
    first_monday = first + timedelta(days=(0 - first.weekday()) % 7)
    return first_monday + timedelta(days=1)

def holiday_rows() -> list[dict]:
    federal = holidays.US(years=YEARS)
    new_jersey = holidays.US(years=YEARS, subdiv="NJ")
    for year in YEARS:
        new_jersey[nj_election_day(year)] = "Election Day"
    rows = []
    for day in sorted(new_jersey):
        for name in new_jersey.get_list(day):
            scope = "federal" if day in federal else "new_jersey"
            rows.append({
                "holiday_date": day.isoformat(), "holiday_name": name, "scope": scope
            })
    return rows

def main() -> None:
    rows = holiday_rows()
    with open(SEED_PATH, "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=["holiday_date", "holiday_name", "scope"])
        writer.writeheader()
        writer.writerows(rows)
    print(f"Wrote {len(rows)} holidays to {SEED_PATH}")

if __name__ == "__main__":
    main()

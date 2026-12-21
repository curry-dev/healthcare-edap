"""Build the handbook's inpatient quality mart locally from synthetic landing CSVs."""
from __future__ import annotations

import argparse
import csv
import hashlib
import io
import json
import re
import zipfile
from collections import Counter, defaultdict
from datetime import date, datetime, timezone
from decimal import Decimal, ROUND_HALF_UP
from pathlib import Path

FAMILIES = [
    (r"heart failure", "Heart failure"),
    (r"chronic obstructive|copd|emphysema|chronic bronchitis", "COPD"),
    (r"pneumonia", "Pneumonia"),
    (r"diabetes", "Diabetes"),
    (r"myocardial infarction|coronary", "Coronary disease"),
    (r"chronic kidney", "Chronic kidney disease"),
]


def condition_family(text):
    return next((family for pattern, family in FAMILIES
                 if re.search(pattern, text.lower())), "Other")


def read_csv(source, relative_path):
    if source.is_dir():
        matches = [p for p in source.rglob(Path(relative_path).name)
                   if p.as_posix().endswith(relative_path)]
        if len(matches) != 1:
            raise ValueError(f"Expected one source {relative_path}, got {len(matches)}")
        with matches[0].open(encoding="utf-8-sig", newline="") as handle:
            return list(csv.DictReader(handle))
    with zipfile.ZipFile(source) as archive:
        matches = [name for name in archive.namelist()
                   if name.endswith(relative_path)]
        if len(matches) != 1:
            raise ValueError(f"Expected one source {relative_path}, got {len(matches)}")
        with archive.open(matches[0]) as raw:
            with io.TextIOWrapper(raw, encoding="utf-8-sig", newline="") as handle:
                return list(csv.DictReader(handle))


def timestamp(value):
    if not value:
        return None
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    return parsed.astimezone(timezone.utc) if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)


def money(value):
    if not value:
        return None
    return Decimal(value).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)


def unique(rows):
    """Equivalent to business-key dedup for this fixture; reject conflicting keys."""
    result = {}
    for row in rows:
        key = row["Id"]
        if not key:
            continue
        if key in result and result[key] != row:
            raise ValueError(f"Conflicting duplicate source ID: {key}")
        result[key] = row
    return result


def build(source):
    patients = {key: date.fromisoformat(row["DEATHDATE"]) if row["DEATHDATE"] else None
                for key, row in unique(read_csv(source, "ehr_csv/patients.csv")).items()
                if row["BIRTHDATE"] and date.fromisoformat(row["BIRTHDATE"]) <= date.today()}
    organizations = {k: r["NAME"] for k, r in unique(read_csv(source, "reference/organizations.csv")).items()}
    payers = {k: r["NAME"] for k, r in unique(read_csv(source, "reference/payers.csv")).items()}
    encounters = unique(read_csv(source, "ehr_csv/encounters.csv"))
    by_patient = defaultdict(list)
    for row in encounters.values():
        if row["ENCOUNTERCLASS"].lower() != "inpatient" or not row["PATIENT"]:
            continue
        start, stop = timestamp(row["START"]), timestamp(row["STOP"])
        cost = money(row["TOTAL_CLAIM_COST"])
        if stop is None or start is None or stop < start or (cost is not None and cost < 0):
            continue
        by_patient[row["PATIENT"]].append((start, stop, row, cost))

    stays = []
    for patient, group in sorted(by_patient.items()):
        group.sort(key=lambda item: (item[0], item[2]["Id"]))
        for i, (start, stop, row, cost) in enumerate(group):
            next_admit = group[i + 1][0] if i + 1 < len(group) else None
            days = (next_admit.date() - stop.date()).days if next_admit else None
            death = patients.get(patient)
            eligible = death is None or death > stop.date()
            stays.append({
                "encounter_id": row["Id"],
                "patient_key": hashlib.sha256(patient.encode()).hexdigest(),
                "hospital_id": row["ORGANIZATION"],
                "payer_id": row["PAYER"],
                "admit_date": start.date(),
                "discharge_date": stop.date(),
                "discharge_month": stop.date().replace(day=1),
                "length_of_stay_days": (stop.date() - start.date()).days,
                "condition_family": condition_family(row["REASONDESCRIPTION"] or row["DESCRIPTION"]),
                "total_claim_cost": cost,
                "payer_coverage": money(row["PAYER_COVERAGE"]),
                "is_index_stay": int(eligible),
                "readmit_30d": int(eligible and days is not None and 0 <= days <= 30),
                "days_to_readmit": days,
            })

    groups = defaultdict(list)
    for stay in stays:
        if stay["is_index_stay"]:
            key = (stay["discharge_month"], organizations.get(stay["hospital_id"]) or None,
                   payers.get(stay["payer_id"]) or None, stay["condition_family"])
            groups[key].append(stay)
    aggregate = []
    for key, group in sorted(groups.items(), key=lambda item: tuple(str(v or "") for v in item[0])):
        cnt = len(group)
        readmits = sum(r["readmit_30d"] for r in group)
        costs = [r["total_claim_cost"] for r in group if r["total_claim_cost"] is not None]
        aggregate.append(dict(zip(("discharge_month", "hospital_name", "payer_name", "condition_family"), key),
                              index_stays=cnt, readmissions_30d=readmits,
                              total_cost=sum(costs) if costs else None,
                              avg_length_of_stay_days=sum(r["length_of_stay_days"] for r in group) / cnt,
                              readmission_rate=(Decimal(readmits) / cnt).quantize(Decimal(".0001"), rounding=ROUND_HALF_UP)))
    return stays, aggregate


def reconcile(stays, aggregate):
    eligible = [row for row in stays if row["is_index_stay"]]
    index = sum(r["index_stays"] for r in aggregate)
    readmits = sum(r["readmissions_30d"] for r in aggregate)
    cost = sum(r["total_cost"] for r in aggregate if r["total_cost"] is not None)
    if (index, readmits, cost) != (len(eligible), sum(r["readmit_30d"] for r in eligible),
                                    sum(r["total_claim_cost"] for r in eligible if r["total_claim_cost"] is not None)):
        raise ValueError("Fact-to-aggregate reconciliation failed")
    if len({r["encounter_id"] for r in stays}) != len(stays):
        raise ValueError("Duplicate inpatient encounter")
    if not all(0 <= r["readmissions_30d"] <= r["index_stays"] for r in aggregate):
        raise ValueError("Invalid readmission counts")
    by_family = defaultdict(Counter)
    for row in aggregate:
        by_family[row["condition_family"]].update(index_stays=row["index_stays"], readmissions=row["readmissions_30d"])
    families = []
    for name, counts in by_family.items():
        families.append({"condition_family": name, **counts,
                         "rate_pct": round(100 * counts["readmissions"] / counts["index_stays"], 4)})
    families.sort(key=lambda row: (-row["rate_pct"], row["condition_family"]))
    return {
        "inpatient_stays": len(stays), "excluded_index_stays": len(stays) - index,
        "index_stays": index, "readmissions_30d": readmits,
        "readmission_rate_pct": round(100 * readmits / index, 4) if index else None,
        "total_cost": str(cost), "aggregate_rows": len(aggregate), "condition_families": families,
    }


def write_csv(path, rows):
    if not rows:
        raise ValueError(f"No rows to write: {path}")
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=list(rows[0]), lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path, help="HDP data-pack zip or extracted directory")
    parser.add_argument("--output", type=Path, default=Path(__file__).resolve().parent, help="Reporting directory")
    parser.add_argument("--verify-handbook", action="store_true", help="Require the supplied handbook fixture's expected totals")
    args = parser.parse_args()
    stays, aggregate = build(args.source)
    result = reconcile(stays, aggregate)
    if args.verify_handbook:
        if (result["index_stays"], result["readmissions_30d"], result["condition_families"][0]["condition_family"]) != (853, 108, "Coronary disease"):
            raise SystemExit(f"Handbook fixture mismatch: {result}")
    write_csv(args.output / "readmissions/fact_inpatient_stay.csv", stays)
    write_csv(args.output / "powerbi-data/agg_readmission_monthly.csv", aggregate)
    path = args.output / "readmissions/reconciliation.json"
    path.write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()

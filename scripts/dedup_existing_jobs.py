#!/usr/bin/env python3
"""One-off (2026-12-09): collapse Ontario duplicate rows created by the old
role+company+min+max+url dedup key (see update-jobs.sh _dedup_key).

Groups rows by the same key update-jobs.sh now uses (job-specific ATS URL alone;
generic URL + role). In each group the lowest id is kept (stable id: bookmarks,
archive dirs, enrichment). Nothing is deleted: removed rows are written to
data/jobs-duplicates.json with `duplicate_of`.

Kept row gets: last_seen = max of group; status active if any member active;
if any member was salary-QA suppressed, the kept row is suppressed too (old
LLM "corrections" were not grounded in source text, so suppression wins).

Usage: dedup_existing_jobs.py            # dry run, prints stats
       dedup_existing_jobs.py --apply    # writes jobs.json (atomic) + duplicates file
"""
import json
import re
import sys
from collections import defaultdict
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent
JOBS = REPO / "data" / "jobs.json"
DUPS = REPO / "data" / "jobs-duplicates.json"

_SPECIFIC_URL = re.compile(
    r"myworkdayjobs\.com/|greenhouse\.io/|gh_jid=|lever\.co/|ashbyhq\.com/|successfactors"
    r"|jobvite\.com/|smartrecruiters\.com/|icims\.com/|taleo\.net/", re.I)


def dedup_key(job):
    url = (job.get("source_url") or "").strip()
    if not url:
        return None
    if _SPECIFIC_URL.search(url):
        return "url|" + url
    return f"urlrole|{url}|{(job.get('role') or '').strip().lower()}"


def merge_group(rows):
    rows = sorted(rows, key=lambda j: int(j["id"]))
    keep = dict(rows[0])
    keep["last_seen"] = max(r.get("last_seen", "") for r in rows)
    if any(r.get("status", "active") == "active" for r in rows):
        keep["status"] = "active"
    suppressed = [r for r in rows if r.get("salary_qa_suppressed_original")]
    if suppressed and keep.get("max", 0) > 0:
        src = suppressed[-1]
        keep["salary_qa_suppressed_original"] = {"min": keep["min"], "max": keep["max"]}
        keep["min"] = 0
        keep["max"] = 0
        keep["salary_qa_reviewed"] = src.get("salary_qa_reviewed")
        keep["salary_qa_note"] = "dedup merge: another copy of this posting was QA-suppressed"
        keep.pop("salary_qa_corrected", None)
        keep.pop("salary_qa_original", None)
    dropped = [{**r, "duplicate_of": keep["id"]} for r in rows[1:]]
    return keep, dropped


def main():
    apply = "--apply" in sys.argv
    data = json.loads(JOBS.read_text())
    jobs = data["jobs"]
    groups = defaultdict(list)
    order = []
    for j in jobs:
        k = dedup_key(j) or f"id|{j['id']}"
        if k not in groups:
            order.append(k)
        groups[k].append(j)

    kept, dropped = [], []
    for k in order:
        if len(groups[k]) == 1:
            kept.append(groups[k][0])
            continue
        keep, drop = merge_group(groups[k])
        kept.append(keep)
        dropped.extend(drop)

    kept.sort(key=lambda j: int(j["id"]))
    before_active = sum(1 for j in jobs if j.get("status", "active") == "active")
    after_active = sum(1 for j in kept if j.get("status", "active") == "active")
    newly_suppressed = sum(1 for j in kept if j.get("salary_qa_note", "").startswith("dedup merge"))
    print(f"rows {len(jobs)} -> {len(kept)} (moved out {len(dropped)})")
    print(f"active {before_active} -> {after_active}")
    print(f"kept rows newly suppressed via group: {newly_suppressed}")
    salaried = [j for j in kept if j.get("status") == "active" and j.get("min", 0) > 0]
    top = sorted(salaried, key=lambda j: -(j["min"] + j["max"]))[:5]
    for j in top:
        print(f"  top: {j['id']} {j['role'][:45]} @ {j['company'][:25]} {j['min']}-{j['max']}")

    if not apply:
        print("dry run — nothing written (pass --apply)")
        return
    prev = json.loads(DUPS.read_text()) if DUPS.exists() else []
    DUPS.write_text(json.dumps(prev + dropped, ensure_ascii=False, separators=(",", ":")) + "\n")
    data["jobs"] = kept
    tmp = JOBS.with_suffix(".json.tmp")
    tmp.write_text(json.dumps(data, ensure_ascii=False, separators=(",", ":")) + "\n")
    json.loads(tmp.read_text())  # validate before swap
    tmp.replace(JOBS)
    print(f"written: {JOBS} and {DUPS}")


if __name__ == "__main__":
    main()

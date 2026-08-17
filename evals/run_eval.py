"""Score the committed classifier artifact against a labelled test set.

Run before promoting a prompt change: it grades the artifact in config/, not the
live model, so it is deterministic, free, and works without an API key.
"""
import collections
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

TESTSET = Path("evals/testset.jsonl")
ARTIFACT = Path("config/category_taxonomy.json")
THRESHOLD = 0.85


def main() -> int:
    artifact = json.loads(ARTIFACT.read_text())
    taxonomy = {c["canonical"] for c in artifact["categories"]}
    mapping = {m["raw"]: m for m in artifact["mappings"]}
    cases = [json.loads(line) for line in TESTSET.read_text().splitlines() if line.strip()]

    by_kind = collections.defaultdict(lambda: [0, 0])
    failures = []
    unmapped = 0

    for case in cases:
        got = mapping.get(case["raw"])
        by_kind[case["kind"]][1] += 1
        if got is None:
            unmapped += 1
            failures.append((case["raw"], case["expected"], "<not in artifact>"))
            continue
        if got["canonical"] == case["expected"]:
            by_kind[case["kind"]][0] += 1
        else:
            failures.append((case["raw"], case["expected"], got["canonical"]))

    correct = sum(v[0] for v in by_kind.values())
    total = len(cases)
    accuracy = correct / total if total else 0.0

    invalid = [m["canonical"] for m in artifact["mappings"] if m["canonical"] not in taxonomy]
    coverage = 1.0 - unmapped / total if total else 0.0

    print(f"\nclassifier eval  ({ARTIFACT})")
    print("-" * 60)
    print(f"accuracy           {accuracy:.1%}  ({correct}/{total})")
    print(f"format compliance  {1.0 - len(invalid) / max(len(artifact['mappings']), 1):.1%}  "
          f"({len(invalid)} mappings outside the taxonomy)")
    print(f"testset coverage   {coverage:.1%}  ({unmapped} test values absent from the artifact)")
    print(f"taxonomy size      {len(taxonomy)} categories, {len(artifact['mappings'])} raw values mapped")
    print("\nby case kind")
    for kind, (ok, n) in sorted(by_kind.items()):
        print(f"  {kind:<14} {ok}/{n}  {ok / n:.0%}")

    if failures:
        print("\nfailures")
        for raw, expected, got in failures:
            print(f"  {raw[:46]:<48} expected {expected:<20} got {got}")

    print("-" * 60)
    passed = accuracy >= THRESHOLD and not invalid
    print(f"{'PASS' if passed else 'FAIL'}  (threshold {THRESHOLD:.0%} accuracy, 0 invalid categories)\n")
    return 0 if passed else 1


if __name__ == "__main__":
    sys.exit(main())

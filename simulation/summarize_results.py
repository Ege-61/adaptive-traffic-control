"""
results/*/ozet.json dosyalarini tek tabloda toplar: results/ozet.csv
Ayrica her senaryo icin fixed ve adaptive ortalamalarini ekrana yazar.

Calistirma (simulation klasorunde):  python summarize_results.py
"""
import csv
import json
from collections import defaultdict
from pathlib import Path

RESULTS = Path(__file__).resolve().parent / "results"
FIELDS = ["run_id", "scenario", "control", "seed", "vehicles", "arrived",
          "avg_travel_time", "avg_waiting_time", "avg_time_loss", "plan_changes"]
METRICS = ["avg_travel_time", "avg_waiting_time", "avg_time_loss"]


def main():
    rows = [json.loads(p.read_text(encoding="utf-8"))
            for p in sorted(RESULTS.glob("*/ozet.json"))]
    if not rows:
        print("results klasorunde ozet.json bulunamadi")
        return
    with open(RESULTS / "ozet.csv", "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=FIELDS, extrasaction="ignore")
        writer.writeheader()
        writer.writerows(rows)

    groups = defaultdict(list)
    for r in rows:
        groups[(r["scenario"], r["control"])].append(r)
    print(f"{'senaryo':8s} {'kontrol':9s} {'kosu':>4s} " + " ".join(f"{m:>17s}" for m in METRICS))
    for (scenario, control), items in sorted(groups.items()):
        means = [sum(r[m] for r in items) / len(items) for m in METRICS]
        print(f"{scenario:8s} {control:9s} {len(items):4d} " + " ".join(f"{v:17.2f}" for v in means))
    print(f"\n{len(rows)} kosu -> {RESULTS / 'ozet.csv'}")


if __name__ == "__main__":
    main()

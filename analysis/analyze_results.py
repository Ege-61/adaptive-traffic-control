"""
Deney sonuclarinin analizi: tablolar ve grafikler.

simulation/results altindaki 18 kosunun ham ciktilarindan dokumanin istedigi
metrikleri hesaplar, sabit (fixed) ve adaptif (adaptive) kontrolu karsilastirir.

Girdi (simulation/results):
    <run_id>/tripinfo.xml   arac basina yolculuk (seyahat, bekleme, durus, hiz)
    <run_id>/plans.csv      plan degisiklikleri ve uctan uca gecikme
    raw.csv                 ClickHouse raw tablosu (kuyruk, veri akisi)
    metrics.csv             ClickHouse metrics tablosu (istege bagli, Spark hizi)

raw.csv ve metrics.csv ClickHouse'tan "SELECT * ... FORMAT CSVWithNames" ile alinir.

Cikti (analysis/output): sonuc-tablolari.md, *.csv ve *.png

Calistirma (ana klasorde):
    pip install -r analysis/requirements.txt
    python analysis/analyze_results.py
"""
import argparse
import sys
import xml.etree.ElementTree as ET
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import pandas as pd

ROOT = Path(__file__).resolve().parent.parent
SCENARIOS = {"normal": "Normal", "surge": "Ani talep artışı", "side": "Yan yoldan katılım"}
CONTROLS = {"fixed": "Sabit", "adaptive": "Adaptif"}
JUNCTIONS = ["J1", "J2", "J3"]
SIM_SECONDS = 1800          # kosu suresi (simulasyon saniyesi)
DEMAND_WINDOW = (600, 1200)  # surge ve side senaryolarinda ek talebin araligi
GAP_SECONDS = 1.0           # bundan uzun bosluk veri akisinda kesinti sayilir

# sutun: (baslik, birim, ondalik, yuksek olan mi iyi)
METRICS = {
    "travel_time": ("Seyahat süresi", "sn", 1, False),
    "waiting_time": ("Bekleme süresi", "sn", 1, False),
    "queue": ("Kuyruk uzunluğu", "araç", 1, False),
    "stops": ("Duruş sayısı", "duruş/araç", 2, False),
    "speed": ("Ortalama hız", "km/sa", 1, True),
    "throughput": ("Throughput", "araç/sa", 0, True),
}

COLORS = {"fixed": "#257de0", "adaptive": "#f47230"}
GOOD, BAD = "#257de0", "#ec4647"
INK, INK2, GRID, AXIS = "#191919", "#666666", "#e7e7e7", "#c2c2c2"


# ---------------------------------------------------------------- okuma

def read_table(path):
    """ClickHouse CSV'sini okur (PowerShell'in ekledigi BOM olsa da olur)."""
    return pd.read_csv(path, encoding="utf-8-sig")


def last_session(df, time_column):
    """Ayni run_id birden fazla kosulduysa yalnizca son kosuyu birakir.

    results/<run_id> klasorunde de son kosunun dosyalari durur. Arada 60
    saniyeden uzun bosluk varsa yeni kosu baslamis demektir.
    """
    parts = []
    for _, g in df.groupby("run_id"):
        g = g.sort_values(time_column, kind="stable")
        session = (g[time_column].diff().dt.total_seconds() > 60).cumsum()
        parts.append(g[session == session.max()])
    return pd.concat(parts, ignore_index=True)


def trip_metrics(path):
    """Kosu sonunda yolda kalan araclar da ortalamaya girer (ozet.json ile ayni)."""
    trips = [t.attrib for t in ET.parse(path).getroot().iter("tripinfo")]
    n = len(trips)

    def total(name):
        return sum(float(t[name]) for t in trips)

    arrived = sum(float(t["arrival"]) >= 0 for t in trips)
    return {
        "vehicles": n,
        "arrived": arrived,
        "travel_time": total("duration") / n,
        "waiting_time": total("waitingTime") / n,
        "stops": total("waitingCount") / n,
        # toplam yol / toplam sure
        "speed": total("routeLength") / total("duration") * 3.6,
        "throughput": arrived * 3600 / SIM_SECONDS,
    }


def load(results):
    raw_path = results / "raw.csv"
    run_dirs = sorted(p.parent for p in results.glob("*/tripinfo.xml"))
    if not raw_path.exists() or not run_dirs:
        sys.exit(f"HATA: {results} icinde raw.csv veya tripinfo.xml yok.\n"
                 "Bu buyuk dosyalar repoda tutulmaz: once 18 kosuyu calistirin, "
                 "sonra ClickHouse raw tablosunu disa aktarin.")

    raw = read_table(raw_path)
    raw["produced_at"] = pd.to_datetime(raw["produced_at"])
    raw = last_session(raw, "produced_at")

    runs, plans = [], []
    for d in run_dirs:
        scenario, control, seed = d.name.split("_")
        base = {"run_id": d.name, "scenario": scenario, "control": control, "seed": int(seed[1:])}
        g = raw[raw.run_id == d.name]
        if g.empty:
            sys.exit(f"HATA: raw.csv icinde {d.name} kosusu yok")
        # J1, J2, J3'te duran arac toplaminin zaman ortalamasi
        by_junction = g.groupby("junction_id").queue_length.mean()
        runs.append({**base, **trip_metrics(d / "tripinfo.xml"), "queue": by_junction.sum(),
                     **{f"queue_{j}": by_junction[j] for j in JUNCTIONS}})
        p = pd.read_csv(d / "plans.csv")
        for key, value in base.items():
            p[key] = value
        if len(p):
            plans.append(p)
    plans = pd.concat(plans, ignore_index=True)
    return pd.DataFrame(runs), raw, plans


# ---------------------------------------------------------------- hesap

def improvement(fixed, adaptive, higher_is_better):
    """Yuzde iyilesme: arti deger adaptif kontrolun daha iyi oldugunu gosterir."""
    change = (adaptive - fixed) / fixed * 100
    return change if higher_is_better else -change


def compare(runs):
    rows = []
    for scenario in SCENARIOS:
        part = runs[runs.scenario == scenario].set_index("seed")
        fixed, adaptive = part[part.control == "fixed"], part[part.control == "adaptive"]
        for m, (_, _, _, higher) in METRICS.items():
            diff = improvement(fixed[m], adaptive[m], higher)
            rows.append({
                "scenario": scenario, "metric": m,
                "fixed_mean": fixed[m].mean(), "fixed_std": fixed[m].std(),
                "adaptive_mean": adaptive[m].mean(), "adaptive_std": adaptive[m].std(),
                "improvement_pct": improvement(fixed[m].mean(), adaptive[m].mean(), higher),
                "seeds_better": int((diff > 1e-9).sum()),
                "seeds_same": int((diff.abs() <= 1e-9).sum()),
                "seeds_worse": int((diff < -1e-9).sum()),
            })
    return pd.DataFrame(rows)


def stream_health(raw):
    """Her kosu icin kayit hizi, eksik kayit ve en uzun bosluk."""
    expected = SIM_SECONDS * len(JUNCTIONS)
    rows = []
    for run_id, g in raw.groupby("run_id"):
        steps = g.groupby("sim_time").produced_at.min().sort_index()
        gaps = steps.diff().dt.total_seconds().dropna()
        seconds = (g.produced_at.max() - g.produced_at.min()).total_seconds()
        unique = len(g.drop_duplicates(["junction_id", "sim_time"]))
        rows.append({"run_id": run_id, "start": g.produced_at.min(),
                     "records": len(g), "expected": expected,
                     "missing": expected - unique, "duplicate": len(g) - unique,
                     "seconds": seconds, "records_per_s": len(g) / seconds,
                     "max_gap_ms": gaps.max() * 1000,
                     "interruptions": int((gaps > GAP_SECONDS).sum())})
    return pd.DataFrame(rows)


def spark_rate(path, raw):
    """metrics.csv varsa Spark'in pencerelere kattigi kayitlari sayar.

    Pencere kayit sayisini tasimaz; her kavsak saniyede bir kayit gonderdigi
    icin sayi, pencerenin ilk ve son sim_time degerinden bulunur.
    """
    if not path.exists():
        return None
    m = read_table(path)
    m["last_produced_at"] = pd.to_datetime(m["last_produced_at"])
    m = last_session(m, "last_produced_at")
    m["records"] = m.window_end - m.window_start + 1
    rows = []
    for run_id, g in raw.groupby("run_id"):
        w = m[m.run_id == run_id]
        seconds = (g.produced_at.max() - g.produced_at.min()).total_seconds()
        # kosunun sonunda, son pencereden sonra kalan kayitlar
        tail = (g.sim_time > g.junction_id.map(w.groupby("junction_id").window_end.max())).sum()
        rows.append({"run_id": run_id, "windows": len(w), "spark_records": w.records.sum(),
                     "missing_records": len(g) - w.records.sum(), "missing_at_end": tail,
                     "coverage_pct": w.records.sum() / len(g) * 100,
                     "spark_records_per_s": w.records.sum() / seconds})
    return pd.DataFrame(rows)


# ---------------------------------------------------------------- tablolar

def tr(value, digits=1, sign=False):
    """Sayiyi Turkce ondalik virgulle yazar."""
    text = f"{value:{'+' if sign else ''}.{digits}f}"
    if float(text) == 0:
        text = f"{0:.{digits}f}"
    return text.replace(".", ",").replace("-", "−")


def pct(value):
    """Isaretli yuzde: +%12,6 / −%1,0"""
    text = tr(value, 1, sign=True)
    return f"{text[0]}%{text[1:]}" if text[0] in "+−" else f"%{text}"


def md_table(header, rows):
    lines = ["| " + " | ".join(header) + " |",
             "|" + "|".join(["---"] + ["---:"] * (len(header) - 1)) + "|"]
    return "\n".join(lines + ["| " + " | ".join(map(str, r)) + " |" for r in rows])


def write_tables(out, runs, comparison, stream, spark, plans):
    text = ["# Deney sonuçları", "",
            "3 senaryo × 2 kontrol × 3 seed = 18 koşu, her koşu 1800 simülasyon saniyesi. "
            "Değerler 3 seed'in ortalaması ± standart sapmasıdır.", "",
            "**İyileşme** sütununda artı değer adaptif kontrolün daha iyi, eksi değer daha kötü "
            "olduğunu gösterir. **Seed** sütunu adaptifin kaç seed'de daha iyi / aynı / daha kötü "
            "olduğudur.", "", "## 1. Trafik metrikleri"]
    for scenario, title in SCENARIOS.items():
        rows = []
        for r in comparison[comparison.scenario == scenario].itertuples():
            name, unit, digits, _ = METRICS[r.metric]
            rows.append([f"{name} ({unit})",
                         f"{tr(r.fixed_mean, digits)} ± {tr(r.fixed_std, digits)}",
                         f"{tr(r.adaptive_mean, digits)} ± {tr(r.adaptive_std, digits)}",
                         pct(r.improvement_pct),
                         f"{r.seeds_better} / {r.seeds_same} / {r.seeds_worse}"])
        text += ["", f"### {title}", "",
                 md_table(["Metrik", "Sabit", "Adaptif", "İyileşme", "Seed"], rows)]

    rows = []
    for scenario, title in SCENARIOS.items():
        part = runs[runs.scenario == scenario].groupby("control")
        for j in JUNCTIONS:
            mean = part[f"queue_{j}"].mean()
            rows.append([f"{title}, {j}", tr(mean["fixed"], 2), tr(mean["adaptive"], 2)])
    text += ["", "### Kavşak başına ortalama kuyruk (araç)", "",
             md_table(["Senaryo ve kavşak", "Sabit", "Adaptif"], rows)]

    text += ["", "**Tanımlar**", "",
             "- Seyahat süresi, bekleme süresi, duruş sayısı: araç başına ortalama. Koşu bittiğinde "
             "yolda olan araçlar da dahildir.",
             "- Kuyruk uzunluğu: J1, J2 ve J3 yaklaşım şeritlerinde duran araçların toplamı, "
             "koşu boyunca ortalaması.",
             "- Ortalama hız: araçların aldığı toplam yol / toplam seyahat süresi.",
             "- Throughput: koşu bitmeden varışına ulaşan araç sayısı, saatlik değere çevrilmiş."]

    lat = plans.latency_ms
    text += ["", "## 2. Sistem metrikleri", "",
             "### Uçtan uca gecikme", "",
             "Penceredeki son kaydın üretilmesinden planın SUMO'da uygulanmasına kadar geçen "
             "gerçek süre.", "",
             md_table(["Ölçü", "Değer"], [
                 ["Plan değişikliği sayısı", len(lat)],
                 ["Ortalama", tr(lat.mean() / 1000, 2) + " sn"],
                 ["Medyan", tr(lat.median() / 1000, 2) + " sn"],
                 ["En düşük", tr(lat.min() / 1000, 2) + " sn"],
                 ["En yüksek", tr(lat.max() / 1000, 2) + " sn"]]),
             "", "### Kayıt hızı ve akışın sürekliliği (18 koşu)", "",
             "SUMO'nun Kafka'ya gönderdiği ve ClickHouse'a ulaşan `traffic.raw` kayıtları.", "",
             md_table(["Ölçü", "Değer"], [
                 ["Beklenen kayıt", stream.expected.sum()],
                 ["ClickHouse'a ulaşan kayıt", stream.records.sum()],
                 ["Eksik / tekrar eden kayıt",
                  f"{stream.missing.sum()} / {stream.duplicate.sum()}"],
                 ["Ortalama kayıt hızı", tr(stream.records_per_s.mean(), 1) + " kayıt/sn"],
                 ["Ardışık iki adım arasındaki en uzun boşluk",
                  tr(stream.max_gap_ms.max(), 0) + " ms"],
                 [f"{tr(GAP_SECONDS, 0)} saniyeden uzun kesinti", stream.interruptions.sum()]])]
    if spark is not None:
        text += ["", "### Spark'ın işlediği kayıtlar", "",
                 "`traffic.metrics` pencerelerinin kapsadığı kayıtlardan hesaplanmıştır.", "",
                 md_table(["Ölçü", "Değer"], [
                     ["Pencere sayısı", spark.windows.sum()],
                     ["Pencerelere giren kayıt", f"{spark.spark_records.sum():.0f}"],
                     ["Gönderilen kayıtlara oranı",
                      "%" + tr(spark.spark_records.sum() / stream.records.sum() * 100, 1)],
                     ["Ortalama işlenen kayıt hızı",
                      tr(spark.spark_records_per_s.mean(), 1) + " kayıt/sn"]]),
                 "", "Hız, SUMO'nun kayıt gönderme hızıyla sınırlıdır; Spark'ın en yüksek "
                 "kapasitesi değildir."]
        last_run = stream.sort_values("start").run_id.iloc[-1]
        for r in spark[spark.missing_records > 0].itertuples():
            note = f"`{r.run_id}` koşusunda {r.missing_records:.0f} kayıt pencerelere girmemiştir."
            if r.run_id == last_run and r.missing_records == r.missing_at_end:
                note += (" Bunlar son koşunun son penceresidir: Spark bir pencereyi ancak ondan "
                         "sonra yeni veri gelince kapatır, bu koşudan sonra veri gelmemiştir.")
            text += ["", note]

    rows = [[r.run_id, tr(r.sim_time, 0), r.junction_id, r.plan_id, tr(r.latency_ms / 1000, 2)]
            for r in plans.itertuples()]
    text += ["", "## 3. Plan değişiklikleri", "",
             md_table(["Koşu", "Simülasyon sn", "Kavşak", "Yeni plan", "Gecikme (sn)"], rows), ""]
    (out / "sonuc-tablolari.md").write_text("\n".join(text), encoding="utf-8")

    save = {"kosu-metrikleri.csv": runs, "karsilastirma.csv": comparison, 
            "veri-akisi.csv": stream.drop(columns="start")}
    if spark is not None:
        save["spark-hizi.csv"] = spark
    for name, df in save.items():
        df.round(3).to_csv(out / name, index=False)


# ---------------------------------------------------------------- grafikler

def style():
    plt.rcParams.update({
        "font.family": "sans-serif", "font.sans-serif": ["Segoe UI", "Arial", "DejaVu Sans"],
        "font.size": 10, "text.color": INK, "axes.labelcolor": INK2, "axes.edgecolor": AXIS,
        "xtick.color": INK2, "ytick.color": INK2, "axes.titlesize": 11, "axes.titleweight": "bold",
        "axes.titlelocation": "left", "axes.spines.top": False, "axes.spines.right": False,
        "axes.spines.left": False, "axes.grid": True, "axes.grid.axis": "y", "grid.color": GRID,
        "grid.linewidth": 0.8, "axes.axisbelow": True, "xtick.major.size": 0,
        "ytick.major.size": 0, "savefig.dpi": 200, "figure.facecolor": "white",
    })


def comma_axis(axis):
    axis.set_major_formatter(lambda v, _: f"{v:g}".replace(".", ",").replace("-", "−"))


def plot_metrics(out, runs, comparison):
    fig, axes = plt.subplots(2, 3, figsize=(11, 6.6))
    for ax, (m, (name, unit, digits, higher)) in zip(axes.flat, METRICS.items()):
        for i, scenario in enumerate(SCENARIOS):
            row = comparison[(comparison.scenario == scenario) & (comparison.metric == m)].iloc[0]
            for k, control in enumerate(CONTROLS):
                x = i + (k - 0.5) * 0.36
                seeds = runs[(runs.scenario == scenario) & (runs.control == control)][m]
                ax.bar(x, row[f"{control}_mean"], 0.33, color=COLORS[control],
                       label=f"{CONTROLS[control]} kontrol" if i == 0 else None)
                ax.scatter([x] * len(seeds), seeds, s=15, color=INK, edgecolor="white",
                           linewidth=0.8, zorder=3,
                           label="Tek koşu (seed)" if i == 0 and k == 1 else None)
                top = max(seeds.max(), row[f"{control}_mean"])
                ax.annotate(tr(row[f"{control}_mean"], digits), (x, top), xytext=(0, 5),
                            textcoords="offset points", ha="center", fontsize=8.5)
        ax.set_title(f"{name} ({unit})", pad=20)
        ax.text(0, 1.03, "yüksek olan iyi" if higher else "düşük olan iyi",
                transform=ax.transAxes, fontsize=8.5, color=INK2)
        ax.set_xticks(range(3), ["Normal", "Ani talep\nartışı", "Yan yoldan\nkatılım"])
        ax.margins(y=0.14)
        ax.set_ylim(bottom=0)
        comma_axis(ax.yaxis)
    handles, labels = axes[0, 0].get_legend_handles_labels()
    order = [labels.index(t) for t in ("Sabit kontrol", "Adaptif kontrol", "Tek koşu (seed)")]
    fig.legend([handles[i] for i in order], [labels[i] for i in order], loc="upper left",
               ncol=3, frameon=False, bbox_to_anchor=(0.01, 0.955))
    fig.suptitle("Sabit ve adaptif kontrol: trafik metrikleri, 3 seed ortalaması",
                 x=0.018, ha="left", fontweight="bold", fontsize=13)
    fig.tight_layout(rect=(0, 0, 1, 0.92), h_pad=2)
    fig.savefig(out / "trafik-metrikleri.png")
    plt.close(fig)


def plot_improvement(out, comparison):
    fig, axes = plt.subplots(1, 3, figsize=(11, 3.9), sharex=True, sharey=True)
    limit = comparison.improvement_pct.abs().max() * 1.35
    for ax, (scenario, title) in zip(axes, SCENARIOS.items()):
        values = comparison[comparison.scenario == scenario].set_index("metric").improvement_pct
        for y, m in enumerate(METRICS):
            v = values[m]
            ax.barh(y, v, 0.5, color=GOOD if v >= 0 else BAD)
            ax.annotate(pct(v), (v, y), xytext=(4 if v >= 0 else -4, 0),
                        textcoords="offset points", va="center",
                        ha="left" if v >= 0 else "right", fontsize=9)
        ax.axvline(0, color=INK2, linewidth=1)
        ax.set_yticks(range(len(METRICS)), [v[0] for v in METRICS.values()])
        ax.set_title(title)
        ax.grid(axis="y", visible=False)
        ax.grid(axis="x", visible=True)
        ax.set_xlim(-limit, limit)
        ax.set_xlabel("← adaptif kötü   (%)   adaptif iyi →")
        ax.spines["bottom"].set_visible(False)
        comma_axis(ax.xaxis)
    axes[0].invert_yaxis()
    fig.suptitle("Adaptif kontrolün sabit kontrole göre iyileşmesi", x=0.018, ha="left",
                 fontweight="bold", fontsize=13)
    fig.tight_layout(rect=(0, 0, 1, 0.98))
    fig.savefig(out / "yuzde-iyilesme.png")
    plt.close(fig)


def plot_queue(out, raw, plans):
    """J2 kuyrugunun zamanla degisimi (60 sn hareketli ortalama, 3 seed ortalamasi)."""
    fig, axes = plt.subplots(3, 1, figsize=(10, 8.6), sharex=True, sharey=True)
    j2 = raw[raw.junction_id == "J2"]
    for ax, (scenario, title) in zip(axes, SCENARIOS.items()):
        if scenario != "normal":
            ax.axvspan(*DEMAND_WINDOW, color="#f1f1f1", linewidth=0, zorder=0)
            ax.text(DEMAND_WINDOW[0] + 8, 0.95, "ek talep", transform=ax.get_xaxis_transform(),
                    fontsize=8.5, color=INK2, va="top")
        for control, label in CONTROLS.items():
            g = j2[j2.run_id.str.startswith(f"{scenario}_{control}_")]
            mean = g.groupby("sim_time").queue_length.mean().rolling(60, min_periods=1).mean()
            ax.plot(mean.index, mean, color=COLORS[control], linewidth=2,
                    label=f"{label} kontrol")
        times = plans[(plans.scenario == scenario) & (plans.junction_id == "J2")].sim_time
        ax.scatter(times, [0] * len(times), marker="^", s=55, color=INK, edgecolor="white",
                   linewidth=1, zorder=4, clip_on=False, label="J2'de plan değişikliği (3 seed'in hepsi)")
        ax.set_title(title)
        ax.set_ylabel("Kuyruk (araç)")
    axes[0].set_xlim(0, SIM_SECONDS)
    axes[0].set_ylim(bottom=0)
    axes[-1].set_xlabel("Simülasyon zamanı (sn)")
    handles, labels = axes[0].get_legend_handles_labels()
    fig.legend(handles, labels, loc="upper left", ncol=3, frameon=False,
               bbox_to_anchor=(0.01, 0.965))
    fig.suptitle("J2 kavşağında kuyruk uzunluğu (3 seed ortalaması, 60 sn hareketli ortalama)", x=0.018, ha="left",
                 fontweight="bold", fontsize=13)
    fig.tight_layout(rect=(0, 0, 1, 0.94))
    fig.savefig(out / "j2-kuyruk-zaman.png")
    plt.close(fig)


def plot_latency(out, plans):
    fig, ax = plt.subplots(figsize=(8, 3.9))
    seconds = plans.latency_ms / 1000
    ax.bar(range(len(plans)), seconds, 0.5, color=COLORS["fixed"])
    ax.axhline(seconds.mean(), color=INK2, linewidth=1.5, linestyle=(0, (6, 4)))
    ax.text(len(plans) - 0.5, seconds.max() * 1.05, f"Kesikli çizgi: ortalama {tr(seconds.mean(), 2)} sn",
            ha="right", va="bottom", color=INK, fontsize=9)
    names = {"normal": "Normal", "surge": "Ani talep", "side": "Yan yol"}
    ax.set_xticks(range(len(plans)),
                  [f"{names[p.scenario]} s{p.seed}, {p.junction_id}" for p in plans.itertuples()],
                  rotation=45, ha="right", fontsize=8.5)
    ax.set_ylim(0, seconds.max() * 1.18)
    ax.set_ylabel("Gecikme (sn)")
    ax.set_title("Uçtan uca gecikme: her plan değişikliği", fontsize=13, pad=12)
    comma_axis(ax.yaxis)
    fig.tight_layout()
    fig.savefig(out / "gecikme.png")
    plt.close(fig)


def main():
    p = argparse.ArgumentParser(description="Deney sonuclarindan tablo ve grafik uretir")
    p.add_argument("--results", type=Path, default=ROOT / "simulation" / "results")
    p.add_argument("--out", type=Path, default=ROOT / "analysis" / "output")
    args = p.parse_args()
    args.out.mkdir(parents=True, exist_ok=True)

    runs, raw, plans = load(args.results)
    order = {s: i for i, s in enumerate(SCENARIOS)}
    plans = plans.sort_values(["scenario", "seed", "sim_time"],
                              key=lambda c: c.map(order) if c.name == "scenario" else c,
                              ignore_index=True)
    comparison = compare(runs)
    stream = stream_health(raw)
    spark = spark_rate(args.results / "metrics.csv", raw)

    write_tables(args.out, runs, comparison, stream, spark, plans)
    style()
    plot_metrics(args.out, runs, comparison)
    plot_improvement(args.out, comparison)
    plot_queue(args.out, raw, plans)
    plot_latency(args.out, plans)
    if spark is None:
        print("Not: metrics.csv yok, Spark'in isledigi kayit hizi hesaplanmadi.")
    print(f"{len(runs)} kosu islendi -> {args.out}")


if __name__ == "__main__":
    main()

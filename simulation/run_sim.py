"""
SUMO deney kosusu.

SUMO'yu TraCI ile calistirir, her simulasyon saniyesinde J1, J2, J3 icin
olcumleri traffic.raw topic'ine gonderir. Uyarlanabilir (adaptive) modda
traffic.control topic'inden gelen plan kararlarini TraCI ile uygular ve
traffic.applied mesajini gonderir. Sabit zamanli (fixed) modda hep P_NORMAL
calisir, kararlar dinlenmez.

Ornekler (simulation klasorunde):
    python run_sim.py --scenario normal --control fixed --seed 1
    python run_sim.py --scenario surge --control adaptive --seed 2 --gui
    python run_sim.py --scenario side --control fixed --seed 1 --no-kafka

Sonuclar: results/<run_id>/ (tripinfo.xml, summary.xml, plans.csv, ozet.json)
"""
import argparse
import csv
import json
import os
import sys
import time
import xml.etree.ElementTree as ET
from pathlib import Path

import sumolib
import traci

from sim_metrics import JunctionMeter
from sim_plans import PlanController

HERE = Path(__file__).resolve().parent
SCENARIOS = ("normal", "surge", "side")
CONTROLS = ("fixed", "adaptive")


def read_env_file(path):
    """Proje kokundeki .env dosyasini okur (varsa). Ortam degiskenleri onceliklidir."""
    values = {}
    if path.exists():
        for line in path.read_text(encoding="utf-8").splitlines():
            line = line.strip()
            if line and not line.startswith("#") and "=" in line:
                key, value = line.split("=", 1)
                values[key.strip()] = value.strip()
    return values


ENV_FILE = read_env_file(HERE.parent / ".env")


def env(name, default):
    return os.getenv(name) or ENV_FILE.get(name) or default


def now_ms():
    return int(time.time() * 1000)


def parse_args():
    p = argparse.ArgumentParser(description="SUMO deney kosusu")
    p.add_argument("--scenario", choices=SCENARIOS, required=True)
    p.add_argument("--control", choices=CONTROLS, required=True)
    p.add_argument("--seed", type=int, default=1)
    p.add_argument("--end", type=int, default=1800, help="simulasyon suresi (sn)")
    p.add_argument("--speed", type=float, default=float(env("SIM_SPEED", "5")),
                   help="1 sn gercek zamanda kac simulasyon saniyesi calissin (0 = beklemeden)")
    p.add_argument("--gui", action="store_true", help="sumo-gui ile ac")
    p.add_argument("--no-kafka", action="store_true", help="Kafka olmadan sadece SUMO'yu dene")
    args = p.parse_args()
    if args.no_kafka and args.control == "adaptive":
        p.error("adaptive mod Kafka ve karar servisi olmadan calismaz")
    return args


class KafkaLink:
    """traffic.raw / traffic.applied gonderir, traffic.control dinler."""

    def __init__(self, run_id, listen_control):
        from kafka import KafkaConsumer, KafkaProducer

        bootstrap = env("KAFKA_BOOTSTRAP", f"localhost:{env('KAFKA_HOST_PORT', '29092')}")
        self.run_id = run_id
        self.topic_raw = env("TOPIC_RAW", "traffic.raw")
        self.topic_applied = env("TOPIC_APPLIED", "traffic.applied")
        self.producer = KafkaProducer(
            bootstrap_servers=bootstrap,
            key_serializer=lambda k: k.encode("utf-8"),
            value_serializer=lambda v: json.dumps(v).encode("utf-8"),
            linger_ms=5,
        )
        self.consumer = None
        if listen_control:
            self.consumer = KafkaConsumer(
                env("TOPIC_CONTROL", "traffic.control"),
                bootstrap_servers=bootstrap,
                group_id=None,
                auto_offset_reset="latest",
                value_deserializer=lambda v: json.loads(v.decode("utf-8")),
            )
            self.consumer.poll(timeout_ms=2000)  # baslangic konumunu al
        print(f"[kafka] baglandi: {bootstrap}", flush=True)

    def send_raw(self, junction_id, message):
        self.producer.send(self.topic_raw, key=junction_id, value=message)

    def send_applied(self, message):
        self.producer.send(self.topic_applied, key=message["junction_id"], value=message)

    def poll_control(self):
        if self.consumer is None:
            return []
        decisions = []
        for records in self.consumer.poll(timeout_ms=0).values():
            for record in records:
                if record.value.get("run_id") == self.run_id:
                    decisions.append(record.value)
        return decisions

    def close(self):
        self.producer.flush()
        self.producer.close()
        if self.consumer is not None:
            self.consumer.close()


def write_summary(out_dir, run_id, args, plan_changes):
    """tripinfo.xml'den kosu ozetini cikarir (ozet.json).

    Simulasyon bittiginde yolda kalan araclar da (write-unfinished) ortalamaya
    girer; boylece tikanan kosu, bitiremedigi araclari disarida birakarak
    iyi gorunmez.
    """
    durations, waits, losses = [], [], []
    arrived = 0
    for trip in ET.parse(out_dir / "tripinfo.xml").getroot().iter("tripinfo"):
        if float(trip.get("arrival")) >= 0:
            arrived += 1
        durations.append(float(trip.get("duration")))
        waits.append(float(trip.get("waitingTime")))
        losses.append(float(trip.get("timeLoss")))
    n = len(durations)
    summary = {
        "run_id": run_id,
        "scenario": args.scenario,
        "control": args.control,
        "seed": args.seed,
        "vehicles": n,
        "arrived": arrived,
        "avg_travel_time": round(sum(durations) / n, 2) if n else None,
        "avg_waiting_time": round(sum(waits) / n, 2) if n else None,
        "avg_time_loss": round(sum(losses) / n, 2) if n else None,
        "plan_changes": plan_changes,
    }
    (out_dir / "ozet.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
    return summary


def main():
    args = parse_args()
    run_id = f"{args.scenario}_{args.control}_s{args.seed}"
    out_dir = HERE / "results" / run_id
    out_dir.mkdir(parents=True, exist_ok=True)
    junctions = json.loads((HERE / "junctions.json").read_text(encoding="utf-8"))["junctions"]

    routes = f"scenarios/base.rou.xml,scenarios/{args.scenario}.rou.xml"
    binary = sumolib.checkBinary("sumo-gui" if args.gui else "sumo")
    traci.start([
        binary, "-c", str(HERE / "trabzon.sumocfg"),
        "--route-files", routes,
        "--seed", str(args.seed),
        "--end", str(args.end),
        "--tripinfo-output", str(out_dir / "tripinfo.xml"),
        "--tripinfo-output.write-unfinished",
        "--summary-output", str(out_dir / "summary.xml"),
    ] + (["--start", "--quit-on-end"] if args.gui else []))

    meters = {jid: JunctionMeter(jid, cfg) for jid, cfg in junctions.items()}
    plans = PlanController(junctions)
    kafka = None if args.no_kafka else KafkaLink(run_id, args.control == "adaptive")

    plan_log = open(out_dir / "plans.csv", "w", newline="", encoding="utf-8")
    plan_csv = csv.writer(plan_log)
    plan_csv.writerow(["sim_time", "junction_id", "plan_id", "latency_ms", "reason"])
    plan_changes = 0

    print(f"[sim] {run_id} basladi, sure={args.end}s, hiz=x{args.speed}", flush=True)
    start_real = time.time()
    try:
        while traci.simulation.getTime() < args.end:
            traci.simulationStep()
            sim_time = traci.simulation.getTime()

            # 1) Olcumleri traffic.raw'a gonder
            for jid, meter in meters.items():
                msg = {"run_id": run_id, "junction_id": jid, "sim_time": float(sim_time),
                       "produced_at": now_ms(), **meter.measure(),
                       "current_plan": plans.current[jid]}
                if kafka:
                    kafka.send_raw(jid, msg)

            # 2) Karar servisinden gelen planlari uygula (sadece adaptive)
            if kafka:
                for d in kafka.poll_control():
                    jid, plan_id = d["junction_id"], d["plan_id"]
                    if jid not in junctions or not plans.apply(jid, plan_id):
                        continue
                    applied_at = now_ms()
                    latency = applied_at - int(d["source_produced_at"])
                    kafka.send_applied({"run_id": run_id, "junction_id": jid, "plan_id": plan_id,
                                        "applied_at": applied_at,
                                        "source_produced_at": int(d["source_produced_at"]),
                                        "latency_ms": latency})
                    plan_csv.writerow([sim_time, jid, plan_id, latency, d.get("reason", "")])
                    plan_changes += 1
                    print(f"[plan] t={sim_time:.0f} {jid} -> {plan_id} ({latency} ms)", flush=True)

            if int(sim_time) % 100 == 0:
                print(f"[sim] t={sim_time:.0f} arac={traci.vehicle.getIDCount()} "
                      f"planlar={plans.current}", flush=True)

            # 3) Gercek zamana gore bekle (Spark pencereleri gercek saate gore acilir)
            if args.speed > 0:
                wait = start_real + sim_time / args.speed - time.time()
                if wait > 0:
                    time.sleep(wait)
    finally:
        traci.close()
        plan_log.close()
        if kafka:
            kafka.close()

    summary = write_summary(out_dir, run_id, args, plan_changes)
    print(f"[sim] bitti: {json.dumps(summary)}", flush=True)


if __name__ == "__main__":
    sys.exit(main())

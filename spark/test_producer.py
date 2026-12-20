"""
Sahte traffic.raw ureticisi (SUMO hazir olmadan Spark'i denemek icin).

Her saniye J1, J2, J3 icin birer mesaj gonderir. J1 zamanla yogunlasir
(LOW -> MEDIUM -> HIGH), J2 orta, J3 sakin kalir.

Calistirma (proje klasorunde):
    docker compose exec spark python3 /app/test_producer.py
    docker compose exec spark python3 /app/test_producer.py --seconds 60 --run-id test_adaptive_s1
    docker compose exec spark python3 /app/test_producer.py --with-control

--with-control: ClickHouse testi icin her 10 saniyede bir sahte traffic.control ve
traffic.applied mesaji da gonderir (gercekte bunlari karar servisi ve SUMO uretir).
"""
import argparse
import json
import os
import random
import time

from kafka import KafkaProducer


def build_message(run_id, junction_id, sim_time, base_queue, plan="P_NORMAL"):
    queue = max(0, int(random.gauss(base_queue, 1.5)))
    occupancy = min(1.0, round(queue / 15 + random.uniform(0, 0.05), 3))
    return {
        "run_id": run_id,
        "junction_id": junction_id,
        "sim_time": float(sim_time),
        "produced_at": int(time.time() * 1000),
        "queue_length": queue,
        "waiting_time": round(queue * random.uniform(8, 14), 1),
        "mean_speed": round(max(0.0, 13.9 - queue * 1.1 + random.uniform(-1, 1)), 2),
        "occupancy": occupancy,
        "vehicle_count": queue + random.randint(2, 8),
        "current_plan": plan,
    }


def send_fake_decision(producer, topic_control, topic_applied, run_id, source_produced_at, plan_id):
    decided_at = int(time.time() * 1000) + random.randint(200, 600)
    applied_at = decided_at + random.randint(100, 400)
    producer.send(topic_control, key="J1", value={
        "run_id": run_id, "junction_id": "J1", "plan_id": plan_id,
        "reason": "TEST sahte karar", "decided_at": decided_at,
        "source_produced_at": source_produced_at,
    })
    producer.send(topic_applied, key="J1", value={
        "run_id": run_id, "junction_id": "J1", "plan_id": plan_id,
        "applied_at": applied_at, "source_produced_at": source_produced_at,
        "latency_ms": applied_at - source_produced_at,
    })


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--seconds", type=int, default=60, help="kac simulasyon saniyesi gonderilsin")
    parser.add_argument("--run-id", default="test_adaptive_s1")
    parser.add_argument("--with-control", action="store_true",
                        help="sahte traffic.control ve traffic.applied mesajlari da gonder")
    parser.add_argument("--speed", type=float, default=1.0, help="1 = gercek zaman, 2 = iki kat hizli")
    args = parser.parse_args()

    bootstrap = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
    topic = os.getenv("TOPIC_RAW", "traffic.raw")
    topic_control = os.getenv("TOPIC_CONTROL", "traffic.control")
    topic_applied = os.getenv("TOPIC_APPLIED", "traffic.applied")
    producer = KafkaProducer(
        bootstrap_servers=bootstrap,
        key_serializer=lambda k: k.encode("utf-8"),
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )

    print(f"{topic} topic'ine {args.seconds} sn boyunca sahte veri gonderiliyor (run_id={args.run_id})")
    plans = {"J1": "P_NORMAL", "J2": "P_NORMAL", "J3": "P_NORMAL"}
    for sim_time in range(args.seconds):
        progress = sim_time / max(1, args.seconds - 1)
        bases = {"J1": 2 + 10 * progress, "J2": 5, "J3": 1}
        for junction_id, base in bases.items():
            msg = build_message(args.run_id, junction_id, sim_time, base, plans[junction_id])
            producer.send(topic, key=junction_id, value=msg)
        if args.with_control and sim_time % 10 == 9:
            # J1 icin planlar sirayla degisir; Grafana'daki plan zaman cizelgesi test edilebilsin
            plans["J1"] = "P_MAIN_HEAVY" if plans["J1"] == "P_NORMAL" else "P_NORMAL"
            send_fake_decision(producer, topic_control, topic_applied, args.run_id,
                               msg["produced_at"], plans["J1"])
        if sim_time % 10 == 0:
            print(f"  sim_time={sim_time} gonderildi, ornek: {json.dumps(msg)}", flush=True)
        producer.flush()
        time.sleep(1.0 / args.speed)

    producer.flush()
    producer.close()
    print("Bitti. Son pencere, watermark nedeniyle birkac saniye sonra yazilmayabilir; "
          "yeni veri geldikce kapanir.")


if __name__ == "__main__":
    main()

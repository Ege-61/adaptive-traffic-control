"""
Sahte traffic.raw ureticisi (SUMO hazir olmadan Spark'i denemek icin).

Her saniye J1, J2, J3 icin birer mesaj gonderir. J1 zamanla yogunlasir
(LOW -> MEDIUM -> HIGH), J2 orta, J3 sakin kalir.

Calistirma (proje klasorunde):
    docker compose exec spark python3 /app/test_producer.py
    docker compose exec spark python3 /app/test_producer.py --seconds 60 --run-id test_adaptive_s1
"""
import argparse
import json
import os
import random
import time

from kafka import KafkaProducer


def build_message(run_id, junction_id, sim_time, base_queue):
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
        "current_plan": "P_NORMAL",
    }


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--seconds", type=int, default=60, help="kac simulasyon saniyesi gonderilsin")
    parser.add_argument("--run-id", default="test_adaptive_s1")
    parser.add_argument("--speed", type=float, default=1.0, help="1 = gercek zaman, 2 = iki kat hizli")
    args = parser.parse_args()

    bootstrap = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
    topic = os.getenv("TOPIC_RAW", "traffic.raw")
    producer = KafkaProducer(
        bootstrap_servers=bootstrap,
        key_serializer=lambda k: k.encode("utf-8"),
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )

    print(f"{topic} topic'ine {args.seconds} sn boyunca sahte veri gonderiliyor (run_id={args.run_id})")
    for sim_time in range(args.seconds):
        progress = sim_time / max(1, args.seconds - 1)
        bases = {"J1": 2 + 10 * progress, "J2": 5, "J3": 1}
        for junction_id, base in bases.items():
            msg = build_message(args.run_id, junction_id, sim_time, base)
            producer.send(topic, key=junction_id, value=msg)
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

"""
Karar servisi.

traffic.metrics topic'ini okur. Bir kavsakta art arda N pencere HIGH gelirse
plan secer ve traffic.control topic'ine yazar:
  - Yan yol kuyrugu ana yoldan buyukse P_SIDE_HEAVY, degilse P_MAIN_HEAVY.
  - Zaten agir planlardan birindeyse, digerine gecmek icin karsi tarafin
    kuyrugu SWITCH_RATIO kat buyuk olmali (planlar arasinda gidip gelmeyi onler).
  - Art arda N pencere LOW gelirse P_NORMAL'a doner.
Sabit zamanli kosular (run_id icinde "_fixed_") icin karar uretilmez.

Ayarlar ortam degiskenlerinden (.env) okunur.
"""
import json
import os
import time
from collections import defaultdict, deque

from kafka import KafkaConsumer, KafkaProducer


def env(name, default):
    value = os.getenv(name)
    return value if value not in (None, "") else default


KAFKA_BOOTSTRAP = env("KAFKA_BOOTSTRAP", "kafka:9092")
TOPIC_METRICS = env("TOPIC_METRICS", "traffic.metrics")
TOPIC_CONTROL = env("TOPIC_CONTROL", "traffic.control")
WINDOWS = int(env("DECISION_WINDOWS", "2"))
SWITCH_RATIO = float(env("DECISION_SWITCH_RATIO", "1.5"))
# Ayni run_id tekrar kosulursa eski durum unutulsun (SUMO her kosuya P_NORMAL ile baslar)
RESET_AFTER_SECONDS = 60


class JunctionState:
    def __init__(self):
        self.reset()

    def reset(self):
        self.history = deque(maxlen=WINDOWS)
        self.plan = "P_NORMAL"
        self.last_seen = time.time()


def choose_plan(state):
    """Son N pencereye bakip yeni plani dondurur; degisiklik yoksa None."""
    if len(state.history) < WINDOWS:
        return None, ""
    levels = [m["level"] for m in state.history]
    main_q = sum(m.get("avg_main_queue") or 0 for m in state.history)
    side_q = sum(m.get("avg_side_queue") or 0 for m in state.history)

    if all(level == "HIGH" for level in levels):
        if state.plan == "P_SIDE_HEAVY":
            plan = "P_MAIN_HEAVY" if main_q > SWITCH_RATIO * side_q else state.plan
        elif state.plan == "P_MAIN_HEAVY":
            plan = "P_SIDE_HEAVY" if side_q > SWITCH_RATIO * main_q else state.plan
        else:
            plan = "P_SIDE_HEAVY" if side_q > main_q else "P_MAIN_HEAVY"
        reason = f"HIGH {WINDOWS} ardisik pencere (ana={main_q:.1f}, yan={side_q:.1f})"
    elif all(level == "LOW" for level in levels):
        plan, reason = "P_NORMAL", f"LOW {WINDOWS} ardisik pencere"
    else:
        return None, ""

    if plan == state.plan:
        return None, ""
    return plan, reason


def main():
    consumer = KafkaConsumer(
        TOPIC_METRICS,
        bootstrap_servers=KAFKA_BOOTSTRAP,
        group_id="decision-service",
        auto_offset_reset="latest",
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
    )
    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP,
        key_serializer=lambda k: k.encode("utf-8"),
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )
    states = defaultdict(JunctionState)
    print(f"[karar] {TOPIC_METRICS} -> {TOPIC_CONTROL}, pencere sayisi={WINDOWS}, "
          f"gecis orani={SWITCH_RATIO}", flush=True)

    for record in consumer:
        m = record.value
        run_id, junction_id = m.get("run_id"), m.get("junction_id")
        if not run_id or not junction_id or "_fixed_" in run_id:
            continue
        state = states[(run_id, junction_id)]
        if time.time() - state.last_seen > RESET_AFTER_SECONDS:
            state.reset()
        state.last_seen = time.time()
        state.history.append(m)

        plan, reason = choose_plan(state)
        if plan is None:
            continue
        state.plan = plan
        state.history.clear()
        decision = {
            "run_id": run_id,
            "junction_id": junction_id,
            "plan_id": plan,
            "reason": reason,
            "decided_at": int(time.time() * 1000),
            "source_produced_at": int(m["last_produced_at"]),
        }
        producer.send(TOPIC_CONTROL, key=junction_id, value=decision)
        producer.flush()
        print(f"[karar] {run_id} {junction_id} -> {plan} ({reason})", flush=True)


if __name__ == "__main__":
    main()

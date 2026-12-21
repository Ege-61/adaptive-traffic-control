"""
Sinyal planlarinin SUMO'ya yuklenmesi ve TraCI ile uygulanmasi.

Her kavsak icin junctions.json'daki P_NORMAL, P_MAIN_HEAVY ve P_SIDE_HEAVY
planlari SUMO'ya ayri programlar olarak yuklenir. Plan degisince
traci.trafficlight.setProgram ile o programa gecilir; o anki faz numarasi
korunur, boylece kavsakta ani bir isik sicramasi olmaz.
"""
import traci

PLAN_IDS = ("P_NORMAL", "P_MAIN_HEAVY", "P_SIDE_HEAVY")


class PlanController:
    def __init__(self, junctions):
        self.junctions = junctions
        self.current = {}
        for jid, cfg in junctions.items():
            self._install(cfg)
            traci.trafficlight.setProgram(cfg["tls_id"], "P_NORMAL")
            self.current[jid] = "P_NORMAL"

    @staticmethod
    def _install(cfg):
        tls_id = cfg["tls_id"]
        net_states = [p.state for p in
                      traci.trafficlight.getAllProgramLogics(tls_id)[0].phases]
        if net_states != cfg["phases"]:
            raise ValueError(f"{tls_id}: junctions.json'daki fazlar ag dosyasiyla uyusmuyor "
                             f"(ag: {net_states})")
        for plan_id in PLAN_IDS:
            durations = cfg["plans"][plan_id]
            phases = [traci.trafficlight.Phase(d, state)
                      for d, state in zip(durations, cfg["phases"])]
            logic = traci.trafficlight.Logic(plan_id, 0, 0, phases)
            traci.trafficlight.setProgramLogic(tls_id, logic)

    def apply(self, junction_id, plan_id):
        """Plani uygular. Plan zaten uygulaniyorsa False dondurur."""
        if plan_id not in PLAN_IDS:
            raise ValueError(f"Bilinmeyen plan: {plan_id}")
        if self.current.get(junction_id) == plan_id:
            return False
        tls_id = self.junctions[junction_id]["tls_id"]
        phase = traci.trafficlight.getPhase(tls_id)
        traci.trafficlight.setProgram(tls_id, plan_id)
        traci.trafficlight.setPhase(tls_id, phase)
        self.current[junction_id] = plan_id
        return True

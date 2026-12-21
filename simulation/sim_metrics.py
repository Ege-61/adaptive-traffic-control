"""
Kavsak olcumleri (TraCI).

Her kavsak icin junctions.json'daki ana yol (main_edges) ve yan yol
(side_edges) yaklasim kenarlarindaki tum seritlerden olcum alinir.
Cikan degerler traffic.raw mesajinin alanlaridir (docs/mesaj-formati.md).
"""
import traci


class JunctionMeter:
    def __init__(self, junction_id, cfg):
        self.junction_id = junction_id
        self.main_lanes = self._lanes(cfg["main_edges"])
        self.side_lanes = self._lanes(cfg["side_edges"])
        self.lanes = self.main_lanes + self.side_lanes

    @staticmethod
    def _lanes(edges):
        lanes = []
        for edge in edges:
            for i in range(traci.edge.getLaneNumber(edge)):
                lanes.append(f"{edge}_{i}")
        return lanes

    @staticmethod
    def _halting(lanes):
        return sum(traci.lane.getLastStepHaltingNumber(l) for l in lanes)

    def measure(self):
        """Bu simulasyon adimindaki olcumleri sozluk olarak dondurur."""
        vehicle_count = 0
        speed_sum = 0.0
        waiting = 0.0
        occupancy_sum = 0.0
        max_speed_sum = 0.0
        for lane in self.lanes:
            n = traci.lane.getLastStepVehicleNumber(lane)
            vehicle_count += n
            speed_sum += traci.lane.getLastStepMeanSpeed(lane) * n
            waiting += traci.lane.getWaitingTime(lane)
            occupancy_sum += traci.lane.getLastStepOccupancy(lane)
            max_speed_sum += traci.lane.getMaxSpeed(lane)

        # Arac yoksa ortalama hiz = seritlerin hiz siniri (yol bos, akis serbest)
        if vehicle_count > 0:
            mean_speed = speed_sum / vehicle_count
        else:
            mean_speed = max_speed_sum / len(self.lanes)

        main_queue = self._halting(self.main_lanes)
        side_queue = self._halting(self.side_lanes)
        return {
            "queue_length": main_queue + side_queue,
            "waiting_time": round(waiting, 1),
            "mean_speed": round(mean_speed, 2),
            "occupancy": round(occupancy_sum / len(self.lanes), 3),
            "vehicle_count": vehicle_count,
            "main_queue": main_queue,
            "side_queue": side_queue,
        }

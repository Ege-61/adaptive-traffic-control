# Kafka Mesaj Formatı

Sistemdeki servisler birbirleriyle Kafka topic'leri üzerinden JSON mesajlarla haberleşir.
Bu dosya her topic'te hangi alanların bulunacağını tanımlar. Değişiklik gerekirse önce bu dosya güncellenir.

## Akış

```
SUMO (TraCI) --traffic.raw--> Spark --traffic.metrics--> Karar servisi --traffic.control--> SUMO
SUMO --traffic.applied--> (uçtan uca gecikme ölçümü)
Tüm topic'ler ClickHouse'a yazılır, Grafana ClickHouse'tan okur.
```

## Ortak kurallar

- Kavşak kimlikleri: `J1`, `J2`, `J3`. SUMO'daki gerçek trafik ışığı ID'leriyle eşleştirme `simulation` klasöründeki config dosyasında yapılır.
- Plan kimlikleri:
  - `P_NORMAL`: dengeli plan
  - `P_MAIN_HEAVY`: ana yola daha uzun yeşil
  - `P_SIDE_HEAVY`: yan yola daha uzun yeşil
- Zaman alanları (`*_at`): gerçek saat, epoch milisaniye.
- `sim_time`: simülasyon saniyesi.
- `run_id`: deney koşusunu ayırt eder. Biçim: `<senaryo>_<kontrol>_s<seed>`, örnek `normal_adaptive_s1`, `surge_fixed_s2`, `side_adaptive_s3`.

## 1. traffic.raw

Üreten: SUMO veri gönderici. Her kavşak için her simülasyon saniyesinde bir mesaj.

```json
{
  "run_id": "normal_adaptive_s1",
  "junction_id": "J1",
  "sim_time": 125.0,
  "produced_at": 1766224512345,
  "queue_length": 7,
  "waiting_time": 84.2,
  "mean_speed": 3.4,
  "occupancy": 0.42,
  "vehicle_count": 15,
  "current_plan": "P_NORMAL",
  "main_queue": 5,
  "side_queue": 2
}
```

| Alan | Açıklama |
|---|---|
| queue_length | Kavşağa giren şeritlerde duran araç sayısı |
| waiting_time | Bu şeritlerdeki toplam bekleme süresi (sn) |
| mean_speed | Ortalama hız (m/s) |
| occupancy | Ortalama şerit doluluğu (0-1) |
| vehicle_count | Şeritlerdeki araç sayısı |
| current_plan | O an uygulanan plan |
| main_queue | Ana yol yaklaşımlarında duran araç sayısı |
| side_queue | Yan yol yaklaşımlarında duran araç sayısı (`queue_length = main_queue + side_queue`) |

Hangi yol kenarlarının ana yol / yan yol sayıldığı `simulation/junctions.json` dosyasındadır.

## 2. traffic.metrics

Üreten: Spark Structured Streaming. Her kavşak için 10 saniyelik pencere. Spark karar vermez, sadece gösterge ve seviye üretir.

```json
{
  "run_id": "normal_adaptive_s1",
  "junction_id": "J1",
  "window_start": 120.0,
  "window_end": 130.0,
  "avg_queue": 6.1,
  "avg_waiting": 70.5,
  "avg_speed": 4.2,
  "avg_occupancy": 0.38,
  "avg_main_queue": 4.3,
  "avg_side_queue": 1.8,
  "level": "HIGH",
  "last_produced_at": 1766224521000
}
```

`level` değerleri: `LOW`, `MEDIUM`, `HIGH`. Eşikler `.env` dosyasından okunur.

- Pencere, `produced_at` (gerçek saat) üzerinden açılır; uzunluğu `.env` içindeki `WINDOW_SECONDS` ile ayarlanır.
- `window_start` / `window_end`: pencereye düşen mesajların en küçük ve en büyük `sim_time` değeri.
- `last_produced_at`: penceredeki en yeni `produced_at`. Gecikme ölçümü bu alandan başlar.
- Seviye kuralı: `avg_queue >= LEVEL_QUEUE_HIGH` veya `avg_occupancy >= LEVEL_OCC_HIGH` ise `HIGH`; `MEDIUM` eşikleri için aynı kural; diğer durumda `LOW`.

## 3. traffic.control

Üreten: Karar servisi. Bir kavşakta yüksek yoğunluk N ardışık pencere sürerse uygun plan seçilir.

- N ardışık pencere `HIGH`: yan yol kuyruğu (`avg_side_queue`) ana yoldan büyükse `P_SIDE_HEAVY`, değilse `P_MAIN_HEAVY`. Zaten ağır planlardan birindeyse diğerine geçmek için karşı tarafın kuyruğu `DECISION_SWITCH_RATIO` kat büyük olmalı.
- N ardışık pencere `LOW`: `P_NORMAL`.
- N = `DECISION_WINDOWS` (`.env`). Sabit zamanlı koşular (`run_id` içinde `_fixed_`) için karar üretilmez.

```json
{
  "run_id": "normal_adaptive_s1",
  "junction_id": "J1",
  "plan_id": "P_MAIN_HEAVY",
  "reason": "HIGH 3 ardisik pencere",
  "decided_at": 1766224521500,
  "source_produced_at": 1766224521000
}
```

## 4. traffic.applied

Üreten: SUMO plan uygulayıcı. Plan TraCI ile uygulandığında gönderilir.

```json
{
  "run_id": "normal_adaptive_s1",
  "junction_id": "J1",
  "plan_id": "P_MAIN_HEAVY",
  "applied_at": 1766224522100,
  "source_produced_at": 1766224521000,
  "latency_ms": 1100
}
```

`latency_ms = applied_at - source_produced_at`, yani verinin üretilmesinden planın uygulanmasına kadar geçen uçtan uca gecikme.

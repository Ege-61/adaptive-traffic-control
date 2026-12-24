# Gerçek Zamanlı Adaptif Trafik Sinyal Kontrol Sistemi

Trabzon Değirmendere'deki üç bağlantılı sinyalize kavşağın trafiğini SUMO ile simüle eden, kavşak verisini gerçek zamanlı işleyen ve yoğunluk eşikleri aşıldığında sinyal planını otomatik değiştiren bir prototip. Makine öğrenmesi kullanılmaz; kararlar ölçülebilir göstergelere ve eşik kurallarına dayanır.

Sistem, aynı trafik talebi altında **sabit zamanlı** ve **adaptif** kontrolü karşılaştırmak için 3 senaryo × 2 kontrol × 3 seed = 18 deney koşusu içerir.

## Mimari

```mermaid
flowchart LR
    SUMO["SUMO + TraCI<br/>(run_sim.py)"] -- traffic.raw --> SPARK["Spark<br/>Structured Streaming"]
    SPARK -- traffic.metrics --> KARAR["Karar servisi"]
    KARAR -- traffic.control --> SUMO
    SUMO -- traffic.applied --> CH[("ClickHouse")]
    SPARK -.-> CH
    KARAR -.-> CH
    SUMO -.-> CH
    CH --> GRAFANA["Grafana"]
```

Okların üzerindeki adlar Kafka topic'leridir. Dört topic'in tamamı ClickHouse'a yazılır.

1. `run_sim.py`, her simülasyon saniyesinde her kavşağın kuyruk, bekleme, hız ve doluluk değerlerini Kafka'ya gönderir.
2. Spark, veriyi 10 saniyelik pencerelerde özetler ve yoğunluk seviyesini (`LOW`, `MEDIUM`, `HIGH`) belirler. Spark plan seçmez.
3. Karar servisi, seviye art arda 2 pencerede `HIGH` ise plan değiştirir, 2 pencerede `LOW` ise normal plana döner.
4. `run_sim.py`, gelen planı TraCI ile SUMO'da uygular ve verinin üretilmesinden planın uygulanmasına kadar geçen süreyi kaydeder.

Kafka, Spark, karar servisi, ClickHouse ve Grafana Docker Compose ile çalışır. SUMO ve `run_sim.py` doğrudan bilgisayarda çalışır.

Mesajların alanları: [docs/mesaj-formati.md](docs/mesaj-formati.md)

## Gereksinimler

| Yazılım | Not |
|---|---|
| [Docker Desktop](https://www.docker.com/products/docker-desktop/) | En az 8 GB RAM önerilir |
| [SUMO](https://eclipse.dev/sumo/) | 1.29.0 ile denendi. Kurulumda `SUMO_HOME` ve `PATH` seçenekleri işaretli olmalı |
| [Python 3](https://www.python.org/downloads/) | 3.15 ile denendi. Kurulumda "Add python.exe to PATH" işaretli olmalı |
| Git | |

Deneyler Windows üzerinde yapıldı, komutlar PowerShell içindir. `3000`, `8123`, `9000` ve `29092` portları boş olmalıdır.

## Kurulum

**1. Repoyu indirin ve klasöre girin**

```powershell
git clone <repo-adresi>
cd adaptive-traffic-control
```

**2. Ayar dosyasını oluşturun**

```powershell
Copy-Item .env.example .env
```

**3. Servisleri başlatın** (Docker Desktop açık olmalı)

```powershell
docker compose up -d --build
```

İlk çalıştırmada imajlar indirilir; bağlantı hızına göre birkaç dakikadan 40 dakikaya kadar sürebilir. Kafka topic'leri, ClickHouse tabloları ve Grafana paneli otomatik oluşturulur.

**4. Kontrol edin**

```powershell
docker compose ps
```

`kafka`, `spark`, `decision`, `clickhouse` ve `grafana` "Up" görünmelidir. `kafka-init` topic'leri oluşturup kapanır, bu normaldir.

**5. Python paketlerini kurun**

```powershell
cd simulation
python -m pip install -r requirements.txt
```

## Çalıştırma

Bu bölümdeki komutlar `simulation` klasöründe çalıştırılır.

### Hızlı deneme (Kafka olmadan)

SUMO ve Python kurulumunu sınar, birkaç saniye sürer:

```powershell
python run_sim.py --scenario normal --control fixed --seed 1 --no-kafka --speed 0
```

Sonunda `[sim] bitti: {...}` satırı görünmelidir.

### Tek koşu

```powershell
python run_sim.py --scenario surge --control adaptive --seed 1 --gui
```

Yaklaşık 3 dakika sürer. Plan değiştiğinde terminalde `[plan] t=... J2 -> P_MAIN_HEAVY (... ms)` satırı görünür.

| Parametre | Değerler |
|---|---|
| `--scenario` | `normal`, `surge`, `side` |
| `--control` | `fixed` (sabit zamanlı), `adaptive` (adaptif) |
| `--seed` | Rastgelelik tohumu, deneylerde 1, 2 ve 3 |
| `--gui` | Simülasyonu SUMO penceresinde gösterir |
| `--speed` | 1 gerçek saniyede çalışacak simülasyon saniyesi (`.env` içinde 10) |

### 18 deney koşusunun tamamı

```powershell
powershell -ExecutionPolicy Bypass -File .\run_experiments.ps1
```

Yaklaşık 1 saat sürer. Bu sırada bilgisayar uykuya geçmemeli ve Docker kapanmamalıdır. Sonuçlar `simulation/results/<run_id>/` klasörlerine, özet `simulation/results/ozet.csv` dosyasına yazılır. Repodaki mevcut sonuçların üzerine yazılır.

`run_id` biçimi `<senaryo>_<kontrol>_s<seed>` şeklindedir, örneğin `surge_adaptive_s1`.

## İzleme (Grafana)

<http://localhost:3000> adresini açın. Kullanıcı adı ve parola `.env` dosyasındadır (varsayılan `admin` / `admin123`). Panel kendiliğinden açılır; üstteki **Koşu (run_id)** menüsünden koşu seçilir.

Panelde kavşakların anlık durumu, uygulanan plan, kuyruk ve bekleme grafikleri, plan değişikliklerinin zaman çizelgesi ve uçtan uca gecikme bulunur.

Biten bir koşuyu incelerken sağ üstteki zaman aralığını koşunun çalıştığı saate göre genişletin (örneğin "Last 3 hours"). Varsayılan aralık son 5 dakikadır.

## Sonuç tabloları ve grafikler

18 koşu tamamlandıktan sonra **ana klasörde** çalıştırın:

```powershell
docker exec clickhouse clickhouse-client -u traffic --password traffic123 -d traffic -q "SELECT * FROM raw WHERE run_id NOT LIKE 'test%' FORMAT CSVWithNames" | Out-File -Encoding utf8 simulation\results\raw.csv
docker exec clickhouse clickhouse-client -u traffic --password traffic123 -d traffic -q "SELECT * FROM metrics WHERE run_id NOT LIKE 'test%' FORMAT CSVWithNames" | Out-File -Encoding utf8 simulation\results\metrics.csv
python -m pip install -r analysis/requirements.txt
python analysis/analyze_results.py
```

Tablolar ve grafikler `analysis/output` klasörüne yazılır. Script, SUMO'nun ürettiği `tripinfo.xml` dosyalarını da kullanır. Bu dosyalar ve iki CSV büyük oldukları için repoda tutulmaz, bu yüzden önce koşuların çalıştırılması gerekir.

## Senaryolar ve sinyal planları

Her koşu 1800 simülasyon saniyesidir. Ek talep 600-1200. saniyeler arasında gelir.

| Senaryo | Açıklama |
|---|---|
| `normal` | Tüm senaryolarda ortak olan temel trafik |
| `surge` | Ani talep artışı: Forum AVM yönünden batıya saatte yaklaşık 1000 ek araç |
| `side` | Yan yoldan katılım: güneyden (Anadolu Bulvarı / D885) saatte yaklaşık 1500 ek araç |

| Kavşak | Konum |
|---|---|
| J1 | Milli Egemenlik Caddesi, Forum AVM bağlantı yolu (yan yolu yok) |
| J2 | Devlet Karayolu Caddesi × Anadolu Bulvarı |
| J3 | Devlet Karayolu Caddesi × Terminal Sokak |

| Plan | Amaç | J2 ve J3'te yeşil süre (ana / yan yol) |
|---|---|---|
| `P_NORMAL` | Dengeli | 39 sn / 39 sn |
| `P_MAIN_HEAVY` | Ana yola öncelik | 49 sn / 29 sn |
| `P_SIDE_HEAVY` | Yan yola öncelik | 29 sn / 49 sn |

## Deney sonuçları

Adaptif kontrolün sabit zamanlı kontrole göre değişimi, 3 seed ortalaması. Artı değer adaptif kontrolün daha iyi olduğunu gösterir.

| Metrik | Normal | Ani talep artışı | Yan yoldan katılım |
|---|---:|---:|---:|
| Seyahat süresi | +%0,4 | +%3,6 | −%1,0 |
| Bekleme süresi | +%4,1 | +%12,6 | +%1,8 |
| Kuyruk uzunluğu | +%4,6 | +%14,3 | +%5,2 |
| Duruş sayısı | +%3,6 | +%14,8 | −%5,3 |
| Ortalama hız | +%0,5 | +%6,4 | −%0,9 |
| Throughput | −%0,1 | +%2,8 | −%1,0 |

Ani talep artışında adaptif kontrol üç seed'in hepsinde ve bütün metriklerde daha iyidir. Yan yol senaryosunda sonuç karışıktır. Normal trafikte üç seed'in ikisinde plan hiç değişmediği için fark küçüktür.

Uçtan uca gecikme, 15 plan değişikliğinin ortalaması olarak 4,34 saniyedir.

## Ayarlar

Tüm ayarlar `.env` dosyasındadır. Değişiklikten sonra `docker compose up -d` çalıştırın.

| Değişken | Anlamı | Varsayılan |
|---|---|---|
| `WINDOW_SECONDS` | Spark pencere uzunluğu (gerçek saniye) | 10 |
| `LEVEL_QUEUE_MEDIUM` / `LEVEL_QUEUE_HIGH` | Ortalama kuyruk eşikleri (araç) | 4 / 8 |
| `LEVEL_OCC_MEDIUM` / `LEVEL_OCC_HIGH` | Ortalama doluluk eşikleri (0-1) | 0.3 / 0.6 |
| `DECISION_WINDOWS` | Karar için gereken ardışık pencere sayısı | 2 |
| `DECISION_SWITCH_RATIO` | Ana ve yan yol öncelikli planlar arasında geçiş için gereken kuyruk oranı | 1.5 |
| `SIM_SPEED` | Simülasyon hızı | 10 |
| `TOPIC_*` | Kafka topic adları | `traffic.*` |

Topic adları veya ClickHouse bilgileri değişirse tabloların yeniden kurulması için önce `docker compose down -v` gerekir. Bu komut **kayıtlı tüm koşu verilerini siler**.

### Başka bir yol ağıyla kullanma

1. Yeni SUMO ağını `simulation` klasörüne koyun ve `trabzon.sumocfg` içindeki `net-file` değerini değiştirin.
2. `junctions.json` içinde J1, J2 ve J3 için trafik ışığı ID'lerini, ölçüm kenarlarını, fazları ve plan sürelerini güncelleyin.
3. `scenarios` klasöründeki rota dosyalarını yeni ağın kenarlarına göre düzenleyin.

Mevcut ağ, OpenStreetMap verisinden (`map.osm`) şu komutla üretildi:

```powershell
netconvert --osm-files map.osm -o trabzon.net.xml --geometry.remove --ramps.guess --junctions.join --tls.guess-signals --tls.discard-simple --tls.join --output.street-names
```

## Klasör yapısı

```
├── docker-compose.yml     Kafka, Spark, karar servisi, ClickHouse, Grafana
├── .env.example           Ayar şablonu
├── simulation/            SUMO ağı, senaryolar, run_sim.py, deney betiği ve sonuçlar
├── spark/                 Pencere tabanlı akış işi ve sahte veri üreticisi
├── decision/              Eşik tabanlı karar servisi
├── clickhouse/            Tabloları kuran betik
├── grafana/               Veri kaynağı ve panel tanımı
├── analysis/              Sonuç tablolarını ve grafiklerini üreten script
└── docs/                  Kafka mesaj formatı
```

## Sorun giderme

| Belirti | Çözüm |
|---|---|
| `NoBrokersAvailable` veya `dockerDesktopLinuxEngine` hatası | Docker Desktop kapalıdır. Açın, "Engine running" yazmasını bekleyin, ana klasörde `docker compose up -d` çalıştırın |
| `python` veya `pip` tanınmıyor | Python'u PATH seçeneğiyle kurup terminali yeniden açın. Tek komutlarda `python` yerine `py` de kullanılabilir, ancak `run_experiments.ps1` `python` komutunu kullanır |
| `sumo` veya `sumo-gui` bulunamıyor | SUMO'yu PATH seçeneğiyle kurup terminali yeniden açın |
| `no configuration file provided` | Terminal yanlış klasördedir. `docker-compose.yml` dosyasının bulunduğu ana klasöre geçin |
| Grafana grafikleri boş | Zaman aralığını genişletin ve doğru `run_id` seçili mi bakın |
| ClickHouse tabloları yok | `docker compose logs clickhouse` çıktısında `HATA` satırı arayın. Kayıtlı verinin silinmesi sorun değilse `docker compose down -v` ve ardından `docker compose up -d --build` çalıştırın |

Veri hattını SUMO olmadan denemek için ana klasörde:

```powershell
docker compose exec spark python3 /app/test_producer.py --seconds 60 --with-control
```

## Durdurma

```powershell
docker compose down
```

ClickHouse ve Grafana verileri korunur.

## Veri kaynağı ve kütüphaneler

- Harita: © [OpenStreetMap](https://www.openstreetmap.org/copyright) katkıda bulunanları (ODbL). Trafik talebi sentetiktir.
- Eclipse SUMO, TraCI, sumolib
- Apache Kafka 3.9.0, Apache Spark 3.5.3, ClickHouse 24.8, Grafana 11.3.0
- kafka-python, pandas, matplotlib

# Deney sonuçları

3 senaryo × 2 kontrol × 3 seed = 18 koşu, her koşu 1800 simülasyon saniyesi. Değerler 3 seed'in ortalaması ± standart sapmasıdır.

**İyileşme** sütununda artı değer adaptif kontrolün daha iyi, eksi değer daha kötü olduğunu gösterir. **Seed** sütunu adaptifin kaç seed'de daha iyi / aynı / daha kötü olduğudur.

## 1. Trafik metrikleri

### Normal

| Metrik | Sabit | Adaptif | İyileşme | Seed |
|---|---:|---:|---:|---:|
| Seyahat süresi (sn) | 136,3 ± 0,6 | 135,7 ± 1,1 | +%0,4 | 1 / 2 / 0 |
| Bekleme süresi (sn) | 19,1 ± 0,6 | 18,3 ± 1,1 | +%4,1 | 1 / 2 / 0 |
| Kuyruk uzunluğu (araç) | 8,4 ± 0,4 | 8,0 ± 0,3 | +%4,6 | 1 / 2 / 0 |
| Duruş sayısı (duruş/araç) | 0,93 ± 0,02 | 0,90 ± 0,04 | +%3,6 | 1 / 2 / 0 |
| Ortalama hız (km/sa) | 43,2 ± 0,2 | 43,4 ± 0,3 | +%0,5 | 1 / 2 / 0 |
| Throughput (araç/sa) | 2088 ± 73 | 2086 ± 73 | −%0,1 | 0 / 2 / 1 |

### Ani talep artışı

| Metrik | Sabit | Adaptif | İyileşme | Seed |
|---|---:|---:|---:|---:|
| Seyahat süresi (sn) | 222,4 ± 9,6 | 214,3 ± 8,3 | +%3,6 | 3 / 0 / 0 |
| Bekleme süresi (sn) | 70,7 ± 7,7 | 61,8 ± 3,2 | +%12,6 | 3 / 0 / 0 |
| Kuyruk uzunluğu (araç) | 19,2 ± 0,3 | 16,4 ± 0,2 | +%14,3 | 3 / 0 / 0 |
| Duruş sayısı (duruş/araç) | 3,79 ± 0,53 | 3,23 ± 0,50 | +%14,8 | 3 / 0 / 0 |
| Ortalama hız (km/sa) | 26,1 ± 1,6 | 27,8 ± 1,5 | +%6,4 | 3 / 0 / 0 |
| Throughput (araç/sa) | 2127 ± 38 | 2185 ± 59 | +%2,8 | 3 / 0 / 0 |

### Yan yoldan katılım

| Metrik | Sabit | Adaptif | İyileşme | Seed |
|---|---:|---:|---:|---:|
| Seyahat süresi (sn) | 152,2 ± 9,8 | 153,8 ± 9,3 | −%1,0 | 1 / 0 / 2 |
| Bekleme süresi (sn) | 25,3 ± 6,4 | 24,8 ± 6,6 | +%1,8 | 2 / 0 / 1 |
| Kuyruk uzunluğu (araç) | 12,5 ± 1,5 | 11,8 ± 1,4 | +%5,2 | 3 / 0 / 0 |
| Duruş sayısı (duruş/araç) | 1,18 ± 0,25 | 1,24 ± 0,33 | −%5,3 | 1 / 0 / 2 |
| Ortalama hız (km/sa) | 39,4 ± 2,5 | 39,1 ± 2,4 | −%0,9 | 1 / 0 / 2 |
| Throughput (araç/sa) | 2561 ± 103 | 2535 ± 128 | −%1,0 | 0 / 1 / 2 |

### Kavşak başına ortalama kuyruk (araç)

| Senaryo ve kavşak | Sabit | Adaptif |
|---|---:|---:|
| Normal, J1 | 0,01 | 0,01 |
| Normal, J2 | 5,87 | 5,49 |
| Normal, J3 | 2,48 | 2,48 |
| Ani talep artışı, J1 | 2,62 | 2,48 |
| Ani talep artışı, J2 | 13,97 | 11,37 |
| Ani talep artışı, J3 | 2,60 | 2,60 |
| Yan yoldan katılım, J1 | 0,01 | 0,01 |
| Yan yoldan katılım, J2 | 9,74 | 9,10 |
| Yan yoldan katılım, J3 | 2,69 | 2,69 |

**Tanımlar**

- Seyahat süresi, bekleme süresi, duruş sayısı: araç başına ortalama. Koşu bittiğinde yolda olan araçlar da dahildir.
- Kuyruk uzunluğu: J1, J2 ve J3 yaklaşım şeritlerinde duran araçların toplamı, koşu boyunca ortalaması.
- Ortalama hız: araçların aldığı toplam yol / toplam seyahat süresi.
- Throughput: koşu bitmeden varışına ulaşan araç sayısı, saatlik değere çevrilmiş.

## 2. Sistem metrikleri

### Uçtan uca gecikme

Penceredeki son kaydın üretilmesinden planın SUMO'da uygulanmasına kadar geçen gerçek süre.

| Ölçü | Değer |
|---|---:|
| Plan değişikliği sayısı | 15 |
| Ortalama | 4,34 sn |
| Medyan | 4,33 sn |
| En düşük | 3,73 sn |
| En yüksek | 4,53 sn |

### Kayıt hızı ve akışın sürekliliği (18 koşu)

SUMO'nun Kafka'ya gönderdiği ve ClickHouse'a ulaşan `traffic.raw` kayıtları.

| Ölçü | Değer |
|---|---:|
| Beklenen kayıt | 97200 |
| ClickHouse'a ulaşan kayıt | 97200 |
| Eksik / tekrar eden kayıt | 0 / 0 |
| Ortalama kayıt hızı | 30,0 kayıt/sn |
| Ardışık iki adım arasındaki en uzun boşluk | 211 ms |
| 1 saniyeden uzun kesinti | 0 |

### Spark'ın işlediği kayıtlar

`traffic.metrics` pencerelerinin kapsadığı kayıtlardan hesaplanmıştır.

| Ölçü | Değer |
|---|---:|
| Pencere sayısı | 1023 |
| Pencerelere giren kayıt | 96909 |
| Gönderilen kayıtlara oranı | %99,7 |
| Ortalama işlenen kayıt hızı | 29,9 kayıt/sn |

Hız, SUMO'nun kayıt gönderme hızıyla sınırlıdır; Spark'ın en yüksek kapasitesi değildir.

`side_adaptive_s3` koşusunda 291 kayıt pencerelere girmemiştir. Bunlar son koşunun son penceresidir: Spark bir pencereyi ancak ondan sonra yeni veri gelince kapatır, bu koşudan sonra veri gelmemiştir.

## 3. Plan değişiklikleri

| Koşu | Simülasyon sn | Kavşak | Yeni plan | Gecikme (sn) |
|---|---:|---:|---:|---:|
| normal_adaptive_s2 | 497 | J2 | P_MAIN_HEAVY | 4,53 |
| normal_adaptive_s2 | 695 | J2 | P_NORMAL | 4,32 |
| surge_adaptive_s1 | 1112 | J2 | P_MAIN_HEAVY | 4,42 |
| surge_adaptive_s2 | 1031 | J2 | P_MAIN_HEAVY | 4,33 |
| surge_adaptive_s2 | 1431 | J1 | P_MAIN_HEAVY | 4,33 |
| surge_adaptive_s3 | 1025 | J2 | P_MAIN_HEAVY | 4,34 |
| surge_adaptive_s3 | 1425 | J1 | P_MAIN_HEAVY | 4,33 |
| side_adaptive_s1 | 961 | J2 | P_SIDE_HEAVY | 4,52 |
| side_adaptive_s1 | 1259 | J2 | P_MAIN_HEAVY | 4,31 |
| side_adaptive_s2 | 565 | J2 | P_MAIN_HEAVY | 4,33 |
| side_adaptive_s2 | 959 | J2 | P_SIDE_HEAVY | 3,73 |
| side_adaptive_s2 | 1265 | J2 | P_MAIN_HEAVY | 4,33 |
| side_adaptive_s3 | 948 | J2 | P_SIDE_HEAVY | 4,53 |
| side_adaptive_s3 | 1246 | J2 | P_MAIN_HEAVY | 4,34 |
| side_adaptive_s3 | 1547 | J2 | P_NORMAL | 4,44 |

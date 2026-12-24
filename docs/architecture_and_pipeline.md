# Sistem Mimarisi, Büyük Veri Akış Hattı ve Sistem Performansı

Bu belge; projenin servis tabanlı yazılım mimarisini, Docker Compose orkestrasyonunu, Apache Kafka (KRaft) olay akışı katmanını, Apache Spark Structured Streaming pencereleme hattını, ClickHouse zaman serisi veri tabanını, Grafana görselleştirme panelini, sistem performans metriklerini ve farklı bilgisayarlarda yeniden üretilebilirlik doğrulamasını açıklar. Trafik simülasyonu, senaryolar, eşik tabanlı kontrol kuralları ve 18 deneyin trafik sonuçları [`simulation_and_control.md`](simulation_and_control.md) belgesinde sunulmuştur.

---

## 1. Yazılım Mimarisi ve Modülerlik İlkeleri

Sistem, tek bir monolitik betik yerine birbirinden bağımsız kapsayıcılardan (*container*) oluşan modüler ve servis tabanlı bir mimariyle tasarlanmıştır. Mimarinin temel tasarım kararları şunlardır:

- **Analiz ve kontrol katmanlarının ayrılması:** Spark Structured Streaming yalnızca ham veriyi okuyup 10 saniyelik zaman pencerelerinde göstergeler üretir. Hiçbir eşik kuralı, karar mantığı veya TraCI komutu Spark içinde yer almaz. Kararlar tamamen ayrı `decision-service` servisinde alınır.
- **Olay güdümlü gevşek bağlı iletişim (Apache Kafka):** Servisler doğrudan HTTP uç noktaları yerine Kafka topic'leri üzerinden haberleşir. Böylece herhangi bir tüketici geçici olarak yavaşlasa dahi üretici (`sumo-bridge`) bloklanmaz ve aynı veri akışı birden fazla tüketici (ör. `sumo-bridge` ve `clickhouse-sink`) tarafından bağımsız olarak okunabilir.
- **Tek TraCI bağlantısı deseni:** SUMO'nun TraCI sunucusu tek bir adım ilerletme istemcisiyle kararlı biçimde çalışır. Bu nedenle `sumo-bridge`, hem veri üretici hem de sinyal planı uygulayıcı rolünü tek bir TraCI döngüsünde birleştirirken karar mantığından Kafka aracılığıyla tamamen izole kalır.
- **Kod dışı yapılandırma:** Topic adları, portlar, kimlik bilgileri, Spark pencere/watermark/trigger süreleri `.env` dosyasında; kavşak eşlemeleri, senaryolar, sinyal planları ve eşik kuralları `config/*.yaml` dosyalarında tutulur. Kod içine gömülü parametre bulunmamaktadır.
- **Farklı ağlarla yeniden kullanılabilirlik:** Yol ağı (`sumo/network/`), kavşak eşlemeleri (`config/intersections.yaml`) ve planlar (`config/signal_plans.yaml`) değiştirilerek aynı Kafka/Spark/ClickHouse/Grafana altyapısı farklı bir kentsel ağda doğrudan çalıştırılabilir.

```mermaid
flowchart LR
    OSM["OpenStreetMap (.osm)"] --> NET["SUMO Ağı (.net.xml)"]
    NET --> SB["sumo-bridge (TraCI)"]
    SB -- "traffic.raw (1 s)" --> K["Apache Kafka (KRaft)"]
    K --> SP["Spark Structured Streaming (10 s pencere, 1 s watermark)"]
    SP --> CH["ClickHouse (traffic_db)"]
    SP -- "traffic.metrics.windowed" --> K
    K --> DS["decision-service (eşik + histerezis + gating)"]
    DS -- "traffic.control.commands" --> K
    K --> SB
    K --> SINK["clickhouse-sink"]
    SB -- "traffic.control.acks + experiment.summary" --> K
    SINK --> CH
    CH -- "SQL (port 9000)" --> GF["Grafana Dashboard (port 3000)"]
```

---

## 2. Docker Compose Orkestrasyonu ve Ağ Sanallaştırma

Tüm bileşenler tek bir `docker compose up -d --build` komutuyla ayağa kaldırılacak biçimde `docker-compose.yml` içinde tanımlanmıştır. Servisler ortak bir köprü ağı (`traffic-net`) üzerinde çalışır; böylece kapsayıcılar birbirlerine IP adresi yerine Docker'ın gömülü DNS servisi üzerinden servis adlarıyla (`kafka:29092`, `clickhouse:8123`, `clickhouse:9000`) ulaşır.

| Servis | Kapsayıcı | İmaj / Teknoloji | Bellek Sınırı | Port(lar) | Sağlık Kontrolü / Bağımlılık |
|---|---|---|---:|---|---|
| `kafka` | `traffic-kafka` | `apache/kafka:3.8.1` (KRaft) | `1024 MiB` | `9092` | `kafka-broker-api-versions.sh` |
| `kafka-init` | `traffic-kafka-init` | `apache/kafka:3.8.1` | — | — | Tek seferlik; `kafka` sağlıklı olunca 5 topic oluşturur |
| `clickhouse` | `traffic-clickhouse` | `clickhouse/clickhouse-server:24.8` | `1536 MiB` | `8123`, `9000` | `clickhouse-client SELECT 1` |
| `spark-streaming` | `traffic-spark-streaming` | `apache/spark:3.5.5-python3` + pre-baked Kafka JAR | `2048 MiB` | — | `test -e /tmp/spark-checkpoint/sources/0/0` |
| `clickhouse-sink` | `traffic-clickhouse-sink` | `python:3.11-slim` | `384 MiB` | — | `kafka-init` tamamlanmış & `clickhouse` sağlıklı |
| `decision-service` | `traffic-decision-service` | `python:3.11-slim` | `128 MiB` | — | `kafka-init` tamamlanmış |
| `sumo-bridge` | `traffic-sumo-bridge` | `python:3.11-slim` + `eclipse-sumo==1.29.0` | `512 MiB` | — | `spark-streaming` sağlıklı, `decision-service` & `clickhouse-sink` çalışır |
| `grafana` | `traffic-grafana` | `grafana/grafana:11.3.0` + ClickHouse eklentisi | `512 MiB` | `3000` | `clickhouse` sağlıklı |

> **Başlatma determinizmi:** `sumo-bridge`, `spark-streaming` konteynerinin `/tmp/spark-checkpoint/sources/0/0` dosyasını oluşturup `healthy` durumuna geçmesini bekler. Böylece ilk simülasyon adımları Spark hazır olmadan Kafka'ya gönderilip kaybolmaz.

---

## 3. Apache Kafka (KRaft Modu) ve Konu Sözleşmesi

Proje, ZooKeeper bağımlılığını ortadan kaldırmak için Kafka `3.8.1`'i **KRaft (birleşik `broker,controller`)** modunda çalıştırır. Bu tercih bellek kullanımını düşürür ve başlatma sırasını sadeleştirir. `KAFKA_AUTO_CREATE_TOPICS_ENABLE=false` ayarıyla yanlış yazılmış topic adlarının sessizce oluşturulması engellenir; tüm topic'ler `infra/kafka/init-topics.sh` tarafından **3 partition** ve **replication factor = 1** ile oluşturulur.

Çift dinleyici (*dual listener*) yapılandırması sayesinde:
- Kapsayıcılar `traffic-net` içinden **`INTERNAL://kafka:29092`** adresini,
- Ana bilgisayardaki deney betikleri (`tools/run_experiments.py`, `tools/mock_pipeline_test.py`) ise **`EXTERNAL://localhost:9092`** adresini kullanır.

| Topic Adı | Üretici | Tüketici(ler) | Mesaj Anahtarı | İçerik Özeti |
|---|---|---|---|---|
| `traffic.raw` | `sumo-bridge` | `spark-streaming` | `intersection_id` | Her simülasyon saniyesinde kavşak bazlı kuyruk (ana/yan), bekleme, hız, doluluk, araç sayısı, CO₂ ve `emitted_ts_ms` |
| `traffic.metrics.windowed` | `spark-streaming` | `decision-service` | `intersection_id` | 10 s'lik devrilen pencere ortalamaları, maks. kuyruk, kayıt sayısı ve `spark_latency_ms` |
| `traffic.control.commands` | `decision-service` | `sumo-bridge`, `clickhouse-sink` | `intersection_id` | Hedef sinyal planı, yoğunluk düzeyi, ardışık pencere sayısı, gerekçe metni ve `source_emitted_ts_ms` |
| `traffic.control.acks` | `sumo-bridge` | `clickhouse-sink` | `intersection_id` | TraCI uygulama onayı (`success`) ve hesaplanan `end_to_end_latency_ms` |
| `traffic.experiment.summary` | `sumo-bridge` | `clickhouse-sink` | `run_id` | Deney sonunda SUMO `tripinfo` çıktısından hesaplanan özet trafik/emisyon metrikleri |

`intersection_id` (`K1`, `K2`, `K3`) mesaj anahtarı olarak kullanıldığı için aynı kavşağa ait tüm olaylar her zaman aynı partition'a yönlendirilir ve kronolojik sıralama korunur.

---

## 4. Apache Spark Structured Streaming Katmanı

`services/spark-streaming/streaming_job.py` dosyası PySpark `3.5.5` üzerinde dört aşamalı bir akış hattı çalıştırır:

1. **Çevrimdışı hazır bağlayıcı (`Dockerfile`):** `org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.5` paketi ve geçişli JAR bağımlılıkları imaj derleme aşamasında `/opt/spark/jars/` dizinine kopyalanır; çalışma zamanında Maven/Ivy indirmesi yapılmaz ve `spark` kullanıcısı yetki hatası almaz.
2. **Katı şema ve olay zamanı (`sim_event_ts`):** Sonsuz akışlarda şema çıkarımı yapılamadığı için `traffic.raw` JSON verisi açık `StructType` şemasıyla ayrıştırılır. Simülasyon gerçek zamandan yaklaşık 4 kat hızlı aktığı için pencereleme duvar saati yerine **`run_start_epoch + sim_time_sec`** olay zamanına bağlanır. Böylece her pencere hız faktöründen bağımsız olarak tam **10 simülasyon saniyesini** temsil eder.
3. **Watermark ve devrilen pencereleme (`append` modu):** `1 saniye` watermark ve `10 saniye` tumbling window ile `(run_id, scenario_id, control_mode, seed, intersection_id)` gruplaması yapılır. Dağıtık karıştırmalarda deterministik olmayan `last()` yerine **`F.max_by("active_plan", "sim_time_sec")`** kullanılarak penceredeki en güncel sinyal planı seçilir. `outputMode("append")` her kapanmış pencerenin yalnızca bir kez yayınlanmasını garanti eder.
4. **Çift hedef (`foreachBatch`):** `2 saniye` tetikleme aralığıyla çalışan mikro-toplu işler her kapanmış pencereyi hem `traffic.metrics.windowed` topic'ine yayınlar hem de ClickHouse `window_metrics` tablosuna toplu ekler; ayrıca her mikro-batch süresi ve işleme hızı `system_throughput` tablosuna kaydedilir.

### Dizüstü Bilgisayar Optimizasyonu ve Karşılaşılan Teknik Sorun

- **Paralellik ayarı:** Spark'ın varsayılan `spark.sql.shuffle.partitions=200` ayarı 4 çekirdekli dizüstü işlemcide gereksiz görev yükü yaratır. `.env` üzerinden `SPARK_SHUFFLE_PARTITIONS=4`, `--master local[2]` ve `--driver-memory 1g` ayarlanarak düşük gecikme ve dengeli bellek kullanımı elde edilmiştir.
- **Yeniden başlatma hatası ve çözümü:** Deneyler arasında `spark-streaming` yeniden başlatılırken eski `rm -rf /tmp/spark-checkpoint/*` komutu gizli `.metadata.crc` sağlama dosyasını silmediği için `SparkConcurrentModificationException` hatasına yol açmıştır. `Dockerfile` `ENTRYPOINT` satırı `rm -rf /tmp/spark-checkpoint && mkdir -p /tmp/spark-checkpoint` olarak güncellenerek her deneyin temiz checkpoint ve taze watermark durumuyla başlaması sağlanmıştır.

---

## 5. ClickHouse Veri Modeli ve `clickhouse-sink`

Trafik telemetrisi sürekli eklenen (*append-only*) zaman serisi verisidir; satır güncelleme odaklı ilişkisel OLTP veri tabanları yerine sütun tabanlı OLAP motoru **ClickHouse `24.8`** (`MergeTree`) tercih edilmiştir. Tekrarlanan metin alanlarında (`scenario_id`, `control_mode`, `intersection_id`, `active_plan`) **`LowCardinality(String)`** sözlük sıkıştırması kullanılmış, `ORDER BY` anahtarları Grafana'nın zaman/kavşak/deney filtrelerine göre tasarlanmıştır.

Şema (`infra/clickhouse/init/01_schema.sql`), ilk başlatmada `traffic_db` altında 5 tabloyu otomatik oluşturur:

| Tablo | Yazan Servis | Birincil Amaç | `ORDER BY` Anahtarı |
|---|---|---|---|
| `window_metrics` | `spark-streaming` | 10 s pencere trafik metrikleri ve `spark_latency_ms` | `(run_id, intersection_id, window_end_sim_sec, recorded_at)` |
| `control_decisions` | `clickhouse-sink` | Plan değişim talepleri, yoğunluk düzeyi, ardışık sayaç ve gerekçe | `(run_id, intersection_id, sim_time_sec, recorded_at)` |
| `control_acks` | `clickhouse-sink` | Uygulanan plan onayları ve uçtan uca gecikme (`end_to_end_latency_ms`) | `(run_id, intersection_id, sim_time_sec, recorded_at)` |
| `system_throughput` | `spark-streaming` | Mikro-batch süresi, işlenen ham kayıt sayısı ve `records_per_sec` | `(recorded_at, batch_id)` |
| `experiment_summaries` | `clickhouse-sink` | Sabit vs. adaptif deney sonu `tripinfo` özet sonuçları | `(scenario_id, control_mode, seed, recorded_at)` |

`services/clickhouse-sink/sink.py` servisi üç Kafka topic'ini tek bir tüketici grubunda (`ch-sink-group`) dinler, gelen JSON kayıtlarını ilgili ClickHouse tablosuna HTTP arayüzü (`port 8123`, `clickhouse-connect`) üzerinden yazar ve `SIGTERM`/`SIGINT` sinyallerinde bağlantıyı düzgün kapatır.

---

## 6. Grafana Otomatik Yapılandırması ve Gösterge Paneli

Grafana `11.3.0` imajı, `grafana-clickhouse-datasource` eklentisi derleme aşamasında kurularak hazırlanır (`infra/grafana/Dockerfile`). Veri kaynağı (`clickhouse.yaml`, yerel TCP `port 9000`) ve 8 panelli ana gösterge paneli (`traffic_dashboard.json`) otomatik provizyon edilir; kullanıcı `http://localhost:3000` adresini açtığında manuel kurulum gerektirmeden aşağıdaki panellere erişir:

1. **Live Intersection Queue Status (`K1`/`K2`/`K3`):** Eşik renkli (`yeşil < 6`, `sarı 6–12`, `kırmızı ≥ 12`) anlık kuyruk kartları.
2. **Active Signal Plan & Live Telemetry:** Aktif sinyal planı, kuyruk, bekleme süresi, hız, doluluk ve CO₂ emisyon tablosu.
3. **Queue Length per Intersection:** ClickHouse `avgIf(...)` pivotuyla 3 ayrı renkli seri (`K1`, `K2`, `K3`).
4. **Average Waiting Time per Intersection:** `K1`, `K2`, `K3` bekleme süresi zaman serisi.
5. **Control Plan Changes Timeline:** En yeni kararlar üstte olacak biçimde plan geçiş geçmişi, düzey, ardışık pencere sayısı ve gerekçe tablosu (`formatDateTime` ile sıralama hatası olmadan).
6. **End-to-End Control Latency:** Kavşak bazlı uçtan uca gecikme zaman serisi (`ms`).
7. **Spark Batch Processing Rate:** Mikro-batch başına işlenen ham kayıt/saniye grafiği.
8. **Experiment Benchmark:** `experiment_summaries` tablosundan sabit vs. adaptif tohum ortalamaları.

> **Uyumluluk notu:** `grafana-clickhouse-datasource v4.26.0` eklentisinde `format: 0` zaman serisi biçimi (artan zaman sıralaması zorunlu), `format: 1` ise tablo biçimidir. Tüm paneller `format: 1` ve SQL tarafında açık sütun pivotlarıyla (`avgIf` / `nullIf(maxIf(...), 0)`) tanımlanarak eklenti sürümüne bağlı sıralama ve tek-seri hataları ortadan kaldırılmıştır.

---

## 7. Sistem Performans Ölçümleri (Gerçek Çalıştırma Doğrulaması)

Aşağıdaki metrikler, ikinci bir bilgisayarda (`Intel Core i5-1135G7`, 4 çekirdek / 8 iş parçacığı, `24 GB RAM`, Windows 11 + Docker Desktop WSL2) tek komutla çalıştırılan **`S2_surge_adaptive_seed42`** (900 simülasyon saniyesi) doğrulama koşusu sırasında doğrudan ClickHouse tablolarından ölçülmüştür.

### 7.1. Akış Sürekliliği, İşleme Hızı ve Gecikme

| Sistem Metriği | Ölçülen Değer | Açıklama |
|---|---:|---|
| İşlenen ham kayıt sayısı | `2697` (`89×30 + 27`) | `[0, 10)` penceresi `1..9` adımlarını (`27`), kalan `89` pencere `10` tam adımı (`2670`) kapsar (`0` kayıp) |
| Kaydedilen Spark mikro-batch sayısı | `90` | Her 10 s'lik simülasyon penceresi için 1 mikro-batch |
| Kaydedilen pencere sayısı (`window_metrics`) | **`270 / 270` (%100)** | 90 pencere × 3 kavşak — tam akış sürekliliği |
| Ortalama mikro-batch süresi | `400,4 ms` | `foreachBatch` (Kafka yayını + ClickHouse toplu yazma) |
| Ortalama batch işleme hızı (`records_per_sec`) | `80,3 kayıt/s` | Min: `36,3`, Maks: `198,4 kayıt/s` |
| Spark pencere gecikmesi (`spark_latency_ms`) | Ort: `4055,5 ms` \| p50: `4077 ms` \| p95: `4986,4 ms` \| Maks: `5328 ms` | Pencerenin son ham kaydından ClickHouse yazımına kadar geçen süre |
| Uygulanan kontrol komutu (`control_acks`) | **`10 / 10` (%100)** | Başarısız TraCI uygulaması yok |
| Uçtan uca kontrol gecikmesi (`end_to_end_latency_ms`) | Ort: `3957,9 ms` \| p50: `4016 ms` \| p95: `4669,8 ms` \| Maks: `4817 ms` | Son verinin SUMO'dan çıkışından yeni planın TraCI ile uygulanmasına kadar |

> **Gecikme kırılımı (mühendislik bulgusu):** `control_decisions` ve `control_acks` zaman damgaları karşılaştırıldığında ortalama **`3957,9 ms`**'lik toplam gecikmenin:
> - **`3864,0 ms` (%97,6)** bölümü: Kafka alımı + Spark `1 s` watermark bekleme + `2 s` mikro-batch tetikleme aralığı + pencere hesaplama ve `decision-service` değerlendirmesi,
> - **`93,9 ms` (%2,4)** bölümü: Kafka üzerinden komut iletimi + TraCI `setProgram()` uygulaması ve onay dönüşü.
>
> Dolayısıyla Kafka iletimi ve TraCI kontrol döngüsü 100 ms altında çalışmaktadır; gecikmenin ana kaynağı Spark'ın eksik pencere yayınlamamak için bilinçli olarak uyguladığı watermark ve mikro-batch tamponlama süresidir. *Not: `records_per_sec` metriği Spark'ın `write_batch` yazma aşamasının ham kayıt işleme hızını ölçer.*

### 7.2. Kaynak Tüketimi (`docker stats`)

| Kapsayıcı | Bellek Kullanımı | Bellek Sınırı | Kullanım Oranı |
|---|---:|---:|---:|
| `traffic-spark-streaming` | `837,9 MiB` | `2048 MiB` | `%40,9` |
| `traffic-clickhouse` | `365,4 MiB` | `1536 MiB` | `%23,8` |
| `traffic-kafka` | `348,2 MiB` | `1024 MiB` | `%34,0` |
| `traffic-grafana` | `90,9 MiB` | `512 MiB` | `%17,8` |
| `traffic-clickhouse-sink` | `24,7 MiB` | `384 MiB` | `%6,4` |
| `traffic-decision-service` | `17,8 MiB` | `128 MiB` | `%13,9` |
| **Toplam (sürekli çalışan 6 servis)** | **`1685,0 MiB` (~`1,65 GiB`)** | **`5632 MiB`** | **`%29,9`** |

*(Tek seferlik çalışan `sumo-bridge` konteyneri `512 MiB` sınırıyla çalışır ve 900 s tamamlandığında `0` çıkış koduyla sonlanır.)*

---

## 8. Başka Bir Bilgisayarda Yeniden Üretilebilirlik Doğrulaması

`S2_surge_adaptive_seed42` deneyi aynı Docker Compose yapılandırması ve aynı sabit tohum (`seed=42`) ile iki farklı bilgisayarda çalıştırılarak karşılaştırılmıştır:

| Metrik | 1. Bilgisayar (`experiment_runs.csv`) | 2. Bilgisayar (Temiz Docker Kurulumu) | Fark |
|---|---:|---:|---:|
| Kaydedilen pencere (`window_metrics`) | `270` | `270` | `0` |
| Toplam araç (`total_vehicles`) | `375` | `375` | `0` |
| Throughput (`veh/h`) | `1500,0` | `1500,0` | `0,0` |
| Plan değişikliği (`total_plan_switches`) | `10` | `10` | `0` |
| Ortalama bekleme süresi (s) | `35,88` | `35,82` | `−0,06` |
| Ortalama kuyruk (araç) | `5,86` | `5,85` | `−0,01` |
| Ortalama seyahat süresi (s) | `133,78` | `133,95` | `+0,17` |
| Ortalama hız (m/s) | `7,82` | `7,81` | `−0,01` |
| Ortalama uçtan uca gecikme (ms) | `4138,3` | `3957,9` | `−180,4` |

Araç sayısı, throughput, pencere sayısı ve plan değişim sayısının birebir aynı çıkması; bekleme ve kuyruk sürelerindeki farkın ise `%0,2` altında kalması, sistemin gerçek zamanlı gecikme farklarına rağmen farklı bilgisayarlarda yüksek doğrulukla yeniden üretilebildiğini göstermektedir.

---

## 9. Kullanılan Üçüncü Taraf Altyapı Araçları ve Kütüphaneler

| Bileşen / Kütüphane | Kullanım Amacı | Lisans |
|---|---|---|
| Docker / Docker Compose | Kapsayıcı orkestrasyonu, sanal ağ (`traffic-net`), bellek sınırları | Apache-2.0 |
| Apache Kafka `3.8.1` (KRaft) | ZooKeeper'sız dağıtık olay akışı platformu | Apache-2.0 |
| Apache Spark `3.5.5` + `spark-sql-kafka-0-10_2.12:3.5.5` | Pencere tabanlı gerçek zamanlı akış analizi | Apache-2.0 |
| ClickHouse `24.8` | Sütun tabanlı zaman serisi / OLAP depolama | Apache-2.0 |
| Grafana `11.3.0` + `grafana-clickhouse-datasource` | Otomatik provizyonlu gerçek zamanlı gösterge paneli | AGPL-3.0 / Apache-2.0 |
| `clickhouse-connect` | Spark ve sink servislerinden ClickHouse HTTP yazımı | Apache-2.0 |
| `kafka-python-ng` / `kafka-python` | Python Kafka üretici/tüketici istemcileri | Apache-2.0 |
| `pandas`, `matplotlib`, `numpy` | 18 deney verilerinin istatistiksel özeti ve grafik üretimi | BSD-3 / PSF |

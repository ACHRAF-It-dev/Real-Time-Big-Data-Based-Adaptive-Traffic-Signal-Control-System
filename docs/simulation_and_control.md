# Simülasyon, Eşik Tabanlı Kontrol ve Deneysel Değerlendirme

Bu bölüm problem tanımını, seçilen gerçek konumu, senaryoları, sinyal planlarını, eşik mantığını, deneysel tasarımı ve trafik sonuçlarını açıklar. Kafka, Spark, ClickHouse ve Grafana altyapısı `architecture_and_pipeline.md` belgesinde anlatılmaktadır.

## 1. Problem Tanımı ve Amaç

Sabit zamanlı bir trafik ışığı, yolda kaç araç olduğuna bakmadan aynı süreleri tekrarlar. Trafik talebi kısa sürede arttığında bir yönde kuyruk büyürken diğer yönde yeşil süre boşa gidebilir. Kavşaklar birbirine yakınsa bir kavşaktaki kuyruk bir önceki kavşağı da etkiler.

Bu projede, bağlantılı üç kavşaktan gelen veriler yakın gerçek zamanlı olarak analiz edilir ve yoğunluk belirli eşikleri aştığında önceden tanımlı sinyal planlarından uygun olanı seçilir. Kontrol yöntemi yalnızca ölçülebilir göstergelere ve açık kurallara dayanır; makine öğrenmesi veya pekiştirmeli öğrenme kullanılmamıştır.

Cevap aranan soru şudur: *Eşik tabanlı adaptif kontrol, aynı yol ağı ve aynı trafik talebi altında sabit zamanlı kontrole göre bekleme süresini ve kuyruk uzunluğunu azaltır mı?*

## 2. Seçilen Konum ve Yol Ağı

### 2.1. Konum

Çalışma alanı olarak Kocaeli'nin İzmit ilçesindeki Şehit Rafet Karacan Bulvarı ve devamındaki Demokrasi Bulvarı seçilmiştir. Bu hat üzerinde art arda üç sinyalize kavşak vardır ve aralarındaki mesafe, bir kavşaktaki kuyruğun komşusunu etkileyebileceği kadar kısadır.

![İzmit koridoru ve kavşaklar](figures/koridor_haritasi.png)

*Şekil 1. SUMO ağından çizilen koridor. Harita verisi © OpenStreetMap katkıcıları (ODbL).*

| Kavşak | Konum | Ana yol | Yan yol | Sonraki kavşağa kuş uçuşu mesafe |
|---|---|---|---|---:|
| K1 | Doğu Kışla | Şehit Rafet Karacan Bulvarı | Köse Sokak | yaklaşık 520 m |
| K2 | Eski Kandıra | Şehit Rafet Karacan Bulvarı / Demokrasi Bulvarı | Bağdat Caddesi | yaklaşık 185 m |
| K3 | Adnan Menderes | Demokrasi Bulvarı | Adnan Menderes Bulvarı | – |

### 2.2. OpenStreetMap verisinin SUMO ağına dönüştürülmesi

Yol geometrisi OpenStreetMap üzerinden `.osm` dosyası olarak indirilmiş ve SUMO 1.29.0 içindeki `netconvert` aracıyla dönüştürülmüştür. Dönüşüm iki adımdan oluşur ve `sumo/network/build_network.sh` dosyasında kayıtlıdır:

1. **İlk dönüşüm.** Yalnızca otomobil trafiğine açık yollar alınmış, coğrafi sınır verilerek D100 karayolu ağın dışında bırakılmıştır. D100 dahil edildiğinde bağlantı yollarında çalışmayla ilgisi olmayan sinyaller oluşuyordu.
2. **Kavşak düzeltmesi.** Eski Kandıra kavşağı OSM'de çok sayıda ayrı düğümle temsil edilmektedir. Bu nedenle 32 düğüm `k2_join.nod.xml` dosyasıyla tek bir kavşakta (K2) birleştirilmiş ve sinyal fazları yeniden oluşturulmuştur.

Elde edilen ağda 239 yol kesimi (edge) ve yaklaşık 22 km şerit uzunluğu vardır. Ağda dördüncü bir trafik ışığı daha bulunur; ancak bu ışık koridorun parçası olmadığından her iki kontrol türünde de aynı sabit planla çalışır.

SUMO'nun uzun kavşak kimlikleri ile `K1`, `K2`, `K3` adları arasındaki eşleme, ana ve yan yol kesimleri ve bir sonraki kavşak bilgisi `config/intersections.yaml` dosyasındadır. Sistemi başka bir ağda kullanmak için ağ dosyasının ve bu tür ayar dosyalarının değiştirilmesi yeterlidir.

## 3. Trafik Talebi ve Senaryolar

### 3.1. Sentetik talep

Gerçek trafik sayımı kullanılmamış, talep sentetik olarak üretilmiştir. `config/scenarios.yaml` dosyasında 10 araç akışı tanımlıdır ve normal durumda toplam talep saatte 1580 araçtır.

| Akış | Başlangıç → varış | Araç/saat |
|---|---|---:|
| `main_east` | Şehit Rafet Karacan Blv. → Demokrasi Blv. (doğu) | 260 |
| `main_d100` | Şehit Rafet Karacan Blv. → D100 yönü | 140 |
| `main_north` | Şehit Rafet Karacan Blv. → Kavaklar Cad. | 60 |
| `main_west` | Demokrasi Blv. → Esendal Sok. (batı) | 240 |
| `kose_west` | Köse Sok. → Esendal Sok. | 260 |
| `bagdat_west` | Bağdat Cad. → Esendal Sok. | 180 |
| `bagdat_d100` | Bağdat Cad. → D100 yönü | 140 |
| `bagdat_east` | Bağdat Cad. → Demokrasi Blv. (doğu) | 60 |
| `menderes` | Adnan Menderes Blv. → Esendal Sok. | 120 |
| `south_k3` | K3'ün güneyi → Adnan Menderes Blv. | 120 |

`generate_routes.py` her saniye ve her akış için, akışın saatlik değerinden hesaplanan olasılıkla bir araç üretir. Rastgele sayı üreteci sabit bir tohumla başlatıldığı için aynı tohum her zaman aynı araçları verir. Araçların azami hızı 13,9 m/s (50 km/sa), uzunluğu 5 m'dir.

### 3.2. Senaryolar

| Senaryo | Değişiklik | Zaman aralığı | En yüksek toplam talep |
|---|---|---|---:|
| **S1_normal** | Değişiklik yok | 0–900 s | 1580 araç/saat |
| **S2_surge** | Ana yolda ani talep artışı: `main_east` × 2,6 ve `main_d100` × 1,5 | 180–720 s | 2066 araç/saat |
| **S3_disruption** | Bağdat Caddesi'nden yüksek katılım: `bagdat_west` ve `bagdat_d100` × 3,2; ayrıca aynı caddede duran bir araç bir şeridi kapatır | 200–750 s | 2284 araç/saat |

![Senaryolara göre talep](figures/talep_profili.png)

*Şekil 2. Senaryolarda beklenen toplam talep.*

Her senaryo 42, 101 ve 2026 tohumlarıyla üretilmiştir. Üretilen araç sayıları aşağıdadır (S3'te şeridi kapatan araç sayılmamıştır):

| Senaryo | Tohum 42 | Tohum 101 | Tohum 2026 |
|---|---:|---:|---:|
| S1_normal | 369 | 411 | 400 |
| S2_surge | 444 | 469 | 475 |
| S3_disruption | 489 | 510 | 499 |

## 4. Sinyal Planları

Her kavşak için altı plan hazırlanmıştır. Bir plan iki değerle tanımlanır: çevrim süresi ve yeşil sürenin ana yola ayrılan payı. `generate_tls_plans.py`, SUMO'nun oluşturduğu fazların sırasını, sarı ve tüm yönlere kırmızı sürelerini değiştirmez; yalnızca yeşil süreleri yeniden dağıtır. Böylece çakışan yönlere aynı anda yeşil verilmez. En kısa yeşil süre 5 saniyedir.

| Plan | Çevrim (s) | Ana yol payı | K1 ana/yan (s) | K2 ana/yan (s) | K3 ana/yan (s) | Kullanım amacı |
|---|---:|---:|---:|---:|---:|---|
| `plan_fixed` | 90 | %50 | 39 / 39 | 36 / 35 | 41 / 41 | Sabit kontrol ve dengeli durum |
| `plan_low` | 75 | %52 | 33 / 30 | 29 / 27 | 35 / 32 | Düşük yoğunluk |
| `plan_medium` | 75 | %58 | 37 / 26 | 32 / 24 | 39 / 28 | Orta yoğunluk, ana yol daha dolu |
| `plan_high_main` | 95 | %68 | 56 / 27 | 52 / 24 | 59 / 28 | Yüksek yoğunluk, ana yol baskın |
| `plan_high_side` | 90 | %35 | 27 / 51 | 25 / 46 | 29 / 53 | Yüksek yoğunluk, yan yol baskın |
| `plan_gating` | 70 | %30 | 17 / 41 | 15 / 36 | 19 / 43 | Dolu olan sonraki kavşağı koruma |

Tablodaki ana/yan sütunları toplam yeşil süreleri gösterir. Çevrimin geri kalanı sarı ve tüm yönlere kırmızı süresidir: K1'de 12 s, K2'de 19 s, K3'te 8 s. K2'nin faz sayısı fazla olduğu için kayıp süresi en yüksek olan kavşak budur. Bu yüzden çok kısa çevrimler K2 için uygun değildir ve `plan_low` 75 saniye olarak seçilmiştir.

## 5. SUMO Köprüsü (`sumo-bridge`)

![Kontrol döngüsü](figures/kontrol_dongusu.png)

*Şekil 3. Kapalı kontrol döngüsü. Sadelik için Spark'ın pencere sonuçlarını ve karar komutlarını ClickHouse'a aktaran yollar gösterilmemiştir.*

`sumo-bridge`, SUMO ile Kafka arasındaki tek bağlantı noktasıdır. Karar vermez; veri gönderir ve gelen komutları uygular.

- **Veri gönderme.** Her simülasyon saniyesinde her kavşak için kuyruk uzunluğu (ana ve yan yol ayrı), ortalama bekleme süresi, ortalama hız, doluluk, araç sayısı ve CO₂ değeri TraCI ile okunur ve `traffic.raw` konusuna (topic) gönderilir. Kuyruk, duran araçların sayısıdır. Doluluk, araçların toplam uzunluğunun ölçülen şeritlerin toplam uzunluğuna oranıdır.
- **Komut uygulama.** `traffic.control.commands` konusu ayrı bir iş parçacığında dinlenir. Komut bir sonraki simülasyon adımında uygulanır. Plan değişirken kavşak aynı fazda kalır ve o fazda geçen süre hesaba katılır; böylece sarı ışık atlanmaz.
- **Gecikme ölçümü.** Verinin gönderildiği an ile planın SUMO'da uygulandığı an arasındaki fark `end_to_end_latency_ms` olarak `traffic.control.acks` konusuna yazılır.
- **Deney özeti.** Simülasyon bitince SUMO'nun `tripinfo` çıktısından ortalama değerler hesaplanır ve `traffic.experiment.summary` konusuna gönderilir.

Simülasyonun her saniyesi arasında 0,25 s beklenir (`STEP_DELAY_SEC`). Bu nedenle simülasyon gerçek zamandan yaklaşık dört kat hızlı ilerler ve 1 saniyelik gerçek gecikme, simülasyonda yaklaşık 4 saniyeye karşılık gelir.

## 6. Eşik Tabanlı Karar Mantığı (`decision-service`)

Kararlar Spark içinde değil, ayrı bir serviste verilir. Spark yalnızca 10 saniyelik pencerelerde göstergeleri hesaplar. `decision-service` bu göstergeleri `traffic.metrics.windowed` konusundan okur, kuralları uygular ve plan değişikliği gerekiyorsa bir komut gönderir. Bütün eşikler `config/thresholds.yaml` dosyasındadır.

### 6.1. Göstergelerin yumuşatılması

Kırmızı ışıkta her zaman kısa bir kuyruk oluşur; bu tek başına tıkanıklık değildir. Bu nedenle kararlar tek bir pencereye değil, son 8 pencerenin (80 s, yaklaşık bir sinyal çevrimi) ortalamasına göre verilir.

### 6.2. Yoğunluk düzeyleri ve histerezis

| Düzey | Giriş koşulu (biri yeterli) | Çıkış koşulu (ikisi birlikte) |
|---|---|---|
| Orta (MEDIUM) | kuyruk ≥ 5 araç veya doluluk ≥ %12 | kuyruk < 3,5 araç ve doluluk < %9 |
| Yüksek (HIGH) | kuyruk ≥ 7 araç veya doluluk ≥ %20 | kuyruk < 5 araç ve doluluk < %15 |

Bu koşulların hiçbiri sağlanmıyorsa düzey düşüktür (LOW). Çıkış eşikleri giriş eşiklerinden küçüktür. Bu fark (histerezis), değer tek bir eşiğin çevresinde oynadığında düzeyin sürekli değişmesini önler.

![Yoğunluk düzeyleri](figures/yogunluk_duzeyleri.png)

*Şekil 4. Düzeyler arası geçişler. Ölçülen değer yeterince yüksek veya düşükse ORTA düzeyi atlanarak doğrudan geçiş de yapılabilir.*

Ortalama bekleme süresi ve hız da Spark tarafından hesaplanır ve Grafana'da izlenir; ancak düzey belirlemede kullanılmaz. Kuyruk ve doluluk, yoğunluğu ayırt etmek için yeterli bulunmuştur.

### 6.3. Kararsız geçişlere karşı önlemler

- **Ardışık pencere onayı:** Daha yüksek bir düzey art arda 2 pencerede, daha düşük bir düzey art arda 3 pencerede ölçülmeden kabul edilmez.
- **En kısa kontrol aralığı:** Aynı kavşakta iki plan değişikliği arasında en az 45 simülasyon saniyesi geçmelidir.

### 6.4. Plan seçimi

| Öncelik | Durum | Seçilen plan |
|---:|---|---|
| 1 | Sonraki kavşakta ortalama kuyruk ≥ 25 araç | `plan_gating` |
| 2 | Yüksek, ana yol kuyruğu ≥ 1,3 × yan yol kuyruğu | `plan_high_main` |
| 3 | Yüksek, yan yol kuyruğu ≥ 1,3 × ana yol kuyruğu | `plan_high_side` |
| 4 | Yüksek, belirgin bir baskın yön yok | `plan_fixed` |
| 5 | Orta, ana yol kuyruğu ≥ yan yol kuyruğu | `plan_medium` |
| 6 | Orta, yan yol kuyruğu daha uzun | `plan_fixed` |
| 7 | Düşük | `plan_low` |

Her yeni pencere için yapılan işlem özetle şöyledir:

```text
her kavşak ve her yeni pencere için:
    göstergeler = son 8 pencerenin ortalaması
    ölçülen     = eşiklere göre düzey (mevcut düzey için çıkış eşikleri kullanılır)
    eğer ölçülen düzey yeterli sayıda ardışık pencerede görüldüyse:
        düzey = ölçülen
    plan = plan seçim tablosu(düzey, ana kuyruk, yan kuyruk, sonraki kavşağın kuyruğu)
    eğer plan değiştiyse ve son değişiklikten beri en az 45 s geçtiyse:
        komutu gönder
```

Her komut, kararın nedenini de metin olarak taşır (örneğin `HIGH, main road dominant`). Bu sayede her plan değişikliğinin nedeni Grafana'daki zaman çizelgesinden görülebilir.

![Grafana gösterge paneli](figures/grafana_ornek.png)

*Şekil 5. Gösterge panelinden örnek bir görüntü: K2'de kuyruk yükselmiş ve `plan_high_main` seçilmiştir. Görüntü bir deneme çalıştırmasından alınmıştır, deney sonucu değildir.*

## 7. Deneysel Tasarım

İki yaklaşım karşılaştırılmıştır:

- **Sabit zamanlı kontrol:** Üç kavşak da bütün simülasyon boyunca `plan_fixed` ile çalışır.
- **Adaptif kontrol:** Kavşaklar aynı `plan_fixed` ile başlar, ardından planı `decision-service` seçer.

Toplam deney sayısı 3 senaryo × 3 tohum × 2 kontrol türü = **18**'dir. Her deney 900 simülasyon saniyesi sürer. Karşılaştırmanın adil olması için:

- Aynı senaryo ve tohumda iki kontrol türü aynı ağ, aynı rota dosyası, aynı süre ve aynı SUMO tohumu ile çalışır.
- Deneyler `tools/run_experiments.py` tarafından sırayla ve otomatik olarak yürütülür.
- Her deneyden önce Spark konteyneri yeniden oluşturulur. Aksi hâlde önceki deneyin olay zamanı, yeni verilerin geç kalmış sayılmasına neden olabilir.
- Karar servisi her yeni deney kimliğinde (`run_id`) kavşak durumlarını sıfırlar.

### 7.1. Metrikler

| Metrik | Tanım | İstenen yön |
|---|---|---|
| Ortalama bekleme süresi (s) | Araç başına durarak geçen süre | Düşük |
| Ortalama kuyruk (araç) | Bir kavşakta bir saniyedeki duran araç sayısının ortalaması | Düşük |
| Ortalama seyahat süresi (s) | Aracın ağda geçirdiği süre | Düşük |
| Throughput (araç/saat) | Yolculuğunu tamamlayan araçların saatlik karşılığı | Yüksek |
| Ortalama hız (m/s) | Toplam yol / toplam süre | Yüksek |
| Araç başına duruş | Ortalama duruş sayısı | Düşük |
| Toplam CO₂ (kg) | SUMO emisyon modelinin toplam değeri | Düşük |

Ortalamalara, simülasyon bittiğinde henüz varış noktasına ulaşmamış araçlar da dahildir. Yalnızca varan araçlar sayılsaydı, sıkışıp kalan araçlar hesaba katılmaz ve kötü çalışan bir plan olduğundan iyi görünebilirdi. S3'te şeridi kapatan araç ortalamalara dahil edilmez.

Sonuçlar üç tohumun ortalaması ± standart sapması olarak verilir. İyileşme yüzdesi, düşük olması istenen metriklerde `(sabit − adaptif) / sabit × 100`, yüksek olması istenenlerde `(adaptif − sabit) / sabit × 100` ile hesaplanır. Pozitif değer adaptif kontrolün daha iyi olduğunu gösterir.

## 8. Sonuçlar

Tablolarda üç tohumun ortalaması ± standart sapması verilmiştir. Pozitif iyileşme değeri adaptif kontrolün daha iyi olduğunu gösterir.

### 8.1. S1_normal

| Metrik | Sabit | Adaptif | İyileşme (%) |
|---|---:|---:|---:|
| Ortalama bekleme süresi (s) | 29,99 ± 2,89 | 29,88 ± 2,20 | +0,40 |
| Ortalama kuyruk (araç) | 4,32 ± 0,53 | 4,31 ± 0,50 | +0,19 |
| Ortalama seyahat süresi (s) | 119,82 ± 1,99 | 119,53 ± 3,49 | +0,24 |
| Throughput (araç/saat) | 1345,33 ± 62,51 | 1357,33 ± 70,23 | +0,89 |
| Ortalama hız (m/s) | 8,71 ± 0,26 | 8,76 ± 0,18 | +0,65 |
| Araç başına duruş | 1,16 ± 0,03 | 1,25 ± 0,03 | −7,71 |
| Toplam CO₂ (kg) | 97,04 ± 5,72 | 96,49 ± 6,64 | +0,56 |

### 8.2. S2_surge

| Metrik | Sabit | Adaptif | İyileşme (%) |
|---|---:|---:|---:|
| Ortalama bekleme süresi (s) | 50,72 ± 3,22 | 36,80 ± 0,65 | +27,45 |
| Ortalama kuyruk (araç) | 8,60 ± 0,50 | 6,24 ± 0,27 | +27,47 |
| Ortalama seyahat süresi (s) | 155,00 ± 6,36 | 135,59 ± 3,45 | +12,52 |
| Throughput (araç/saat) | 1433,33 ± 69,00 | 1565,33 ± 52,29 | +9,21 |
| Ortalama hız (m/s) | 6,53 ± 0,36 | 7,83 ± 0,07 | +19,88 |
| Araç başına duruş | 2,49 ± 0,42 | 1,67 ± 0,15 | +33,04 |
| Toplam CO₂ (kg) | 138,53 ± 5,17 | 127,17 ± 6,15 | +8,20 |

### 8.3. S3_disruption

| Metrik | Sabit | Adaptif | İyileşme (%) |
|---|---:|---:|---:|
| Ortalama bekleme süresi (s) | 57,55 ± 5,06 | 55,56 ± 0,38 | +3,47 |
| Ortalama kuyruk (araç) | 5,50 ± 0,41 | 5,24 ± 0,42 | +4,73 |
| Ortalama seyahat süresi (s) | 154,14 ± 5,18 | 151,48 ± 1,24 | +1,72 |
| Throughput (araç/saat) | 1536,00 ± 53,47 | 1534,67 ± 60,25 | −0,09 |
| Ortalama hız (m/s) | 6,29 ± 0,41 | 6,39 ± 0,19 | +1,50 |
| Araç başına duruş | 2,55 ± 0,35 | 2,52 ± 0,20 | +1,23 |
| Toplam CO₂ (kg) | 149,47 ± 4,41 | 147,38 ± 4,10 | +1,40 |

### 8.4. Grafikler

![Ortalama bekleme süresi](figures/waiting_time_comparison.png)

*Şekil 6. Ortalama bekleme süresi (s): sabit (gri) ve adaptif (mavi) kontrol. Hata çubukları standart sapmayı gösterir.*

![Ortalama kuyruk uzunluğu](figures/queue_length_comparison.png)

*Şekil 7. Ortalama kuyruk uzunluğu (araç): sabit (gri) ve adaptif (mavi) kontrol. Hata çubukları standart sapmayı gösterir.*

### 8.5. Plan değişiklikleri ve gecikme

Dokuz adaptif deneyde toplam 168 plan değişikliği uygulanmıştır; bu, deney başına ortalama 18,7 değişiklik demektir. Bir pencerenin son verisinin SUMO'dan gönderilmesinden planın uygulanmasına kadar geçen gecikme ortalama 4,1 s, 95. yüzdelik değeri 5,2 s'dir. Simülasyon gerçek zamandan yaklaşık dört kat hızlı ilerlediği için 4,1 s'lik gecikme yaklaşık 15 simülasyon saniyesine karşılık gelir.

Her deneyde beklenen 270 pencerenin tamamı (90 pencere × 3 kavşak) ClickHouse'a kaydedilmiştir. Veri akışında kayıp görülmemiştir. Sistem metriklerinin ayrıntıları `architecture_and_pipeline.md` belgesindedir.

### 8.6. Tohumlara göre bekleme süresi

| Senaryo | Tohum | Sabit (s) | Adaptif (s) | İyileşme (%) |
|---|---:|---:|---:|---:|
| S1_normal | 42 | 29,8 | 27,1 | +9,1 |
| S1_normal | 101 | 33,6 | 32,4 | +3,6 |
| S1_normal | 2026 | 26,6 | 30,1 | −13,2 |
| S2_surge | 42 | 53,3 | 35,9 | +32,6 |
| S2_surge | 101 | 46,2 | 37,3 | +19,3 |
| S2_surge | 2026 | 52,7 | 37,2 | +29,4 |
| S3_disruption | 42 | 63,3 | 55,5 | +12,3 |
| S3_disruption | 101 | 58,4 | 56,0 | +4,1 |
| S3_disruption | 2026 | 51,0 | 55,1 | −8,0 |

## 9. Tartışma

### 9.1. Sonuçların yorumu

**S1_normal.** Normal trafikte iki yöntem arasında pratik bir fark yoktur: bekleme süresi 29,99 s'den 29,88 s'ye inmiştir (%0,4). Adaptif kontrol iki tohumda daha iyi, 2026 tohumunda ise daha kötü sonuç vermiştir. Araç başına duruş sayısı %7,7 artmıştır. Bunun olası nedeni, düşük yoğunlukta seçilen planın çevriminin daha kısa olması (90 s yerine 75 s) ve ışığın daha sık değişmesidir. Trafik dengeliyken sabit plan zaten yeterlidir.

**S2_surge.** En belirgin kazanç bu senaryodadır. Bekleme süresi 50,72 s'den 36,80 s'ye (%27,5), ortalama kuyruk 8,60 araçtan 6,24 araca (%27,5) düşmüş, throughput %9,2 artmıştır. İyileşme üç tohumun üçünde de görülmüştür (%19 ile %33 arasında) ve ortalamalar arasındaki fark (13,9 s), tohumlar arasındaki standart sapmadan (sabit kontrolde 3,2 s) belirgin biçimde büyüktür. Talep tek bir yönde arttığında, yeşil süreyi o yöne kaydıran kurallar beklendiği gibi çalışmaktadır.

**S3_disruption.** Bekleme süresindeki ortalama iyileşme %3,5'tir (57,55 s'den 55,56 s'ye). Bu fark (2,0 s), sabit kontrolün tohumlar arasındaki standart sapmasından (5,1 s) küçüktür ve 2026 tohumunda adaptif kontrol daha kötü sonuç vermiştir (51,0 s'ye karşı 55,1 s). Throughput değişmemiştir. Bu nedenle S3'te adaptif kontrolün üstün olduğu söylenemez. Olası nedenler Bölüm 9.2'nin sonunda açıklanmıştır.

Genel olarak yöntem, sorun yeşil sürenin yanlış yöne ayrılmasından kaynaklandığında işe yaramaktadır. Trafik zaten dengeliyse veya darboğaz kavşağın dışındaysa kazanç küçüktür ya da yoktur.

### 9.2. Eşiklerin belirlenmesi

Eşikler, Kafka ve Spark kullanılmadan doğrudan SUMO üzerinde yapılan ön denemelerle seçilmiştir. Bu denemelerde deneylerdeki tohumlar (42, 101, 2026) kullanıldığı için, ana sonuçlar bu tohumlara bir ölçüde uyarlanmış olabilir. Bunu kontrol etmek amacıyla aynı kurallar, eşik seçiminde kullanılmayan 7, 8 ve 9 tohumlarıyla da denenmiştir. Bu denemede Spark'ın pencere hesabı taklit edilmiş ve komutlara 14 simülasyon saniyesi gecikme eklenmiştir.

| Senaryo | Sabit, bekleme (s) | Adaptif, bekleme (s) | Değişim |
|---|---:|---:|---:|
| S1_normal | 31,3 | 27,5 | −%12 |
| S2_surge | 57,3 | 40,1 | −%30 |
| S3_disruption | 59,9 | 57,6 | −%4 |

*Bu tablo yalnızca eşiklerin genellenebilirliğini sınayan bir ön kontroldür; Bölüm 8'deki deney sonuçlarının yerine geçmez.*

S2 ve S3 için ön kontrol, Bölüm 8'deki sonuçlarla uyumludur: S2'de kazanç büyük, S3'te küçüktür. S1'de ön kontroldeki %12'lik kazanç ise ana deneylerde görülmemiştir (%0,4); bu da S1 sonucunun kullanılan tohumlara bağlı olduğunu gösterir.

S3'teki küçük kazancın olası bir nedeni, kapanan şeridin K2'nin dur çizgisinden yaklaşık 230 m geride olmasıdır: Araçlar daha kavşağa gelmeden bu darboğazda bekler ve sinyal planı bu kaybı gideremez. Ayrıca Bağdat Caddesi'nde ölçüm yapılan kesim yalnızca kavşağa en yakın 57 m'dir; daha geride oluşan kuyruk karar servisi tarafından görülmez.

### 9.3. Sınırlılıklar

- Talep sentetiktir; sonuçlar İzmit'teki gerçek trafik değerleri olarak yorumlanmamalıdır.
- Yalnızca otomobiller modellenmiştir. Yaya, otobüs ve ağır taşıt trafiği yoktur.
- Her senaryo üç tohumla çalıştırılmıştır. Bu sayı ortalama vermek için yeterlidir, ancak istatistiksel anlamlılık göstermek için azdır; bu nedenle anlamlılık testi yapılmamıştır.
- Kontrol gecikmesi nedeniyle plan, yoğunluk oluştuktan bir süre sonra değişir. Simülasyon gerçek zamandan hızlı ilerlediği için bu gecikmenin trafiğe etkisi, gerçek zamanlı bir çalışmaya göre daha büyüktür.
- Sabit planın süreleri talebe göre ayrıca optimize edilmemiştir. Daha iyi ayarlanmış bir sabit plan ile fark azalabilir.
- Çok yoğun durumda bazı araçlar simülasyon bitene kadar ağa giremeyebilir. Bu araçlar ortalamalara dahil değildir.

### 9.4. Olası geliştirmeler

Ölçüm yapılan kesimler uzatılabilir, kavşaklar arasında yeşil dalga oluşturmak için faz kaydırma (offset) eklenebilir ve gerçek sayım verisiyle talep kalibre edilebilir.

## 10. Sonuç

Bu çalışmada İzmit'teki gerçek bir koridorda bulunan üç kavşak için, SUMO'dan alınan verileri Kafka ve Spark üzerinden işleyen ve sinyal planını eşik kurallarıyla seçen kapalı döngülü bir sistem kurulmuştur. Makine öğrenmesi kullanılmamış, kararlar Spark'tan ayrı bir serviste verilmiştir. Üç senaryo, üç tohum ve iki kontrol türüyle yapılan 18 deneyde en büyük kazanç ana yoldaki ani talep artışında (S2) elde edilmiştir: ortalama bekleme süresi %27,5 azalmıştır. Normal trafikte (S1) sonuç sabit kontrolle neredeyse aynıdır; şerit kapanması senaryosunda (S3) ise ortalama iyileşme küçük (%3,5) ve tohumlar arasında tutarsızdır. Buna göre basit ve açıklanabilir kurallar, yönlü yoğunlukta sabit plana göre açık bir üstünlük sağlayabilir; ancak her trafik durumunda iyileşme garanti etmez.

## 11. Kullanılan Veri ve Kütüphaneler

| Kaynak | Kullanım | Lisans |
|---|---|---|
| OpenStreetMap | Yol geometrisi (© OpenStreetMap katkıcıları) | ODbL 1.0 |
| Eclipse SUMO 1.29.0, TraCI, sumolib | Simülasyon ve sinyal kontrolü | EPL-2.0 |
| kafka-python 2.3.3 | Kafka bağlantısı | Apache-2.0 |
| PyYAML | Ayar dosyalarını okuma | MIT |

Simülasyon dosyaları şu komutlarla yeniden üretilebilir:

```bash
bash sumo/network/build_network.sh
python sumo/network/generate_tls_plans.py
python sumo/scenarios/generate_routes.py
python tools/run_experiments.py
```

## Kaynaklar

1. OpenStreetMap katkıcıları. https://www.openstreetmap.org/copyright
2. Eclipse SUMO belgeleri. https://sumo.dlr.de/docs/
3. TraCI belgeleri. https://sumo.dlr.de/docs/TraCI.html
4. Apache Kafka belgeleri. https://kafka.apache.org/documentation/
5. Spark Structured Streaming kılavuzu. https://spark.apache.org/docs/latest/streaming/index.html

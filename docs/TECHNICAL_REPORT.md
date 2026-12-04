# Teknik Rapor — Proje 15: Gerçek Zamanlı Akıllı Şehir Veri Platformu (Londra)

## 1. Problem Tanımı ve Amaç

Modern akıllı şehirlerde trafik koridorları, meteoroloji istasyonları, hava kalitesi ölçüm noktaları ve elektrik şebekesi sürekli olarak yüksek hızlı (high-velocity) ve çok kaynaklı (high-variety) zaman serisi verileri üretir. Bu projede, **Londra (Greater London)** için 5 bağımsız resmi açık API'yi (**TfL Unified Road API**, **Open-Meteo Weather**, **Open-Meteo Air Quality**, **Elexon BMRS Live Demand** ve **NESO UK Carbon Intensity — Region 13 London**) tek bir dağıtık akış platformunda birleştiren, uçtan uca Docker ile kapsüllenmiş gerçek zamanlı veri işleme mimarisi geliştirilmiştir.

---

## 2. Araştırma Sorusu: Gerçek Zamanlı Karar Verme ile Batch Analytics Arasındaki Mimari Fark Nedir?

Geleneksel **Batch Analytics** mimarilerinde veri önce disk tabanlı bir veri gölüne (Data Lake — CSV/Parquet) biriktirilir ve belirli aralıklarla toplu olarak sorgulanır. **Gerçek Zamanlı Streaming** mimarisinde ise veri hareket halindeyken (data in motion) mesaj kuyruğu (**Apache Kafka**) üzerinden **Apache Spark Structured Streaming** motoruna aktarılır ve saniye mertebesinde aksiyon üretilir.

| Mimari Boyut | Streaming (Gerçek Zamanlı Karar) | Batch Analytics (Toplu Analiz) |
| :--- | :--- | :--- |
| **Gecikme (Latency)** | Milisaniye – birkaç saniye | Dakika – saat – gün |
| **Veri Yapısı** | Sınırsız olay akışı (Unbounded Stream) | Sınırlı dosya/tablo kümeleri (Bounded Dataset) |
| **Taşıma & Arabellek** | Apache Kafka (bölümlenmiş dağıtık log) | Nesne/dosya depolama (Parquet / CSV) |
| **Durum & Pencereleme** | Kayan pencere (IQR belleği) + Durumlu Olay Motoru + Broadcast Join | Tam tarama veya partition bazlı sorgu |
| **Çıkış Hedefi (Sink)** | Düşük gecikmeli Redis Pub/Sub -> WebSocket UI | Analitik raporlar, uzun dönem kapasite planlama |
| **Temel Trade-off** | Çok düşük gecikme, sürekli çalışma maliyeti | Yüksek toplu verimlilik, geç farkındalık |

### Akıllı Şehir İçin Sonuç: Çift Yollu Mimari (Dual-Path / Lambda)
Spark Structured Streaming bu platformda hem **Hot Path (Redis -> Canlı Dashboard)** hem de **Cold Path (Parquet & CSV Data Lake)** beslemesi yapar. TfL koridorlarındaki ani sıkışıklıklar, hava kirliliği pikleri veya şebeke yük sıçramaları için **Streaming** zorunludur; uzun dönemli planlama ve arşiv analitiği için ise sütunsal **Parquet** üzerinde **Batch Analytics** çok daha ekonomiktir.

---

## 3. Mimari Tasarım ve İleri Analitik İşlemler

1. **Bölgesel TfL Koridor Eşleştirmesi ve Resmi Londra API'leri:**
   - 32 tekil Londra bölgesi (Greater London'ın tüm 32 borough'su: `Westminster`, `Tower Hamlets`, `Camden`, `Kensington`, `Islington`, `Southwark`, `Lambeth`, `Newham`, `Croydon`, `Hackney`, `Greenwich`, `Hammersmith`, `Wandsworth`, `Barnet`, `Ealing`, `Hounslow`, `Brent`, `Enfield`, `Hillingdon`, `Bromley`, `Lewisham`, `Haringey`, `Redbridge`, `Waltham Forest`, `Merton`, `Richmond`, `Kingston`, `Sutton`, `Harrow`, `Barking`, `Bexley`, `Havering`) gerçek TfL ana yollarıyla (`City Route`, `Blackwall Tunnel`, `A2`, `A4`, `A23`, `A406`, `A205` vb.) ve Londra yerel saatine (`Europe/London`) bağlı gün içi yoğunluk eğrisiyle eşleştirilir.
   - Open-Meteo Forecast ve Air Quality API'leri çoklu koordinat (batch) sorgusuyla 32 Londra bölgesinin her biri için kendi koordinatından canlı hava durumu ve Avrupa AQI (EAQI) ölçümlerini çeker.
   - Elexon BMRS 5 dakikalık BK ulusal elektrik yükünün Londra metropol payı (%14) bölge ağırlıklarına göre dağıtılır ve NESO Londra Bölge 13 canlı karbon yoğunluğu (`gCO₂/kWh`) ile zenginleştirilir.
2. **Spark Structured Streaming + Broadcast Join:**
   - Kafka'daki 4 topic'ten (`smartcity.traffic`, `smartcity.weather`, `smartcity.air_quality`, `smartcity.energy`) gelen akış, [london_districts.json](../data/metadata/london_districts.json) metaverisiyle shuffle oluşturmadan **Broadcast Join** üzerinden zenginleştirilir.
3. **İstatistiksel (IQR — Tukey Fences) Anomali Tespiti ve Durumlu Olay Yönetimi:**
   - **Kayan Pencere Çeyrekler Açıklığı (`AdaptiveAnomalyDetector`):** Sabit eşikler veya Z-Score yerine her `(bölge, alan)` çifti için son **40** gözlemden oluşan sınırlı bir kayan pencere (en az **8** örnek ısınma süresi, azami **384** durum anahtarı) üzerinde doğrusal interpolasyonla $Q_1$ (25. yüzdelik), $Q_3$ (75. yüzdelik) ve normal merkez olarak *midhinge* $\frac{Q_1 + Q_3}{2}$ hesaplanır. Düz/sabit dağılımlarda yanlış pozitifleri önlemek için alan bazlı minimum alt sınırla etkin çeyrekler açıklığı $\text{IQR}_{\text{eff}} = \max(Q_3 - Q_1,\ \text{min\_iqr})$ tanımlanır; **Uyarı (Warning)** için $1.5 \times \text{IQR}_{\text{eff}}$, **Kritik (Critical)** için $3.0 \times \text{IQR}_{\text{eff}}$ Tukey çitleri uygulanır.
   - **Alan Bazlı Yön ve `min_iqr` Konfigürasyonu:**
     - *Trafik (Ortalama Hız):* Tek yönlü alt kuyruk ($v < Q_1 - k \cdot \text{IQR}_{\text{eff}}$), `min_iqr = 2.0 km/s`; bölgede aktif TfL yol aksaması varsa baz pencere dondurulur (`freeze_baseline=True`) ve aksama normalleşmez.
     - *Hava Kalitesi (AQI):* Tek yönlü üst kuyruk ($v > Q_3 + k \cdot \text{IQR}_{\text{eff}}$), `min_iqr = 6.0 puan`.
     - *Hava Durumu (Sıcaklık & Rüzgar):* Sıcaklık çift yönlü (`min_iqr = 1.5 °C`), rüzgar hızı üst kuyruk (`min_iqr = 2.0 m/s` / `7.2 km/s`) olarak ayrı pencerelerde izlenir ve en şiddetli/yüksek sapmalı metrik raporlanır.
     - *Enerji Yükü (MW):* Çift yönlü, bölgesel beklenen yüke uyarlanan dinamik alt sınır `min_iqr = max(5.0, ref_mw × 0.06)`.
   - **Rejim Kayması Adaptasyonu ve Kirlenme Koruması:** Enjekte edilen test anomalileri veya dondurulmuş baz pencereleri pencere geçmişini kirletmez (`skip_update`). Doğal ve kalıcı rejim değişikliklerinde aynı yönde ardışık **4** sapmadan sonra yeni değerler pencereye yumuşak şekilde eklenir; sapma ardışık **7** mikro-batch sürerse pencere yeni normal rejime uyarlanır.
   - **Durumlu Olay Yaşam Döngüsü ve Histerezis (`AnomalyEngine`):** Tekrarlı uyarı kartı üretimi yerine her aktif anomali tekil bir olay (*incident*) olarak izlenir; süre, tepe değer ve tekrar sayısı yerinde güncellenir. Şiddet yükseltme (`warning -> critical`) anında yapılırken, şiddet düşürme (`critical -> warning`) ve otomatik kapanma (`resolved`) salınımı (flapping) önlemek için ardışık **3** mikro-batch histerezis (veya **180 sn** gözlemlenmeme zaman aşımı) ile gerçekleştirilir.
   - **Çapraz-Alan Bileşik Korelasyon:** Aynı ilçede birden fazla alanda eşzamanlı anomali tespit edildiğinde otomatik bileşik olaylar (`composite`) üretilir: *Hava + Trafik*, *Trafik + Hava Kalitesi*, *Hava + Enerji Yükü* ve *3+ alanda eşzamanlı Çoklu Altyapı Baskısı* (`critical`). Pencere geçmişi ve olay durumu yeniden başlatmalara karşı Redis ve MSSQL üzerinde kalıcı olarak saklanır.

---

## 4. Deneysel Sonuçlar ve Teknik Yorumlar

Aşağıdaki tüm nicel sonuçlar Docker ortamında (`docker compose --profile benchmark run --rm benchmark`) **Apache Spark 3.5.3 + Apache Kafka 3.8.0 (KRaft)** üzerinde Londra veri şeması ile doğrudan ölçülmüştür.

### 4.1. Veri Büyüklüğü ve Format Karşılaştırması (100K / 1M / 5M Kayıt — CSV vs Parquet)

| Veri Büyüklüğü | CSV Disk (MB) | Parquet Disk (MB) | Disk Tasarrufu | CSV Sorgu (sn) | Parquet Sorgu (sn) | Sorgu Hızlanması |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: |
| **100K Kayıt** | 7.70 | 1.78 | **%76.9** | 2.313 | 1.045 | **2.21x** |
| **1M Kayıt** | 78.00 | 14.16 | **%81.8** | 0.697 | 0.534 | **1.31x** |
| **5M Kayıt** | 394.27 | 67.17 | **%83.0** | 2.235 | 0.707 | **3.16x** |

*Ölçülen sorgu yükü: Alan/değer filtreleme + 32 Londra bölgesi metaverisiyle `Broadcast Join` + `groupBy(district_name, zone_type, domain)` toplulaştırması (`count`, `avg`, `max`, `stddev`).*

- **Neden Parquet Diskte %77–%83 Daha Küçüktür?**
  Parquet sütunsal (columnar) depolama, sözlük kodlaması (Dictionary Encoding), RLE ve **Snappy** sıkıştırmasını birleştirir. 5M kayıtta CSV `394.27 MB` yer kaplarken Parquet yalnızca `67.17 MB` ile **%83.0** disk tasarrufu sağlamıştır.
- **Neden 5M Kayıtta Parquet Sorgusu 3.16x Daha Hızlıdır?**
  **Column Pruning** (kullanılmayan sütunların okunmaması), **Predicate Pushdown** (row-group istatistikleriyle blok atlama) ve ikili (binary) veri temsili sayesinde 5 milyon kayıt yalnızca **0.707 saniyede** analiz edilmiştir.

![CSV vs Parquet Performans Grafiği](../benchmarks/results/charts/csv_vs_parquet_performance.png)

### 4.2. Farklı Event Hızlarında Gerçek Zamanlı Streaming Performansı (100 / 500 / 2.000 ev/sn)

| Hedef Event Hızı | Ölçülen Throughput (ev/sn) | p50 Gecikme (ms) | p95 Gecikme (ms) | Ort. Spark Micro-Batch (ms) |
| :--- | :---: | :---: | :---: | :---: |
| **100 ev/sn** (Düşük) | **99.6** | 1027.8 | 1898.2 | 1624.7 |
| **500 ev/sn** (Orta) | **499.7** | 1070.1 | 2072.1 | 1189.4 |
| **2.000 ev/sn** (Yüksek) | **1988.2** | 1048.4 | 1957.7 | 1203.9 |

- **Neden 20x Hız Artışında Gecikme Bozulmadı?**
  Spark Structured Streaming 2 saniyelik mikro-batch tetikleyicisi (`trigger=2s`) ile çalıştığından medyan bekleme süresi $\approx 1000\text{ ms}$, p95 ise $\approx 2000\text{ ms}$ bandında sabit kalır. `2.000 ev/sn` hızında dahi Spark mikro-batch süresi `~1.2 sn` ile 2 sn bütçesinin altında kalarak sıfır kuyruk birikmesiyle (`1988.2 ev/sn`) doğrusal ölçeklenmiştir.

![Streaming Hız Ölçekleme Grafiği](../benchmarks/results/charts/streaming_rate_scaling.png)

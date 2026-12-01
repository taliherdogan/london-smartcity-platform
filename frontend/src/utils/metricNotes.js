export const DOMAIN_INFO_NOTES = {
  traffic: {
    title: 'Trafik Akışı Nasıl Okunur?',
    description:
      'TfL’nin izlediği 24 ana arter koridoru üzerinden 32 Londra ilçesi için hesaplanan anlık ortalama araç hızıdır. Yüksek hız daha akıcı trafiği gösterir.',
    scale: [
      { label: 'Akıcı', range: '32+ km/s', dot: 'bg-emerald-500' },
      { label: 'Orta Akış', range: '22 – 31 km/s', dot: 'bg-blue-500' },
      { label: 'Yoğun', range: '14 – 21 km/s', dot: 'bg-amber-500' },
      { label: 'Çok Yoğun', range: '< 14 km/s', dot: 'bg-rose-500' },
    ],
    details: [
      {
        term: 'Yoğunluk (%)',
        text: 'Yolların serbest akış hızına kıyasla ne kadar yavaşladığını gösterir.',
      },
      {
        term: 'Yolda Gecikme',
        text: 'Aktif yol çalışması, kaza veya aksaklık bildirilen koridor sayısıdır.',
      },
    ],
  },
  weather: {
    title: 'Hava Durumu Nasıl Okunur?',
    description:
      'Londra genelindeki anlık ortalama hava sıcaklığı, bağıl nem ve rüzgar hızı ölçümlerini özetler.',
    scale: [
      { label: 'Soğuk', range: '≤ 4 °C', dot: 'bg-blue-500' },
      { label: 'Serin', range: '5 – 13 °C', dot: 'bg-cyan-500' },
      { label: 'Ilık', range: '14 – 23 °C', dot: 'bg-emerald-500' },
      { label: 'Sıcak', range: '24+ °C', dot: 'bg-orange-500' },
    ],
    details: [
      {
        term: 'Nem (%)',
        text: 'Havadaki bağıl nem oranıdır; %40–%60 arası en konforlu aralıktır.',
      },
      {
        term: 'Rüzgar (km/s)',
        text: 'Anlık rüzgar hızını gösterir (m/s ölçümü km/s birimine çevrilir).',
      },
    ],
  },
  air_quality: {
    title: 'Hava Kalitesi (US EPA AQI)',
    description:
      'ABD Çevre Koruma Ajansı (US EPA AQI) standardına göre 4 canlı kirletici kriterinden (PM2.5, PM10, NO₂, O₃) hesaplanır. En yüksek alt indekse sahip kirletici genel skoru belirler; düşük puan daha temiz hava anlamına gelir.',
    scale: [
      { label: 'İyi', range: '0 – 50 puan', dot: 'bg-emerald-600' },
      { label: 'Orta', range: '51 – 100 puan', dot: 'bg-amber-500' },
      { label: 'Hassas', range: '101 – 150 puan', dot: 'bg-orange-500' },
      { label: 'Sağlıksız', range: '151 – 200 puan', dot: 'bg-rose-500' },
      { label: 'Çok Sağlıksız', range: '201+ puan', dot: 'bg-rose-700' },
    ],
    details: [
      {
        term: 'PM2.5 (İnce Toz)',
        text: '2.5 mikrondan küçük solunabilir partikül yoğunluğudur (µg/m³).',
      },
      {
        term: 'PM10 (Toz Oranı)',
        text: '10 mikrondan küçük genel toz ve partikül yoğunluğudur (µg/m³).',
      },
      {
        term: 'NO₂ (Azot Dioksit)',
        text: 'Özellikle trafik ve yakıt kaynaklı gaz kirleticidir (µg/m³). Yüksek düzeyde solunum yolu riskini artırır.',
      },
      {
        term: 'O₃ (Ozon)',
        text: 'Yer seviyesi ozon yoğunluğudur (µg/m³). Solunum yolu hassasiyetini ve boğaz tahrişini artırabilir.',
      },
    ],
  },
  energy: {
    title: 'Bölgesel Enerji Yükü',
    description:
      'Londra bölgelerinin anlık ortalama elektrik tüketim yükünü Megawatt (MW) cinsinden gösterir.',
    scale: [
      { label: 'Dengeli', range: '< 130 MW', dot: 'bg-emerald-500' },
      { label: 'Normal Yük', range: '130 – 194 MW', dot: 'bg-amber-500' },
      { label: 'Yüksek Yük', range: '195+ MW', dot: 'bg-orange-500' },
    ],
    details: [
      {
        term: 'Yenilenebilir (%)',
        text: 'Şebekedeki elektriğin rüzgar, güneş ve hidro gibi temiz kaynaklardan karşılanan payıdır.',
      },
      {
        term: 'Karbon (g)',
        text: 'Üretilen her kWh elektrik başına salınan CO₂ miktarıdır (g CO₂/kWh). Düşük değer daha temiz üretim demektir.',
      },
    ],
  },
}

export const TELEMETRY_INFO_NOTES = {
  throughput: {
    title: 'Anlık Veri Akışı',
    description:
      'Saniye başına Kafka veri hattına üretilen ve işlenen toplam sensör kaydı sayısıdır (kayıt/sn).',
  },
  latency: {
    title: 'Ortalama Yanıt Süresi (P50)',
    description:
      'Verinin üretilmesinden canlı ekrana ulaşmasına kadar geçen medyan gecikme süresidir (milisaniye).',
  },
  sparkBatch: {
    title: 'Veri İşleme Süresi',
    description:
      'Apache Spark Streaming’in bir mikro-parti (micro-batch) veriyi analiz edip kaydetme süresidir.',
    details: [
      {
        term: 'Stabil / Yoğun',
        text: 'İşleme süresi akış hızına yetişiyorsa sistem stabil durumdadır.',
      },
    ],
  },
  cumulativeEvents: {
    title: 'Toplam İşlenen Kayıt',
    description:
      'Sistem başlatıldığından bu yana analiz hattından geçen toplam sensör ölçüm kaydı sayısıdır.',
  },
}

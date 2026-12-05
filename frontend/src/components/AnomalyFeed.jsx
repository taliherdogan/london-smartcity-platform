import React, { memo, useCallback, useEffect, useMemo, useRef, useState } from 'react'
import {
  AlertTriangle,
  ArrowDownRight,
  ArrowUpRight,
  CheckCircle2,
  ChevronDown,
  Clock,
  CloudLightning,
  FlaskConical,
  GitMerge,
  HelpCircle,
  Info,
  Route,
  ShieldAlert,
  ShieldCheck,
  Sparkles,
  TrafficCone,
  Wind,
  Zap,
} from 'lucide-react'
import { formatInt, formatTime } from '../utils/format'
import TestAnomalyPanel from './TestAnomalyPanel'

const DOMAIN_META = {
  composite: {
    label: 'Çoklu Etki',
    unit: 'alan',
    icon: GitMerge,
    iconBox: 'bg-indigo-50 text-indigo-600 ring-1 ring-indigo-200/80',
    pill: 'bg-indigo-50 text-indigo-700 ring-1 ring-indigo-200/70',
    filterActive: 'bg-indigo-600 text-white shadow-sm',
    filterIdle: 'bg-indigo-50/80 text-indigo-700 ring-1 ring-indigo-200/60 hover:bg-indigo-100/80',
  },
  traffic: {
    label: 'Trafik',
    unit: 'km/s',
    icon: TrafficCone,
    iconBox: 'bg-blue-50 text-blue-600 ring-1 ring-blue-200/80',
    pill: 'bg-blue-50 text-blue-700 ring-1 ring-blue-200/70',
    filterActive: 'bg-blue-600 text-white shadow-sm',
    filterIdle: 'bg-blue-50/80 text-blue-700 ring-1 ring-blue-200/60 hover:bg-blue-100/80',
  },
  weather: {
    label: 'Hava Durumu',
    unit: '°C',
    icon: CloudLightning,
    iconBox: 'bg-cyan-50 text-cyan-600 ring-1 ring-cyan-200/80',
    pill: 'bg-cyan-50 text-cyan-700 ring-1 ring-cyan-200/70',
    filterActive: 'bg-cyan-600 text-white shadow-sm',
    filterIdle: 'bg-cyan-50/80 text-cyan-700 ring-1 ring-cyan-200/60 hover:bg-cyan-100/80',
  },
  air_quality: {
    label: 'Hava Kalitesi',
    unit: 'puan',
    icon: Wind,
    iconBox: 'bg-emerald-50 text-emerald-600 ring-1 ring-emerald-200/80',
    pill: 'bg-emerald-50 text-emerald-700 ring-1 ring-emerald-200/70',
    filterActive: 'bg-emerald-600 text-white shadow-sm',
    filterIdle: 'bg-emerald-50/80 text-emerald-700 ring-1 ring-emerald-200/60 hover:bg-emerald-100/80',
  },
  energy: {
    label: 'Enerji',
    unit: 'MW',
    icon: Zap,
    iconBox: 'bg-amber-50 text-amber-600 ring-1 ring-amber-200/80',
    pill: 'bg-amber-50 text-amber-800 ring-1 ring-amber-200/70',
    filterActive: 'bg-amber-600 text-white shadow-sm',
    filterIdle: 'bg-amber-50/80 text-amber-800 ring-1 ring-amber-200/60 hover:bg-amber-100/80',
  },
}

const DOMAIN_ORDER = ['composite', 'traffic', 'weather', 'air_quality', 'energy']

function formatRelativeTime(timestamp, nowMs) {
  if (!timestamp) return ''
  const tsMs = Date.parse(timestamp)
  if (!Number.isFinite(tsMs)) return ''
  const diffSec = Math.max(0, Math.floor((nowMs - tsMs) / 1000))
  if (diffSec < 5) return 'az önce'
  if (diffSec < 60) return `${diffSec} sn önce`
  const mins = Math.floor(diffSec / 60)
  if (mins < 60) return `${mins} dk önce`
  return formatTime(tsMs)
}

function formatDuration(seconds) {
  const sec = Math.max(0, Math.round(Number(seconds) || 0))
  if (sec < 60) return `${sec} sn`
  const mins = Math.floor(sec / 60)
  const remSec = sec % 60
  if (mins < 60) return remSec > 0 ? `${mins} dk ${remSec} sn` : `${mins} dk`
  const hrs = Math.floor(mins / 60)
  const remMin = mins % 60
  return remMin > 0 ? `${hrs} sa ${remMin} dk` : `${hrs} sa`
}

function formatCleanValue(val, domain) {
  if (val == null || val === '') return '—'
  const num = Number(val)
  if (!Number.isFinite(num)) return val
  if (domain === 'energy') return formatInt(num)
  if (domain === 'air_quality') return Math.round(num).toString()
  if (domain === 'composite' && Number.isInteger(num)) return num.toString()
  return num.toFixed(1)
}

function getComparisonInfo(al) {
  const val = al.value == null || al.value === '' ? NaN : Number(al.value)
  const base = al.baseline_value == null || al.baseline_value === '' ? NaN : Number(al.baseline_value)
  if (!Number.isFinite(val) || !Number.isFinite(base) || base <= 0) {
    return {
      text: 'Sınır aşıldı',
      detailText: 'Güvenlik sınırı aşıldı',
      dir: al.direction === 'low' ? 'down' : 'up',
      fillPct: 78,
      basePct: 55,
    }
  }

  const ratio = val / base
  const pctDiff = Math.round(Math.abs(((val - base) / base) * 100))
  const isLower = val < base

  const isTempAlert =
    al.domain === 'weather' && al.unit !== 'm/s' && al.metric_label !== 'Rüzgar Hızı'

  let text = 'Ani değişim'
  let detailText = 'Ani değişim tespit edildi'
  if (al.domain === 'composite' && al.unit === 'alan') {
    text = `${Math.round(val)} alan aynı anda`
    detailText = `${Math.round(val)} alanda eşzamanlı sorun`
  } else if (isTempAlert) {
    const absDeg = Math.abs(val - base).toFixed(1)
    text = isLower ? `-${absDeg} °C` : `+${absDeg} °C`
    detailText = isLower ? `Normalden ${absDeg} °C daha soğuk` : `Normalden ${absDeg} °C daha sıcak`
  } else if ((al.domain === 'traffic' || al.unit === 'km/s') && isLower && pctDiff >= 2) {
    text = `%${pctDiff} daha yavaş`
    detailText = `Normalden %${pctDiff} daha yavaş`
  } else if (!isLower && ratio >= 1.8) {
    text = `Normalin ${ratio.toFixed(1)} katı`
    detailText = `Normalin ${ratio.toFixed(1)} katı`
  } else if (!isLower && pctDiff >= 2) {
    text = `%${pctDiff} yüksek`
    detailText = `Normalden %${pctDiff} yüksek`
  } else if (isLower && pctDiff >= 2) {
    text = `%${pctDiff} düşük`
    detailText = `Normalden %${pctDiff} düşük`
  } else {
    text = 'Sınırda'
    detailText = 'Sınır değerine ulaştı'
  }

  const scaleMax = Math.max(val, base) * 1.15
  const fillPct = Math.max(10, Math.min(96, Math.round((val / scaleMax) * 100)))
  const basePct = Math.max(12, Math.min(92, Math.round((base / scaleMax) * 100)))

  return {
    text,
    detailText,
    dir: isLower ? 'down' : 'up',
    fillPct,
    basePct,
  }
}

function getReadableMethodText(al) {
  const raw = String(al.method || '').trim()
  if (al.domain === 'composite' || /çapraz|korelasyon/i.test(raw)) {
    return 'Birden fazla alanda eşzamanlı etki'
  }
  if (!raw) return 'Çeyrekler Açıklığı (IQR)'
  if (/çeyrekler|iqr/i.test(raw)) {
    return 'Çeyrekler Açıklığı (IQR) ile tespit edildi'
  }
  return raw
}

function getReadableThresholdInfo(al) {
  if (al.domain === 'traffic') {
    return {
      warning: 'Q1 − 1.5×IQR altına düşerse',
      critical: 'Q1 − 3.0×IQR altına düşerse',
    }
  }
  if (al.domain === 'air_quality') {
    return {
      warning: 'Q3 + 1.5×IQR üzerine çıkarsa',
      critical: 'Q3 + 3.0×IQR üzerine çıkarsa',
    }
  }
  if (al.domain === 'energy') {
    return {
      warning: '1.5×IQR sınırını aşarsa',
      critical: '3.0×IQR sınırını aşarsa',
    }
  }
  if (al.domain === 'weather') {
    const isWind =
      al.metric_label === 'Rüzgar Hızı' || al.unit === 'km/s' || al.unit === 'm/s'
    if (isWind) {
      return {
        warning: 'Q3 + 1.5×IQR üzerine çıkarsa',
        critical: 'Q3 + 3.0×IQR üzerine çıkarsa',
      }
    }
    return {
      warning: '1.5×IQR sınırını aşarsa',
      critical: '3.0×IQR sınırını aşarsa',
    }
  }
  if (al.domain === 'composite') {
    if (al.correlation_rule === 'multi_domain_stress') {
      return { note: 'Aynı ilçede 3 veya daha fazla alanda eşzamanlı sorun' }
    }
    if (al.correlation_rule === 'weather_traffic') {
      return { note: 'Olumsuz hava ve trafik yavaşlaması aynı anda' }
    }
    if (al.correlation_rule === 'traffic_air_quality') {
      return { note: 'Yoğun trafik ve yüksek hava kirliliği aynı anda' }
    }
    if (al.correlation_rule === 'weather_energy') {
      return { note: 'Hava durumu ve enerji yükü sapması aynı anda' }
    }
    if (al.correlation_rule === 'weather_air_quality') {
      return { note: 'Hava durumu sapması ve yüksek hava kirliliği aynı anda' }
    }
    if (al.correlation_rule === 'traffic_energy') {
      return { note: 'Trafik yavaşlaması ve enerji yükü sapması aynı anda' }
    }
    if (al.correlation_rule === 'air_quality_energy') {
      return { note: 'Yüksek hava kirliliği ve enerji yükü sapması aynı anda' }
    }
  }
  if (al.threshold_label && !String(al.threshold_label).includes('σ')) {
    return { note: String(al.threshold_label) }
  }
  return null
}

function getMetricDisplayName(al) {
  if (al.metric_label) return al.metric_label
  if (al.domain === 'traffic') return 'Ortalama Hız'
  if (al.domain === 'air_quality') return 'Hava Kalitesi'
  if (al.domain === 'energy') return 'Enerji Yükü'
  if (al.domain === 'composite') return 'Eşzamanlı Etki'
  if (al.domain === 'weather') {
    return al.unit === 'm/s' || al.unit === 'km/s' ? 'Rüzgar Hızı' : 'Sıcaklık'
  }
  return 'Ölçüm'
}

function getReadableBaselineLabel(al) {
  const raw = (al.baseline_label || '').trim()
  if (
    !raw ||
    /iqr|normal merkezi|ewma|adaptif|medyan|londra|son 60 sn|son 1 dakika|beklenen normal|normal değer/i.test(
      raw
    )
  ) {
    if (al.domain === 'traffic') return 'Normal Hız'
    if (al.domain === 'air_quality') return 'Normal Seviye'
    if (al.domain === 'energy') return 'Normal Yük'
    if (al.domain === 'composite') return 'Normal Düzey'
    if (al.domain === 'weather') {
      return al.unit === 'm/s' || al.unit === 'km/s' || al.metric_label === 'Rüzgar Hızı'
        ? 'Normal Rüzgar'
        : 'Normal Sıcaklık'
    }
    return 'Normal Değer'
  }
  return raw
}

function getPlainSummary(al) {
  let msg = (al.message || '').trim()
  if (!msg) return ''

  // Strip statistical jargon like "(Sapma: +3.4σ)" or "(Z-Score: -4.1σ)" from the main card
  msg = msg
    .replace(/\s*\((?:Sapma|Z-Score):\s*[+-]?[\d.,]+σ?\)\s*/gi, ' ')
    .replace(/\badaptif normalin\b/gi, 'normal seyrinin')
    .replace(/\s*\(Hız:\s*[\d.,]+\s*km\/s\)\s*$/i, '')
    .replace(/\s*\(Ortalama:\s*[\d.,]+\s*[^)]+\)\s*$/i, '')
    .replace(/\s*\([\d.,]+\s*(?:MW|°C|km\/s|m\/s|puan)\)\s*$/i, '')
    .replace(/\s{2,}/g, ' ')
    .trim()

  // Upgrade legacy Z-Score wording on previously cached/resolved alerts
  if (/son 1 dakikalık ortalamanın (üzerine çıktı|altına düştü)/i.test(msg)) {
    const isUp = /üzerine çıktı/i.test(msg)
    const mName = getMetricDisplayName(al)
    return isUp
      ? `${mName} olağan seyrinin üzerine çıkarak ani yükseldi`
      : `${mName} olağan seyrinin altına inerek ani düştü`
  }

  // For messages like "Ortalama Hız normalin altına düştü: 19.5 km/s"
  msg = msg.replace(/:\s*[\d.,]+\s*(?:km\/s|MW|°C|m\/s|puan)\s*$/i, '').trim()

  return msg
}

function getMeasuredMetricsText(al) {
  if (al.domain === 'traffic') return 'Ortalama Hız (km/s)'
  if (al.domain === 'air_quality') return 'Hava Kalitesi Puanı (İnce Toz, NO₂, Ozon)'
  if (al.domain === 'weather') return 'Sıcaklık (°C), Rüzgar Hızı (km/s)'
  if (al.domain === 'energy') return 'Bölgesel Elektrik Yükü (MW)'
  if (al.domain === 'composite') {
    const rel = Array.isArray(al.related_domains) ? al.related_domains : []
    const names = rel.map((d) => DOMAIN_META[d]?.label).filter(Boolean)
    return names.length > 0 ? names.join(', ') : getMetricDisplayName(al)
  }
  return getMetricDisplayName(al)
}

function getAlertKey(al) {
  return (
    al.alert_id ||
    `${al.district_id || 'unknown'}-${al.domain || 'unknown'}-${al.started_at || al.timestamp || ''}`
  )
}

function getResolvedSortMs(al) {
  const raw = al?.resolved_at || al?.last_seen_at || al?.timestamp || ''
  const ms = Date.parse(raw)
  return Number.isFinite(ms) ? ms : 0
}

function useAnimatedNumber(targetValue, duration = 380) {
  const isEmpty = targetValue == null || targetValue === ''
  const numericTarget = isEmpty ? NaN : Number(targetValue)
  const isNumeric = Number.isFinite(numericTarget)
  const [display, setDisplay] = useState(isNumeric ? numericTarget : targetValue)
  const prevRef = useRef(isNumeric ? numericTarget : targetValue)

  useEffect(() => {
    if (!isNumeric) {
      setDisplay(targetValue)
      prevRef.current = targetValue
      return undefined
    }
    const startVal = Number(prevRef.current)
    if (!Number.isFinite(startVal) || Math.abs(numericTarget - startVal) < 0.01) {
      setDisplay(numericTarget)
      prevRef.current = numericTarget
      return undefined
    }

    let rafId = null
    const startTime = performance.now()
    const step = (now) => {
      const progress = Math.min(1, (now - startTime) / duration)
      const eased = 1 - Math.pow(1 - progress, 3)
      const current = startVal + (numericTarget - startVal) * eased
      setDisplay(current)
      if (progress < 1) {
        rafId = requestAnimationFrame(step)
      } else {
        prevRef.current = numericTarget
      }
    }
    rafId = requestAnimationFrame(step)
    return () => {
      if (rafId !== null) cancelAnimationFrame(rafId)
      prevRef.current = numericTarget
    }
  }, [isNumeric, numericTarget, targetValue, duration])

  return display
}

const AnomalyCard = memo(function AnomalyCard({ al, alertKey, nowMs, isExpanded, onToggle }) {
  const isResolved = al.status === 'resolved'
  const isComposite = al.domain === 'composite'
  const isCritical = !isResolved && al.severity === 'critical'

  const dMeta = DOMAIN_META[al.domain] || DOMAIN_META.traffic
  const DomainIcon = dMeta.icon
  const startedTime = formatTime(al.started_at || al.timestamp)
  const resolvedTime = al.resolved_at ? formatTime(al.resolved_at) : ''
  const relTime = formatRelativeTime(al.resolved_at || al.last_seen_at || al.timestamp, nowMs)

  const rawUnit = al.unit || dMeta.unit
  const isLegacyWindMs = al.domain === 'weather' && rawUnit === 'm/s'
  const unit =
    rawUnit === 'AQI' || al.domain === 'air_quality'
      ? 'puan'
      : isLegacyWindMs
        ? 'km/s'
        : rawUnit

  const displayValue = isLegacyWindMs ? Number(al.value) * 3.6 : al.value
  const animatedDisplayValue = useAnimatedNumber(displayValue)

  const [isValueFlashing, setIsValueFlashing] = useState(false)
  const lastRawValueRef = useRef(displayValue)

  useEffect(() => {
    if (isResolved) return undefined
    if (lastRawValueRef.current !== displayValue) {
      lastRawValueRef.current = displayValue
      setIsValueFlashing(true)
      const t = setTimeout(() => setIsValueFlashing(false), 520)
      return () => clearTimeout(t)
    }
    return undefined
  }, [displayValue, isResolved])

  const hasBaseline = al.baseline_value !== undefined && al.baseline_value !== null
  const displayBaseline =
    hasBaseline && isLegacyWindMs ? Number(al.baseline_value) * 3.6 : al.baseline_value
  const baselineLabel = getReadableBaselineLabel(al)
  const metricName = getMetricDisplayName(al)
  const comp = getComparisonInfo(
    isLegacyWindMs ? { ...al, value: displayValue, baseline_value: displayBaseline } : al
  )
  const DirIcon = comp.dir === 'down' ? ArrowDownRight : ArrowUpRight

  const liveDurationSec = useMemo(() => {
    if (isResolved) return Number(al.duration_sec) || 0
    const startMs = Date.parse(al.started_at || al.timestamp || '')
    if (Number.isFinite(startMs)) {
      return Math.max(Number(al.duration_sec) || 0, Math.floor((nowMs - startMs) / 1000))
    }
    return Number(al.duration_sec) || 0
  }, [al.duration_sec, al.started_at, al.timestamp, isResolved, nowMs])

  const cardClass = isResolved
    ? 'border-emerald-200/85 border-l-emerald-500 bg-gradient-to-r from-emerald-50/40 via-white to-white hover:border-emerald-300 hover:shadow-emerald-500/10'
    : isCritical
      ? 'anomaly-live-rose border-rose-300/90 border-l-rose-600 bg-gradient-to-r from-rose-50/45 via-white to-white hover:border-rose-400'
      : isComposite
        ? 'anomaly-live-indigo border-indigo-200/90 border-l-indigo-600 bg-gradient-to-r from-indigo-50/40 via-white to-white hover:border-indigo-300'
        : 'anomaly-live-amber border-amber-200/90 border-l-amber-500 bg-gradient-to-r from-amber-50/35 via-white to-white hover:border-amber-300'

  const liveBadgeClass = isCritical
    ? 'bg-rose-50 text-rose-700 ring-rose-200/80'
    : isComposite
      ? 'bg-indigo-50 text-indigo-700 ring-indigo-200/80'
      : 'bg-amber-50 text-amber-800 ring-amber-200/80'

  const liveDotClass = isCritical ? 'bg-rose-500' : isComposite ? 'bg-indigo-500' : 'bg-amber-500'

  const currentBoxToneClass = isResolved
    ? 'bg-white ring-emerald-200/60'
    : isValueFlashing
      ? isCritical
        ? 'bg-rose-50/80 ring-rose-300'
        : isComposite
          ? 'bg-indigo-50/80 ring-indigo-300'
          : 'bg-amber-50/80 ring-amber-300'
      : isCritical
        ? 'bg-white ring-rose-200/70'
        : isComposite
          ? 'bg-white ring-indigo-200/70'
          : 'bg-white ring-amber-200/70'

  const relatedDomains = Array.isArray(al.related_domains) ? al.related_domains : []
  const domainMetrics = isComposite && Array.isArray(al.domain_metrics) ? al.domain_metrics : []
  const affectedRoads = Array.isArray(al.affected_roads)
    ? al.affected_roads.filter(Boolean)
    : []
  const summaryText = getPlainSummary(al)
  const readableMethodText = getReadableMethodText(al)
  const thresholdInfo = getReadableThresholdInfo(al)

  const isMultiDomainCount = isComposite && unit === 'alan'
  const showDeviationBar =
    hasBaseline && !isMultiDomainCount && Number(displayValue) >= 0 && Number(displayBaseline) > 0

  const footerSummary = isResolved
    ? liveDurationSec > 0
      ? `${formatDuration(liveDurationSec)} sürdü`
      : 'Kısa süreli'
    : liveDurationSec >= 5
      ? `${formatDuration(liveDurationSec)} süredir devam ediyor`
      : 'Az önce başladı'

  const formattedMeasured = formatCleanValue(animatedDisplayValue, al.domain)
  const formattedBaseline = hasBaseline ? formatCleanValue(displayBaseline, al.domain) : null

  return (
    <div
      className={`perf-card anomaly-card-enter group rounded-xl border border-l-[3.5px] p-3 transition-all duration-200 hover:-translate-y-0.5 hover:shadow-md ${cardClass}`}
    >
      {/* Top Row: Location + Domain/Severity + Live/Time */}
      <div className="flex items-start justify-between gap-2">
        <div className="flex min-w-0 items-start gap-2.5">
          <span
            className={`mt-0.5 flex h-8 w-8 shrink-0 items-center justify-center rounded-xl transition-transform duration-200 group-hover:scale-105 ${
              !isResolved ? 'anomaly-icon-breathe' : 'group-hover:-rotate-3'
            } ${dMeta.iconBox}`}
          >
            <DomainIcon className="h-4 w-4" />
          </span>
          <div className="min-w-0">
            <div className="flex flex-wrap items-center gap-1.5">
              <span className="truncate text-[13px] font-extrabold leading-snug text-slate-900">
                {al.district_name}
              </span>
            </div>
            <div className="mt-1 flex flex-wrap items-center gap-1.5">
              <span
                className={`inline-flex items-center gap-1 rounded-md px-1.5 py-0.5 text-[10px] font-bold shadow-sm ${
                  isResolved
                    ? 'bg-emerald-500 text-white shadow-emerald-500/20'
                    : isCritical
                      ? 'bg-rose-600 text-white shadow-rose-500/25'
                      : 'bg-amber-500 text-white'
                }`}
              >
                {isResolved ? (
                  <>
                    <CheckCircle2 className="anomaly-check-pop h-2.5 w-2.5" />
                    Normale Döndü
                  </>
                ) : isCritical ? (
                  <>
                    <ShieldAlert className="h-2.5 w-2.5" />
                    Kritik
                  </>
                ) : (
                  <>
                    <AlertTriangle className="h-2.5 w-2.5" />
                    Uyarı
                  </>
                )}
              </span>

              <span className={`inline-block rounded-md px-1.5 py-0.5 text-[10px] font-bold ${dMeta.pill}`}>
                {dMeta.label}
              </span>

              {affectedRoads.map((road) => (
                <span
                  key={road}
                  title={`Etkilenen ana yol: ${road}`}
                  className="inline-flex items-center gap-1 rounded-md bg-slate-100 px-1.5 py-0.5 text-[10px] font-bold text-slate-700 ring-1 ring-slate-200/80"
                >
                  <Route className="h-2.5 w-2.5 text-slate-500" />
                  {road}
                </span>
              ))}

              {al.injected && (
                <span className="inline-flex items-center gap-0.5 rounded-md bg-fuchsia-50 px-1.5 py-0.5 text-[10px] font-bold text-fuchsia-700 ring-1 ring-fuchsia-200/70">
                  <Sparkles className="h-2.5 w-2.5" />
                  Test
                </span>
              )}
            </div>
          </div>
        </div>

        {/* Right Top: Consistent Live / Relative Time Indicator */}
        {isResolved ? (
          <span
            className="inline-flex shrink-0 items-center gap-1 whitespace-nowrap rounded-full bg-emerald-50/90 px-2 py-0.5 text-[10px] font-bold text-emerald-700 ring-1 ring-emerald-200/70"
            title={resolvedTime ? `Normale dönüş saati: ${resolvedTime}` : undefined}
          >
            <Clock className="h-2.5 w-2.5 text-emerald-500" />
            {relTime}
          </span>
        ) : (
          <span
            className={`inline-flex shrink-0 items-center gap-1.5 whitespace-nowrap rounded-full px-2 py-0.5 text-[10px] font-bold ring-1 ${liveBadgeClass}`}
          >
            <span className="relative flex h-2 w-2 items-center justify-center">
              <span className={`live-ping absolute inline-flex h-full w-full rounded-full opacity-75 ${liveDotClass}`} />
              <span className={`relative inline-flex h-1.5 w-1.5 rounded-full ${liveDotClass}`} />
            </span>
            Canlı
          </span>
        )}
      </div>

      {/* Plain-Language 1-Line Summary */}
      {summaryText && (
        <p className="mt-2 text-xs font-medium leading-snug text-slate-700">{summaryText}</p>
      )}

      {/* Composite Related Domain Chips */}
      {isComposite && relatedDomains.length > 0 && (
        <div className="mt-1.5 flex flex-wrap items-center gap-1">
          {relatedDomains.map((rd) => {
            const rm = DOMAIN_META[rd]
            if (!rm) return null
            const RIcon = rm.icon
            return (
              <span
                key={rd}
                className={`inline-flex items-center gap-1 rounded-md px-1.5 py-0.5 text-[10px] font-bold ${rm.pill}`}
              >
                <RIcon className="h-2.5 w-2.5" />
                {rm.label}
              </span>
            )
          })}
        </div>
      )}

      {/* Clean Side-by-Side Comparison Box (Multi-Domain Breakdown for Composite Cards) */}
      {isComposite && domainMetrics.length > 0 ? (
        <div
          className={`mt-2.5 space-y-2 rounded-xl p-2.5 ring-1 transition-colors duration-200 ${
            isResolved
              ? 'bg-emerald-50/35 ring-emerald-200/60 group-hover:bg-emerald-50/55'
              : 'bg-slate-50/90 ring-slate-200/70 group-hover:bg-slate-50'
          }`}
        >
          {domainMetrics.map((dm) => {
            const dmMeta = DOMAIN_META[dm.domain] || DOMAIN_META.traffic
            const DmIcon = dmMeta.icon
            const dmRawUnit = dm.unit || dmMeta.unit
            const dmIsLegacyWindMs = dm.domain === 'weather' && dmRawUnit === 'm/s'
            const dmUnit =
              dmRawUnit === 'AQI' || dm.domain === 'air_quality'
                ? 'puan'
                : dmIsLegacyWindMs
                  ? 'km/s'
                  : dmRawUnit
            const dmVal = dmIsLegacyWindMs ? Number(dm.value) * 3.6 : dm.value
            const dmHasBase = dm.baseline_value !== undefined && dm.baseline_value !== null
            const dmBase =
              dmHasBase && dmIsLegacyWindMs ? Number(dm.baseline_value) * 3.6 : dm.baseline_value
            const dmComp = getComparisonInfo({
              ...dm,
              value: dmVal,
              baseline_value: dmBase,
              unit: dmUnit,
            })
            const DmDirIcon = dmComp.dir === 'down' ? ArrowDownRight : ArrowUpRight
            const dmBaseLabel = getReadableBaselineLabel({ ...dm, unit: dmUnit })
            const dmMetricLabel = getMetricDisplayName({ ...dm, unit: dmUnit })
            const dmShowBar = dmHasBase && Number(dmVal) >= 0 && Number(dmBase) > 0
            const dmIsCritical = !isResolved && dm.severity === 'critical'
            const dmHasSeverity = !isResolved && (dm.severity === 'critical' || dm.severity === 'warning')

            return (
              <div
                key={dm.domain}
                className={`rounded-lg bg-white/90 p-2 ring-1 ${
                  dmIsCritical ? 'ring-rose-200/90' : 'ring-slate-200/70'
                }`}
              >
                <div className="flex items-center justify-between gap-1.5">
                  <span className="inline-flex min-w-0 items-center gap-1.5 text-[10px] font-bold text-slate-700">
                    <span
                      className={`inline-flex h-4 w-4 shrink-0 items-center justify-center rounded ${dmMeta.iconBox}`}
                    >
                      <DmIcon className="h-2.5 w-2.5" />
                    </span>
                    <span className="truncate">
                      {dmMeta.label} · {dmMetricLabel}
                    </span>
                  </span>
                  <div className="flex shrink-0 items-center gap-1">
                    {dmHasSeverity && (
                      <span
                        className={`inline-flex items-center gap-0.5 rounded px-1.5 py-0.5 text-[9px] font-extrabold text-white ${
                          dmIsCritical ? 'bg-rose-600' : 'bg-amber-500'
                        }`}
                      >
                        {dmIsCritical ? 'Kritik' : 'Uyarı'}
                      </span>
                    )}
                    <span
                      className={`inline-flex shrink-0 items-center gap-0.5 rounded-md px-1.5 py-0.5 text-[9px] font-extrabold ${
                        isResolved
                          ? 'bg-teal-100/80 text-teal-800 ring-1 ring-teal-200/70'
                          : dmIsCritical
                            ? 'bg-rose-100 text-rose-700'
                            : 'bg-amber-100 text-amber-800'
                      }`}
                    >
                      <DmDirIcon className="h-2.5 w-2.5" />
                      {dmComp.text}
                    </span>
                  </div>
                </div>

                <div className={`mt-1.5 grid gap-1.5 ${dmHasBase ? 'grid-cols-2' : 'grid-cols-1'}`}>
                  <div
                    className={`rounded-md bg-slate-50/90 px-2 py-1 ring-1 ${
                      isResolved
                        ? 'ring-emerald-200/60'
                        : dmIsCritical
                          ? 'ring-rose-200/80'
                          : 'ring-amber-200/70'
                    }`}
                  >
                    <div className="text-[8px] font-bold uppercase tracking-wide text-slate-400">
                      {isResolved ? 'Olay Anı' : 'Şu An'}
                    </div>
                    <div className="mt-0.5 flex items-baseline gap-1">
                      <strong
                        className={`font-mono text-xs font-extrabold leading-none tabular-nums ${
                          isResolved
                            ? 'text-slate-700'
                            : dmIsCritical
                              ? 'text-rose-700'
                              : 'text-amber-700'
                        }`}
                      >
                        {formatCleanValue(dmVal, dm.domain)}
                      </strong>
                      <span className="text-[9px] font-semibold text-slate-500">{dmUnit}</span>
                    </div>
                  </div>

                  {dmHasBase && (
                    <div
                      className={`rounded-md px-2 py-1 ring-1 ${
                        isResolved
                          ? 'bg-emerald-50/75 ring-emerald-200/80'
                          : 'bg-white ring-slate-200/60'
                      }`}
                    >
                      <div
                        className={`truncate text-[8px] font-bold uppercase tracking-wide ${
                          isResolved ? 'text-emerald-600/90' : 'text-slate-400'
                        }`}
                      >
                        {dmBaseLabel}
                      </div>
                      <div className="mt-0.5 flex items-baseline gap-1">
                        <strong
                          className={`font-mono text-xs font-bold leading-none tabular-nums ${
                            isResolved ? 'text-emerald-700' : 'text-slate-600'
                          }`}
                        >
                          {formatCleanValue(dmBase, dm.domain)}
                        </strong>
                        <span
                          className={`text-[9px] font-semibold ${
                            isResolved ? 'text-emerald-600/80' : 'text-slate-400'
                          }`}
                        >
                          {dmUnit}
                        </span>
                      </div>
                    </div>
                  )}
                </div>

                {dmShowBar && (
                  <div className="mt-1.5">
                    <div className="relative h-1.5 w-full rounded-full bg-slate-200/80">
                      <div
                        className={`h-full rounded-full transition-[width] duration-500 ease-out ${
                          isResolved
                            ? 'bg-gradient-to-r from-emerald-400 to-teal-500'
                            : dmIsCritical
                              ? 'bg-gradient-to-r from-rose-500 to-red-600'
                              : 'bg-gradient-to-r from-amber-500 to-orange-500'
                        }`}
                        style={{ width: `${dmComp.fillPct}%` }}
                      />
                      <div
                        className={`absolute -top-0.5 h-2.5 w-0.5 rounded-full ${
                          isResolved ? 'bg-emerald-700' : 'bg-slate-800'
                        }`}
                        style={{ left: `${dmComp.basePct}%` }}
                        title={`${dmBaseLabel}: ${formatCleanValue(dmBase, dm.domain)} ${dmUnit}`}
                      />
                    </div>
                  </div>
                )}
              </div>
            )
          })}
        </div>
      ) : (
        <div
          className={`mt-2.5 rounded-xl p-2.5 ring-1 transition-colors duration-200 ${
            isResolved
              ? 'bg-emerald-50/35 ring-emerald-200/60 group-hover:bg-emerald-50/55'
              : 'bg-slate-50/90 ring-slate-200/70 group-hover:bg-slate-50'
          }`}
        >
        {/* Metric Context Header + Prominent Delta Badge */}
        <div className="flex items-center justify-between gap-2">
          <span className="truncate text-[10px] font-bold text-slate-500">
            {metricName}
          </span>
          <span
            className={`inline-flex shrink-0 items-center gap-0.5 rounded-md px-1.5 py-0.5 text-[10px] font-extrabold transition-all duration-300 ${
              isResolved
                ? 'bg-teal-100/80 text-teal-800 ring-1 ring-teal-200/70'
                : isCritical
                  ? 'bg-rose-100 text-rose-700'
                  : isComposite
                    ? 'bg-indigo-100 text-indigo-700'
                    : 'bg-amber-100 text-amber-800'
            }`}
          >
            <DirIcon
              className={`h-3 w-3 ${
                comp.dir === 'down' ? 'anomaly-arrow-down' : 'anomaly-arrow-up'
              }`}
            />
            {comp.text}
          </span>
        </div>

        {/* 2-Column Value Readout: Measured vs Normal */}
        <div className={`mt-2 grid gap-2 ${hasBaseline ? 'grid-cols-2' : 'grid-cols-1'}`}>
          <div
            className={`rounded-lg px-2.5 py-1.5 ring-1 transition-colors duration-300 ${currentBoxToneClass}`}
          >
            <div className="flex items-center justify-between gap-1 text-[9px] font-bold uppercase tracking-wide text-slate-400">
              <span>{isResolved ? 'Olay Anı' : 'Şu An'}</span>
              {!isResolved && (
                <span
                  className={`h-1.5 w-1.5 rounded-full transition-opacity duration-300 ${liveDotClass} ${
                    isValueFlashing ? 'opacity-100' : 'opacity-50'
                  }`}
                />
              )}
            </div>
            <div className="mt-0.5 flex items-baseline gap-1">
              <strong
                className={`inline-block font-mono text-sm font-extrabold leading-none tabular-nums transition-colors duration-300 ${
                  isValueFlashing ? 'anomaly-value-flash' : ''
                } ${
                  isResolved
                    ? 'text-slate-700'
                    : isCritical
                      ? 'text-rose-700'
                      : isComposite
                        ? 'text-indigo-700'
                        : 'text-amber-700'
                }`}
              >
                {formattedMeasured}
              </strong>
              <span className="text-[10px] font-semibold text-slate-500">{unit}</span>
            </div>
          </div>

          {hasBaseline && (
            <div
              className={`rounded-lg px-2.5 py-1.5 ring-1 transition-colors duration-200 ${
                isResolved
                  ? 'bg-emerald-50/75 ring-emerald-200/80'
                  : 'bg-white/70 ring-slate-200/60'
              }`}
            >
              <div
                className={`flex items-center justify-between gap-1 truncate text-[9px] font-bold uppercase tracking-wide ${
                  isResolved ? 'text-emerald-600/90' : 'text-slate-400'
                }`}
              >
                <span className="truncate">{baselineLabel}</span>
                {isResolved && <CheckCircle2 className="h-2.5 w-2.5 shrink-0 text-emerald-500" />}
              </div>
              <div className="mt-0.5 flex items-baseline gap-1">
                <strong
                  className={`font-mono text-sm font-bold leading-none tabular-nums ${
                    isResolved ? 'text-emerald-700' : 'text-slate-600'
                  }`}
                >
                  {formattedBaseline}
                </strong>
                <span
                  className={`text-[10px] font-semibold ${
                    isResolved ? 'text-emerald-600/80' : 'text-slate-400'
                  }`}
                >
                  {unit}
                </span>
              </div>
            </div>
          )}
        </div>

        {/* Accurate Visual Comparison Bar */}
        {showDeviationBar && (
          <div className="mt-2.5">
            <div className="relative h-2.5 w-full rounded-full bg-slate-200/80 shadow-inner">
              <div
                className={`relative h-full overflow-hidden rounded-full transition-[width] duration-500 ease-out ${
                  isResolved
                    ? 'anomaly-bar-grow bg-gradient-to-r from-emerald-400 to-teal-500'
                    : isCritical
                      ? 'bg-gradient-to-r from-rose-500 to-red-600'
                      : isComposite
                        ? 'bg-gradient-to-r from-indigo-500 to-blue-500'
                        : 'bg-gradient-to-r from-amber-500 to-orange-500'
                }`}
                style={{ width: `${comp.fillPct}%` }}
              >
                <span className={isResolved ? 'anomaly-bar-shimmer-calm' : 'anomaly-bar-shimmer'} />
              </div>

              {/* Current / Incident Tip Indicator */}
              <span
                className={`pointer-events-none absolute top-1/2 h-3 w-3 -translate-x-1/2 -translate-y-1/2 rounded-full ring-2 ring-white shadow-sm transition-[left] duration-500 ease-out ${
                  isResolved ? 'bg-teal-500' : liveDotClass
                }`}
                style={{ left: `${comp.fillPct}%` }}
              />

              {/* Normal Baseline Tick Marker */}
              <div
                className={`absolute -top-0.5 h-3.5 w-0.5 rounded-full shadow-sm transition-[left] duration-500 ease-out ${
                  isResolved ? 'bg-emerald-700' : 'bg-slate-800'
                }`}
                style={{ left: `${comp.basePct}%` }}
                title={`${baselineLabel}: ${formattedBaseline} ${unit}`}
              />
            </div>
            <div className="mt-1.5 flex items-center justify-between gap-2 text-[9px] font-semibold text-slate-500">
              <span className="inline-flex items-center gap-1">
                <span
                  className={`h-1.5 w-1.5 rounded-full ${!isResolved ? 'animate-pulse' : ''} ${
                    isResolved
                      ? 'bg-teal-500'
                      : isComposite
                        ? 'bg-indigo-500'
                        : 'bg-amber-500'
                  }`}
                />
                {isResolved ? 'Olay anı' : 'Şu an'}
              </span>
              <span
                className={`inline-flex items-center gap-1 ${
                  isResolved ? 'text-emerald-700' : 'text-slate-500'
                }`}
              >
                <span
                  className={`inline-block h-2.5 w-0.5 rounded-full ${
                    isResolved ? 'bg-emerald-700' : 'bg-slate-800'
                  }`}
                />
                {baselineLabel}
              </span>
            </div>
          </div>
        )}
        </div>
      )}

      {/* Simple Human-Readable Footer */}
      <div className="mt-2 flex items-center justify-between gap-2">
        <span className="inline-flex min-w-0 items-center gap-1 truncate text-[10px] font-semibold text-slate-500 tabular-nums">
          {isResolved ? (
            <CheckCircle2 className="h-3 w-3 shrink-0 text-emerald-500" />
          ) : (
            <Clock className="h-3 w-3 shrink-0 text-slate-400" />
          )}
          <span className="truncate">{footerSummary}</span>
        </span>
        <button
          type="button"
          onClick={() => onToggle(alertKey)}
          className={`inline-flex shrink-0 items-center gap-0.5 rounded-md px-1.5 py-0.5 text-[10px] font-bold text-slate-500 transition-colors ${
            isResolved
              ? 'hover:bg-emerald-50 hover:text-emerald-700'
              : 'hover:bg-slate-100 hover:text-slate-800'
          }`}
        >
          {isExpanded ? 'Gizle' : 'Detaylar'}
          <ChevronDown
            className={`h-3 w-3 transition-transform duration-200 ${isExpanded ? 'rotate-180' : ''}`}
          />
        </button>
      </div>

      {/* Technical Details Only When Expanded (Smooth Accordion) */}
      <div
        className={`grid transition-all duration-200 ease-out ${
          isExpanded ? 'mt-2 grid-rows-[1fr] opacity-100' : 'mt-0 grid-rows-[0fr] opacity-0'
        }`}
      >
        <div className="overflow-hidden">
          <div className="space-y-1.5 rounded-lg bg-slate-50 px-2.5 py-2 text-[10px] text-slate-600 ring-1 ring-slate-200/70">
            <div className="flex items-center justify-between gap-2">
              <span className="text-slate-400">Durum Özeti:</span>
              <span className="font-bold text-slate-700">{comp.detailText}</span>
            </div>
            <div className="flex items-start justify-between gap-2">
              <span className="shrink-0 text-slate-400">Ölçülen Metrikler:</span>
              <span className="text-right font-semibold text-slate-700">
                {getMeasuredMetricsText(al)}
              </span>
            </div>
            {startedTime && (
              <div className="flex items-center justify-between gap-2">
                <span className="text-slate-400">Başlangıç Saati:</span>
                <span className="font-mono font-semibold text-slate-700">{startedTime}</span>
              </div>
            )}
            {isResolved && resolvedTime && (
              <div className="flex items-center justify-between gap-2">
                <span className="text-slate-400">Normale Dönüş:</span>
                <span className="font-mono font-semibold text-emerald-700">{resolvedTime}</span>
              </div>
            )}
            {readableMethodText && (
              <div className="flex items-start justify-between gap-2">
                <span className="shrink-0 text-slate-400">Nasıl Tespit Edildi:</span>
                <span className="text-right font-semibold text-slate-700">
                  {readableMethodText}
                </span>
              </div>
            )}
            {al.iqr_stats && (
              <div className="mt-1 space-y-1.5 rounded-md bg-white/90 p-2 ring-1 ring-slate-200/80">
                <div className="flex items-center justify-between gap-2 text-[9px] font-extrabold uppercase tracking-wide text-slate-500">
                  <span>Çeyrekler Açıklığı (IQR)</span>
                  {al.iqr_stats.iqr_multiplier != null && (
                    <span className="rounded bg-slate-100 px-1.5 py-0.5 font-mono text-[9px] font-bold text-slate-700">
                      {Number(al.iqr_stats.iqr_multiplier).toFixed(2)}×IQR
                    </span>
                  )}
                </div>
                <div className="grid grid-cols-3 gap-1.5 font-mono text-[10px]">
                  <div className="rounded bg-slate-50 px-1.5 py-1 text-center ring-1 ring-slate-200/60">
                    <div className="text-[8px] font-sans font-bold text-slate-400">Q1 (%25)</div>
                    <div className="font-bold text-slate-700">
                      {formatCleanValue(al.iqr_stats.q1, al.domain)}
                    </div>
                  </div>
                  <div className="rounded bg-slate-50 px-1.5 py-1 text-center ring-1 ring-slate-200/60">
                    <div className="text-[8px] font-sans font-bold text-slate-400">Q3 (%75)</div>
                    <div className="font-bold text-slate-700">
                      {formatCleanValue(al.iqr_stats.q3, al.domain)}
                    </div>
                  </div>
                  <div className="rounded bg-slate-50 px-1.5 py-1 text-center ring-1 ring-slate-200/60">
                    <div className="text-[8px] font-sans font-bold text-slate-400">IQR</div>
                    <div className="font-bold text-slate-700">
                      {formatCleanValue(al.iqr_stats.effective_iqr ?? al.iqr_stats.iqr, al.domain)}
                    </div>
                  </div>
                </div>
                <div className="space-y-1 pt-0.5 text-[10px]">
                  <div className="flex items-center justify-between gap-2">
                    <span className="inline-flex items-center gap-1 text-slate-500">
                      <span className="rounded bg-amber-100 px-1 py-0.5 text-[9px] font-bold text-amber-800">
                        Uyarı
                      </span>
                      <span>1.5×IQR:</span>
                    </span>
                    <span className="font-mono font-bold text-slate-700">
                      {al.iqr_stats.direction === 'low'
                        ? `< ${formatCleanValue(al.iqr_stats.warn_low, al.domain)} ${unit}`
                        : al.iqr_stats.direction === 'high'
                          ? `> ${formatCleanValue(al.iqr_stats.warn_high, al.domain)} ${unit}`
                          : `${formatCleanValue(al.iqr_stats.warn_low, al.domain)} – ${formatCleanValue(al.iqr_stats.warn_high, al.domain)} ${unit}`}
                    </span>
                  </div>
                  {(al.iqr_stats.crit_low != null || al.iqr_stats.crit_high != null) && (
                    <div className="flex items-center justify-between gap-2">
                      <span className="inline-flex items-center gap-1 text-slate-500">
                        <span className="rounded bg-rose-100 px-1 py-0.5 text-[9px] font-bold text-rose-700">
                          Kritik
                        </span>
                        <span>3.0×IQR:</span>
                      </span>
                      <span className="font-mono font-bold text-rose-700">
                        {al.iqr_stats.direction === 'low'
                          ? `< ${formatCleanValue(al.iqr_stats.crit_low, al.domain)} ${unit}`
                          : al.iqr_stats.direction === 'high'
                            ? `> ${formatCleanValue(al.iqr_stats.crit_high, al.domain)} ${unit}`
                            : `${formatCleanValue(al.iqr_stats.crit_low, al.domain)} – ${formatCleanValue(al.iqr_stats.crit_high, al.domain)} ${unit}`}
                      </span>
                    </div>
                  )}
                </div>
              </div>
            )}
            {!al.iqr_stats && thresholdInfo && (
              <div className="flex items-start justify-between gap-2">
                <span className="shrink-0 text-slate-400">Alarm Sınırı:</span>
                {thresholdInfo.warning ? (
                  <span className="inline-flex items-center gap-1.5 text-right font-semibold text-slate-700">
                    <span className="inline-flex items-center rounded bg-amber-100 px-1.5 py-0.5 text-[9px] font-bold text-amber-800">
                      Uyarı
                    </span>
                    <span>{thresholdInfo.warning}</span>
                  </span>
                ) : (
                  <span className="text-right font-semibold text-slate-700">
                    {thresholdInfo.note}
                  </span>
                )}
              </div>
            )}
          </div>
        </div>
      </div>
    </div>
  )
})

function AnomalyFeed({
  alerts = [],
  alertSummary = null,
  cumulativeAlerts = 0,
  districts = [],
  isOffline = false,
}) {
  const [viewMode, setViewMode] = useState('active')
  const [domainFilter, setDomainFilter] = useState('all')
  const [showGuide, setShowGuide] = useState(false)
  const [showTestPanel, setShowTestPanel] = useState(false)
  const [expandedKey, setExpandedKey] = useState(null)
  const [nowMs, setNowMs] = useState(() => Date.now())
  const listRef = useRef(null)

  const hasAlerts = alerts.length > 0

  useEffect(() => {
    if (!hasAlerts || isOffline) return undefined
    const timer = setInterval(() => {
      if (!document.hidden) setNowMs(Date.now())
    }, 1000)
    return () => clearInterval(timer)
  }, [hasAlerts, isOffline])

  const handleToggleExpand = useCallback((id) => {
    setExpandedKey((prev) => (prev === id ? null : id))
  }, [])

  const prevActiveKeysRef = useRef(new Set())
  const resolvedOrderMapRef = useRef(new Map())
  const resolvedSeqRef = useRef(0)

  const { activeList, resolvedList } = useMemo(() => {
    const active = []
    const resolved = []
    for (const al of alerts) {
      if (al.is_grouped || al.district_id === 'london_wide') continue
      if (al.status === 'resolved') {
        if (resolved.length < 30) resolved.push(al)
      } else {
        if (active.length < 30) active.push(al)
      }
      if (active.length >= 30 && resolved.length >= 30) break
    }

    const nextActiveKeys = new Set(active.map(getAlertKey))
    const prevActiveKeys = prevActiveKeysRef.current
    for (const al of resolved) {
      const k = getAlertKey(al)
      if (prevActiveKeys.has(k)) {
        resolvedSeqRef.current += 1
        resolvedOrderMapRef.current.set(k, {
          seq: resolvedSeqRef.current,
          atMs: Math.max(getResolvedSortMs(al), Date.now()),
        })
      }
    }
    prevActiveKeysRef.current = nextActiveKeys

    const orderMap = resolvedOrderMapRef.current
    resolved.sort((a, b) => {
      const ka = getAlertKey(a)
      const kb = getAlertKey(b)
      const ma = orderMap.get(ka)
      const mb = orderMap.get(kb)
      const msA = Math.max(getResolvedSortMs(a), ma?.atMs ?? 0)
      const msB = Math.max(getResolvedSortMs(b), mb?.atMs ?? 0)
      if (msB !== msA) return msB - msA
      const seqDiff = (mb?.seq ?? 0) - (ma?.seq ?? 0)
      if (seqDiff !== 0) return seqDiff
      const startA = Date.parse(a?.started_at || a?.timestamp || '') || 0
      const startB = Date.parse(b?.started_at || b?.timestamp || '') || 0
      return startB - startA
    })
    return { activeList: active, resolvedList: resolved }
  }, [alerts])

  // Items currently scoped by the selected tab (Devam Eden vs Normale Dönenler)
  const tabAlerts = viewMode === 'active' ? activeList : resolvedList

  // Domain counts strictly match the currently selected tab so numbers never contradict
  const tabCounts = useMemo(() => {
    const byDomain = { composite: 0, traffic: 0, weather: 0, air_quality: 0, energy: 0 }
    for (const al of tabAlerts) {
      if (byDomain[al.domain] !== undefined) byDomain[al.domain] += 1
    }
    return { byDomain }
  }, [tabAlerts])

  const filteredAlerts = useMemo(() => {
    return tabAlerts.filter((al) => {
      if (domainFilter !== 'all' && al.domain !== domainFilter) return false
      return true
    })
  }, [tabAlerts, domainFilter])

  const activeCount = activeList.length
  const activeCriticalCount = activeList.filter((al) => al.severity === 'critical').length
  const hasActiveAny = activeCount > 0
  const hasActiveCritical = activeCriticalCount > 0

  const topBarClass = hasActiveCritical
    ? 'bg-gradient-to-r from-rose-600 via-red-500 to-amber-500'
    : hasActiveAny
      ? 'bg-gradient-to-r from-amber-500 via-orange-500 to-amber-400'
      : 'bg-gradient-to-r from-emerald-500 via-teal-400 to-cyan-400'

  const headerIconClass = hasActiveCritical
    ? 'bg-gradient-to-br from-rose-600 to-red-600 shadow-rose-500/25'
    : hasActiveAny
      ? 'bg-gradient-to-br from-amber-500 to-orange-600 shadow-amber-500/25'
      : 'bg-gradient-to-br from-emerald-500 to-teal-600 shadow-emerald-500/25'

  const dotBgClass = hasActiveCritical
    ? 'bg-rose-500'
    : hasActiveAny
      ? 'bg-amber-500'
      : 'bg-emerald-500'

  const handleTabChange = (nextMode) => {
    setViewMode(nextMode)
    setDomainFilter('all')
    if (listRef.current) {
      listRef.current.scrollTop = 0
    }
  }

  const topResolvedKey = resolvedList.length > 0 ? getAlertKey(resolvedList[0]) : null
  useEffect(() => {
    if (viewMode === 'resolved' && listRef.current && listRef.current.scrollTop < 120) {
      listRef.current.scrollTop = 0
    }
  }, [viewMode, topResolvedKey])

  return (
    <div className="perf-card relative flex h-full flex-col overflow-hidden rounded-2xl border border-slate-200/90 bg-white p-4 shadow-sm">
      {/* Top Accent Bar */}
      <div className={`absolute inset-x-0 top-0 h-1 ${topBarClass}`} />

      {/* Header */}
      <div className="mb-3 flex items-center justify-between gap-2 pt-0.5">
        <div className="flex min-w-0 items-center gap-2.5">
          <span
            className={`relative flex h-9 w-9 shrink-0 items-center justify-center rounded-xl text-white shadow-sm ${headerIconClass}`}
          >
            {hasActiveAny ? (
              <ShieldAlert className="h-4 w-4" />
            ) : (
              <ShieldCheck className="h-4 w-4" />
            )}
            <span className="absolute -right-0.5 -top-0.5 flex h-2.5 w-2.5">
              <span
                className={`relative inline-flex h-2.5 w-2.5 rounded-full ring-2 ring-white ${dotBgClass}`}
              />
            </span>
          </span>
          <div className="min-w-0">
            <h3 className="truncate text-sm font-extrabold leading-tight text-slate-900">
              Canlı Anomali Akışı
            </h3>
            <p className="truncate text-[11px] font-medium text-slate-500">
              {hasActiveAny
                ? hasActiveCritical
                  ? `${activeCount} olay devam ediyor (${activeCriticalCount} kritik)`
                  : `${activeCount} olay şu an devam ediyor`
                : 'Şu an Londra genelinde her şey normal'}
            </p>
          </div>
        </div>

        <div className="flex shrink-0 items-center gap-1.5">
          <button
            type="button"
            onClick={() => {
              setShowTestPanel((v) => !v)
              setShowGuide(false)
            }}
            className={`inline-flex shrink-0 items-center gap-1 whitespace-nowrap rounded-lg px-2 py-1.5 text-[11px] font-bold transition-colors ${
              showTestPanel
                ? 'bg-fuchsia-600 text-white shadow-sm'
                : 'bg-fuchsia-50 text-fuchsia-700 ring-1 ring-fuchsia-200/80 hover:bg-fuchsia-100'
            }`}
            title="Manuel test anomalisi veya çoklu etki oluşturun"
          >
            <FlaskConical className="h-3.5 w-3.5" />
            Test Ekle
          </button>

          <button
            type="button"
            onClick={() => {
              setShowGuide((v) => !v)
              setShowTestPanel(false)
            }}
            className={`inline-flex shrink-0 items-center gap-1 whitespace-nowrap rounded-lg px-2 py-1.5 text-[11px] font-bold transition-colors ${
              showGuide
                ? 'bg-slate-800 text-white shadow-sm'
                : 'bg-slate-100/90 text-slate-700 ring-1 ring-slate-200/80 hover:bg-slate-200/80'
            }`}
            title="Bu panelin nasıl çalıştığını görün"
          >
            <HelpCircle className="h-3.5 w-3.5" />
            Nasıl?
          </button>
        </div>
      </div>

      {/* Interactive Test Anomaly Injector */}
      {showTestPanel && (
        <TestAnomalyPanel
          districts={districts}
          isOffline={isOffline}
          onClose={() => setShowTestPanel(false)}
        />
      )}

      {/* Plain-Language Guide */}
      {showGuide && (
        <div className="mb-3 rounded-xl border border-slate-200/90 bg-slate-50/80 p-3 text-[11px] leading-relaxed text-slate-600">
          <div className="mb-1.5 flex items-center gap-1.5 font-extrabold text-slate-800">
            <Info className="h-3.5 w-3.5 text-slate-600" />
            Bu Panel Ne Gösterir?
          </div>
          <ul className="space-y-1.5">
            <li className="flex items-start gap-1.5">
              <span className="mt-1 h-2 w-2 shrink-0 rounded-full bg-amber-500" />
              <span>
                <strong className="text-slate-800">Çeyrekler Açıklığı (IQR) Tespiti:</strong>{' '}
                Her ilçe için geçmiş verilerden Q1 (%25), Q3 (%75) ve IQR = Q3 − Q1 hesaplanır.
                Değer <strong>1.5×IQR</strong> sınırını aşarsa{' '}
                <strong className="text-amber-700">Uyarı (Sarı)</strong>,{' '}
                <strong>3.0×IQR</strong> sınırını aşarsa{' '}
                <strong className="text-rose-700">Kritik (Kırmızı)</strong> alarmı oluşturulur.
              </span>
            </li>
            <li className="flex items-start gap-1.5">
              <span className="mt-1 h-2 w-2 shrink-0 rounded-full bg-emerald-500" />
              <span>
                <strong className="text-slate-800">Normale Dönenler:</strong> Sorun bittiğinde olay
                otomatik kapanır; Devam Eden (en fazla 30) ve Normale Dönenler (en fazla 30) ayrı
                olarak listelenir.
              </span>
            </li>
            <li className="flex items-start gap-1.5">
              <span className="mt-1 h-2 w-2 shrink-0 rounded-full bg-indigo-500" />
              <span>
                <strong className="text-slate-800">Çoklu Etki:</strong> Aynı bölgede birden fazla
                alan (ör. hava durumu ve trafik) eşzamanlı etkilendiğinde tek kartta vurgulanır.
              </span>
            </li>
          </ul>
        </div>
      )}

      {/* Primary 2-Tab Switcher: Devam Eden vs Normale Dönenler */}
      <div className="mb-2.5 grid grid-cols-2 gap-1 rounded-xl bg-slate-100/90 p-1 ring-1 ring-slate-200/70">
        <button
          type="button"
          onClick={() => handleTabChange('active')}
          className={`inline-flex items-center justify-center gap-1.5 rounded-lg px-2.5 py-1.5 text-xs font-bold transition-colors ${
            viewMode === 'active'
              ? 'bg-white text-slate-900 shadow-sm ring-1 ring-slate-200/80'
              : 'text-slate-500 hover:text-slate-800'
          }`}
        >
          <span
            className={`h-2 w-2 rounded-full ${
              hasActiveAny ? 'bg-amber-500' : 'bg-emerald-500'
            }`}
          />
          Devam Eden ({activeList.length})
        </button>
        <button
          type="button"
          onClick={() => handleTabChange('resolved')}
          className={`inline-flex items-center justify-center gap-1.5 rounded-lg px-2.5 py-1.5 text-xs font-bold transition-colors ${
            viewMode === 'resolved'
              ? 'bg-white text-slate-900 shadow-sm ring-1 ring-slate-200/80'
              : 'text-slate-500 hover:text-slate-800'
          }`}
        >
          <CheckCircle2 className="h-3.5 w-3.5 text-emerald-600" />
          Normale Dönenler ({resolvedList.length})
        </button>
      </div>

      {/* Single Compact Filter Row (only shown when current tab has items) */}
      {tabAlerts.length > 0 && (
        <div className="mb-3 flex flex-wrap items-center gap-1.5">
          <button
            type="button"
            onClick={() => {
              setDomainFilter('all')
            }}
            className={`rounded-full px-2.5 py-0.5 text-[10px] font-bold transition-colors ${
              domainFilter === 'all'
                ? 'bg-slate-800 text-white shadow-sm'
                : 'bg-slate-100 text-slate-600 hover:bg-slate-200'
            }`}
          >
            Tümü
          </button>

          {DOMAIN_ORDER.map((dom) => {
            const count = tabCounts.byDomain[dom] || 0
            if (count === 0 && domainFilter !== dom) return null
            const meta = DOMAIN_META[dom]
            const Icon = meta.icon
            const active = domainFilter === dom
            return (
              <button
                key={dom}
                type="button"
                onClick={() => setDomainFilter(active ? 'all' : dom)}
                className={`inline-flex items-center gap-1 rounded-full px-2.5 py-0.5 text-[10px] font-bold transition-colors ${
                  active ? meta.filterActive : meta.filterIdle
                }`}
              >
                <Icon className="h-3 w-3" />
                {meta.label} ({count})
              </button>
            )
          })}
        </div>
      )}

      {/* Alert List or Clean Empty State */}
      {filteredAlerts.length === 0 ? (
        <div className="flex flex-1 flex-col items-center justify-center rounded-xl border border-dashed border-emerald-200 bg-gradient-to-b from-emerald-50/50 to-teal-50/30 p-6 text-center">
          <div className="flex h-12 w-12 items-center justify-center rounded-2xl bg-gradient-to-br from-emerald-500 to-teal-500 text-white shadow-md shadow-emerald-500/20">
            <CheckCircle2 className="h-6 w-6" />
          </div>
          <p className="mt-3 text-sm font-extrabold text-emerald-950">
            {viewMode === 'active'
              ? activeList.length === 0
                ? 'Şu An Aktif Anomali Yok'
                : 'Bu Filtrede Aktif Olay Yok'
              : resolvedList.length === 0
                ? 'Henüz Kapanan Olay Yok'
                : 'Bu Filtrede Kayıt Yok'}
          </p>
          <p className="mt-1 max-w-[260px] text-xs leading-relaxed text-slate-500">
            {viewMode === 'active'
              ? activeList.length === 0
                ? 'Londra genelinde tüm bölgeler normal seyrediyor. Olağan dışı bir durum oluştuğunda anında burada görünür.'
                : `Seçili filtre dışında devam eden ${activeList.length} aktif olay bulunuyor.`
              : 'Seçili filtreye uygun geçmiş kayıt bulunmuyor.'}
          </p>
          {viewMode === 'active' && activeList.length > 0 && (
            <button
              type="button"
              onClick={() => {
                setDomainFilter('all')
              }}
              className="mt-3 rounded-lg bg-white px-3 py-1.5 text-xs font-bold text-slate-700 shadow-sm ring-1 ring-slate-200 hover:bg-slate-50"
            >
              Filtreyi Temizle ({activeList.length} Aktif Olay)
            </button>
          )}
          {viewMode === 'active' && activeList.length === 0 && resolvedList.length > 0 && (
            <button
              type="button"
              onClick={() => handleTabChange('resolved')}
              className="mt-3 rounded-lg bg-white px-3 py-1.5 text-xs font-bold text-emerald-700 shadow-sm ring-1 ring-emerald-200 hover:bg-emerald-50"
            >
              Normale Dönen {resolvedList.length} Olayı Gör
            </button>
          )}
        </div>
      ) : (
        <div ref={listRef} className="thin-scrollbar max-h-[540px] space-y-2.5 overflow-y-auto pr-1">
          {filteredAlerts.map((al) => {
            const alertKey = getAlertKey(al)
            return (
              <AnomalyCard
                key={alertKey}
                al={al}
                alertKey={alertKey}
                nowMs={nowMs}
                isExpanded={expandedKey === alertKey}
                onToggle={handleToggleExpand}
              />
            )
          })}
        </div>
      )}
    </div>
  )
}

export default memo(AnomalyFeed)

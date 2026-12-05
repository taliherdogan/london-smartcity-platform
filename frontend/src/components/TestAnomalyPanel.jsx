import React, { useEffect, useMemo, useRef, useState } from 'react'
import {
  AlertTriangle,
  Clock,
  CloudLightning,
  FlaskConical,
  GitMerge,
  Loader2,
  MapPin,
  Play,
  Route,
  ShieldAlert,
  Square,
  TrafficCone,
  Wind,
  X,
  Zap,
} from 'lucide-react'

const FALLBACK_DISTRICTS = [
  {
    district_id: 'westminster',
    district_name: 'Westminster',
    tfl_corridors: ['Inner Ring', 'Western Cross Route', 'City Route'],
  },
  {
    district_id: 'camden',
    district_name: 'Camden',
    tfl_corridors: ['A41', 'Inner Ring', 'Farringdon Cross Route'],
  },
  {
    district_id: 'hackney',
    district_name: 'Hackney',
    tfl_corridors: ['A10', 'A12', 'City Route'],
  },
  {
    district_id: 'greenwich',
    district_name: 'Greenwich',
    tfl_corridors: ['A2', 'A205', 'Blackwall Tunnel'],
  },
  {
    district_id: 'lambeth',
    district_name: 'Lambeth',
    tfl_corridors: ['A23', 'A3', 'A205'],
  },
]

const DURATION_OPTIONS = [15, 20, 30, 60]

function computeSmartDefaults(district, energyMode = 'high', severity = 'critical') {
  const curTraffic = district?.metrics?.traffic?.avg
  const curTemp = district?.metrics?.weather?.avg
  const curAqi = district?.metrics?.air_quality?.avg
  const curEnergy = district?.metrics?.energy?.avg
  const isWarn = severity === 'warning'

  const trafficVal =
    typeof curTraffic === 'number' && curTraffic > 0
      ? String(Math.max(5, Math.round(curTraffic * (isWarn ? 0.78 : 0.5))))
      : isWarn
        ? '18'
        : '11'
  const tempVal =
    typeof curTemp === 'number'
      ? String(
          isWarn
            ? Math.min(36, Math.round(curTemp + 4))
            : Math.min(40, Math.max(26, Math.round(curTemp + 16)))
        )
      : isWarn
        ? '20'
        : '32'
  const windVal = isWarn ? '48' : '82'
  const aqiVal =
    typeof curAqi === 'number' && curAqi > 0
      ? String(
          isWarn
            ? Math.min(180, Math.round(curAqi + 14))
            : Math.min(300, Math.max(125, Math.round(curAqi + 65)))
        )
      : isWarn
        ? '72'
        : '140'
  const energyVal =
    typeof curEnergy === 'number' && curEnergy > 0
      ? String(
          energyMode === 'low'
            ? Math.max(15, Math.round(curEnergy * (isWarn ? 0.85 : 0.6)))
            : Math.round(curEnergy * (isWarn ? 1.15 : 1.4))
        )
      : energyMode === 'low'
        ? isWarn
          ? '180'
          : '120'
        : isWarn
          ? '340'
          : '520'

  return {
    traffic: trafficVal,
    weather_temp: tempVal,
    weather_wind: windVal,
    air_quality: aqiVal,
    energy: energyVal,
  }
}

function TestAnomalyPanel({ districts = [], isOffline = false, onClose }) {
  const sortedDistricts = useMemo(() => {
    const src = Array.isArray(districts) && districts.length > 0 ? districts : FALLBACK_DISTRICTS
    return [...src].sort((a, b) =>
      String(a.district_name || '').localeCompare(String(b.district_name || ''), 'tr')
    )
  }, [districts])

  const [districtId, setDistrictId] = useState('westminster')
  const [durationSec, setDurationSec] = useState(20)
  const [severity, setSeverity] = useState('critical') // 'warning' | 'critical'

  // Enabled domains & user-entered values (default: Traffic + Weather for instant multi-impact)
  const [enabled, setEnabled] = useState({
    traffic: true,
    weather: true,
    air_quality: false,
    energy: false,
  })
  const [weatherMode, setWeatherMode] = useState('temp') // 'temp' | 'wind'
  const [selectedRoads, setSelectedRoads] = useState([])
  const [energyMode, setEnergyMode] = useState('high') // 'high' | 'low'
  const [values, setValues] = useState(() =>
    computeSmartDefaults(
      sortedDistricts.find((d) => d.district_id === 'westminster') || sortedDistricts[0],
      'high',
      'critical'
    )
  )
  const syncedDistrictRef = useRef(null)

  const [submitting, setSubmitting] = useState(false)
  const [errorMsg, setErrorMsg] = useState('')
  const [activeUntilMs, setActiveUntilMs] = useState(0)
  const [remainingSec, setRemainingSec] = useState(0)
  const [stopProgress, setStopProgress] = useState(0) // 0 = idle, 1..100 = filling over 5s
  const [isStopping, setIsStopping] = useState(false)

  const selectedDistrict = useMemo(
    () => sortedDistricts.find((d) => d.district_id === districtId) || sortedDistricts[0],
    [sortedDistricts, districtId]
  )

  useEffect(() => {
    if (!activeUntilMs) {
      setRemainingSec(0)
      return undefined
    }
    const tick = () => {
      const rem = Math.max(0, Math.ceil((activeUntilMs - Date.now()) / 1000))
      setRemainingSec(rem)
      if (rem <= 0) {
        setActiveUntilMs(0)
      }
    }
    tick()
    const id = setInterval(tick, 500)
    return () => clearInterval(id)
  }, [activeUntilMs])

  useEffect(() => {
    if (!isStopping) {
      setStopProgress(0)
      return undefined
    }
    const startMs = Date.now()
    const totalMs = 2000
    const id = setInterval(() => {
      const elapsed = Date.now() - startMs
      const pct = Math.min(100, Math.round((elapsed / totalMs) * 100))
      setStopProgress(pct)
      if (elapsed >= totalMs) {
        clearInterval(id)
        setIsStopping(false)
        setStopProgress(0)
      }
    }, 50)
    return () => clearInterval(id)
  }, [isStopping])

  const currentTraffic = selectedDistrict?.metrics?.traffic?.avg
  const currentTemp = selectedDistrict?.metrics?.weather?.avg
  const currentAqi = selectedDistrict?.metrics?.air_quality?.avg
  const currentEnergy = selectedDistrict?.metrics?.energy?.avg

  // Sync realistic district-specific defaults whenever the selected district changes
  // or its live metrics arrive for the first time (without overwriting manual edits).
  const hasLiveMetrics =
    typeof currentTraffic === 'number' ||
    typeof currentEnergy === 'number' ||
    typeof currentAqi === 'number'

  useEffect(() => {
    const syncKey = `${districtId}:${hasLiveMetrics ? 'live' : 'fallback'}`
    if (syncedDistrictRef.current === syncKey) return
    syncedDistrictRef.current = syncKey
    setValues(computeSmartDefaults(selectedDistrict, energyMode, severity))
    setSelectedRoads([])
  }, [districtId, hasLiveMetrics, selectedDistrict, energyMode, severity])

  const handleSeverityChange = (nextSev) => {
    setSeverity(nextSev)
    setValues(computeSmartDefaults(selectedDistrict, energyMode, nextSev))
    setErrorMsg('')
  }

  const toggleRoad = (roadName) => {
    setSelectedRoads((prev) =>
      prev.includes(roadName) ? prev.filter((r) => r !== roadName) : [...prev, roadName]
    )
  }

  const availableCorridors = Array.isArray(selectedDistrict?.tfl_corridors)
    ? selectedDistrict.tfl_corridors.filter(Boolean)
    : []

  const toggleDomain = (dom) => {
    setEnabled((prev) => ({ ...prev, [dom]: !prev[dom] }))
    setErrorMsg('')
  }

  const updateValue = (key, val) => {
    setValues((prev) => ({ ...prev, [key]: val }))
    if (key === 'energy' && typeof currentEnergy === 'number' && currentEnergy > 0) {
      const num = Number(val)
      if (Number.isFinite(num) && num > 0) {
        setEnergyMode(num < currentEnergy ? 'low' : 'high')
      }
    }
    setErrorMsg('')
  }

  const applyPreset = (preset) => {
    setErrorMsg('')
    const smart = computeSmartDefaults(selectedDistrict, 'high', severity)

    if (preset === 'weather_traffic') {
      setEnabled({ traffic: true, weather: true, air_quality: false, energy: false })
      setValues((v) => ({
        ...v,
        traffic: smart.traffic,
        weather_temp: smart.weather_temp,
        weather_wind: smart.weather_wind,
      }))
    } else if (preset === 'traffic_aqi') {
      setEnabled({ traffic: true, weather: false, air_quality: true, energy: false })
      setValues((v) => ({ ...v, traffic: smart.traffic, air_quality: smart.air_quality }))
    } else if (preset === 'weather_energy') {
      setEnabled({ traffic: false, weather: true, air_quality: false, energy: true })
      setEnergyMode('high')
      setValues((v) => ({
        ...v,
        weather_temp: smart.weather_temp,
        weather_wind: smart.weather_wind,
        energy: smart.energy,
      }))
    } else if (preset === 'multi_3') {
      setEnabled({ traffic: true, weather: true, air_quality: true, energy: false })
      setValues((v) => ({
        ...v,
        traffic: smart.traffic,
        weather_temp: smart.weather_temp,
        weather_wind: smart.weather_wind,
        air_quality: smart.air_quality,
      }))
    }
  }

  const selectedDomains = useMemo(
    () => Object.entries(enabled).filter(([, on]) => on).map(([dom]) => dom),
    [enabled]
  )

  const expectedCompositeHint = useMemo(() => {
    const s = new Set(selectedDomains)
    if (s.size >= 3) return 'Çoklu Altyapı Baskısı (3+ alan) tetiklenir'
    if (s.has('weather') && s.has('traffic')) return 'Hava + Trafik Korelasyonu (Çoklu Etki) tetiklenir'
    if (s.has('traffic') && s.has('air_quality')) return 'Trafik + Hava Kalitesi (Çoklu Etki) tetiklenir'
    if (s.has('weather') && s.has('energy')) return 'Hava + Enerji Yükü (Çoklu Etki) tetiklenir'
    if (s.has('weather') && s.has('air_quality')) return 'Hava + Hava Kalitesi (Çoklu Etki) tetiklenir'
    if (s.has('traffic') && s.has('energy')) return 'Trafik + Enerji Yükü (Çoklu Etki) tetiklenir'
    if (s.has('air_quality') && s.has('energy')) return 'Hava Kalitesi + Enerji (Çoklu Etki) tetiklenir'
    return ''
  }, [selectedDomains])

  const handleTrigger = async (e) => {
    e.preventDefault()
    if (isOffline) {
      setErrorMsg('Çevrimdışı durumda test anomalisi gönderilemez.')
      return
    }
    if (selectedDomains.length === 0) {
      setErrorMsg('En az bir alan seçmelisiniz.')
      return
    }

    const factors = []
    for (const dom of selectedDomains) {
      if (dom === 'traffic') {
        const num = Number(values.traffic)
        if (!Number.isFinite(num) || num <= 0) {
          setErrorMsg('Geçerli bir trafik hızı (km/s) girin.')
          return
        }
        const trafficFactor = {
          domain: 'traffic',
          severity,
          subtype: 'low',
          value: num,
        }
        if (selectedRoads.length > 0) {
          trafficFactor.roads = selectedRoads
        }
        factors.push(trafficFactor)
      } else if (dom === 'weather') {
        if (weatherMode === 'wind') {
          const num = Number(values.weather_wind)
          if (!Number.isFinite(num) || num < 5 || num > 220) {
            setErrorMsg('Geçerli bir rüzgar hızı (5 ile 220 km/s) girin.')
            return
          }
          factors.push({
            domain: 'weather',
            severity,
            subtype: 'wind',
            value: num,
          })
        } else {
          const num = Number(values.weather_temp)
          if (!Number.isFinite(num) || num < -30 || num > 55) {
            setErrorMsg('Geçerli bir sıcaklık (-30 ile 55 °C) girin.')
            return
          }
          const refTemp = typeof currentTemp === 'number' ? currentTemp : 12
          factors.push({
            domain: 'weather',
            severity,
            subtype: num >= refTemp ? 'heat' : 'cold',
            value: num,
          })
        }
      } else if (dom === 'air_quality') {
        const num = Number(values.air_quality)
        if (!Number.isFinite(num) || num <= 0) {
          setErrorMsg('Geçerli bir AQI puanı girin.')
          return
        }
        factors.push({
          domain: 'air_quality',
          severity,
          subtype: 'high',
          value: num,
        })
      } else if (dom === 'energy') {
        const num = Number(values.energy)
        if (!Number.isFinite(num) || num <= 0) {
          setErrorMsg('Geçerli bir enerji yükü (MW) girin.')
          return
        }
        const refMw = typeof currentEnergy === 'number' ? currentEnergy : 150
        factors.push({
          domain: 'energy',
          severity,
          subtype: num < refMw ? 'low' : energyMode,
          value: num,
        })
      }
    }

    setSubmitting(true)
    setErrorMsg('')
    try {
      const res = await fetch('/api/control/anomaly', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({
          district_id: districtId,
          duration_sec: durationSec,
          severity,
          factors,
          scenario_name:
            selectedDomains.length >= 2 ? 'Manuel Çoklu Etki Testi' : 'Manuel Tekil Test',
        }),
      })
      if (!res.ok) {
        const err = await res.json().catch(() => ({}))
        throw new Error(err.detail || `İstek başarısız (${res.status})`)
      }
      setIsStopping(false)
      setStopProgress(0)
      setActiveUntilMs(Date.now() + durationSec * 1000)
    } catch (err) {
      setErrorMsg(err?.message || 'Test anomalisi başlatılamadı.')
    } finally {
      setSubmitting(false)
    }
  }

  const handleStop = async () => {
    if (isStopping) return
    setIsStopping(true)
    setStopProgress(2)
    setActiveUntilMs(0)
    setErrorMsg('')
    try {
      await fetch('/api/control/anomaly', { method: 'DELETE' })
    } catch {
      setErrorMsg('Test durdurulamadı.')
      setIsStopping(false)
      setStopProgress(0)
    }
  }

  const activePreset = useMemo(() => {
    if (enabled.traffic && enabled.weather && !enabled.air_quality && !enabled.energy) return 'weather_traffic'
    if (enabled.traffic && !enabled.weather && enabled.air_quality && !enabled.energy) return 'traffic_aqi'
    if (!enabled.traffic && enabled.weather && !enabled.air_quality && enabled.energy) return 'weather_energy'
    if (enabled.traffic && enabled.weather && enabled.air_quality && !enabled.energy) return 'multi_3'
    return null
  }, [enabled])

  const trafficDeltaText = useMemo(() => {
    const v = Number(values.traffic)
    if (!Number.isFinite(v) || typeof currentTraffic !== 'number' || currentTraffic <= 0) return ''
    const pct = Math.round(((v - currentTraffic) / currentTraffic) * 100)
    return `${pct > 0 ? '+' : ''}%${pct}`
  }, [values.traffic, currentTraffic])

  const tempDeltaText = useMemo(() => {
    const v = Number(values.weather_temp)
    if (!Number.isFinite(v) || typeof currentTemp !== 'number') return ''
    const diff = v - currentTemp
    return `${diff >= 0 ? '+' : ''}${diff.toFixed(1)} °C`
  }, [values.weather_temp, currentTemp])

  const aqiDeltaText = useMemo(() => {
    const v = Number(values.air_quality)
    if (!Number.isFinite(v) || typeof currentAqi !== 'number' || currentAqi <= 0) return ''
    const pct = Math.round(((v - currentAqi) / currentAqi) * 100)
    return `${pct > 0 ? '+' : ''}%${pct}`
  }, [values.air_quality, currentAqi])

  const energyDeltaText = useMemo(() => {
    const v = Number(values.energy)
    if (!Number.isFinite(v) || typeof currentEnergy !== 'number' || currentEnergy <= 0) return ''
    const pct = Math.round(((v - currentEnergy) / currentEnergy) * 100)
    return `${pct > 0 ? '+' : ''}%${pct}`
  }, [values.energy, currentEnergy])

  return (
    <form
      onSubmit={handleTrigger}
      className="relative mb-3 overflow-hidden rounded-2xl border border-fuchsia-200/80 bg-gradient-to-b from-fuchsia-50/70 via-white to-slate-50/40 p-3.5 text-[11px] shadow-md shadow-fuchsia-500/5"
    >
      <div className="absolute inset-x-0 top-0 h-1 bg-gradient-to-r from-fuchsia-500 via-purple-500 to-indigo-500" />

      {/* Header */}
      <div className="mb-3 flex items-center justify-between gap-2 pt-0.5">
        <div className="flex min-w-0 items-center gap-2">
          <span className="flex h-7 w-7 shrink-0 items-center justify-center rounded-xl bg-gradient-to-br from-fuchsia-500 to-purple-600 text-white shadow-sm shadow-fuchsia-500/25">
            <FlaskConical className="h-3.5 w-3.5" />
          </span>
          <div className="min-w-0">
            <div className="flex items-center gap-1.5">
              <span className="truncate text-xs font-extrabold text-slate-900">
                Test Anomalisi Enjekte Et
              </span>
              {remainingSec > 0 && (
                <span className="inline-flex items-center gap-1 rounded-full bg-fuchsia-100 px-1.5 py-0.5 text-[9px] font-extrabold text-fuchsia-700 ring-1 ring-fuchsia-200">
                  <span className="h-1.5 w-1.5 animate-pulse rounded-full bg-fuchsia-600" />
                  {remainingSec}s
                </span>
              )}
            </div>
            <p className="truncate text-[10px] font-medium text-slate-500">
              Canlı akışa kontrollü test senaryosu gönderin
            </p>
          </div>
        </div>
        {onClose && (
          <button
            type="button"
            onClick={onClose}
            className="inline-flex h-6 w-6 shrink-0 items-center justify-center rounded-lg bg-white/80 text-slate-400 ring-1 ring-slate-200/80 transition-colors hover:bg-slate-100 hover:text-slate-700"
            title="Paneli Kapat"
          >
            <X className="h-3.5 w-3.5" />
          </button>
        )}
      </div>

      {/* Quick Multi-Impact Presets */}
      <div className="mb-3 flex flex-wrap items-center gap-1.5 rounded-xl bg-white/85 p-1.5 ring-1 ring-slate-200/70">
        <span className="px-1 text-[9px] font-extrabold uppercase tracking-wider text-slate-400">
          Şablon
        </span>
        {[
          { id: 'weather_traffic', label: 'Hava + Trafik' },
          { id: 'traffic_aqi', label: 'Trafik + AQI' },
          { id: 'weather_energy', label: 'Hava + Enerji' },
          { id: 'multi_3', label: '3 Alan' },
        ].map((p) => {
          const isActive = activePreset === p.id
          return (
            <button
              key={p.id}
              type="button"
              onClick={() => applyPreset(p.id)}
              className={`rounded-lg px-2 py-1 text-[10px] font-bold transition-all ${
                isActive
                  ? 'bg-gradient-to-r from-indigo-600 to-violet-600 text-white shadow-sm shadow-indigo-500/20'
                  : 'bg-indigo-50/70 text-indigo-700 ring-1 ring-indigo-200/60 hover:bg-indigo-100'
              }`}
            >
              {p.label}
            </button>
          )
        })}
      </div>

      {/* District + Duration + Severity */}
      <div className="mb-3 grid grid-cols-3 gap-2">
        <label className="col-span-2 flex flex-col gap-1">
          <span className="inline-flex items-center gap-1 text-[9px] font-extrabold uppercase tracking-wider text-slate-500">
            <MapPin className="h-2.5 w-2.5 text-fuchsia-500" />
            İlçe
          </span>
          <select
            value={districtId}
            onChange={(e) => setDistrictId(e.target.value)}
            className="rounded-xl border border-slate-200/90 bg-white px-2.5 py-1.5 text-[11px] font-bold text-slate-800 shadow-sm transition-colors focus:border-fuchsia-400 focus:outline-none focus:ring-2 focus:ring-fuchsia-100"
          >
            {sortedDistricts.map((d) => (
              <option key={d.district_id} value={d.district_id}>
                {d.district_name}
              </option>
            ))}
          </select>
        </label>
        <label className="flex flex-col gap-1">
          <span className="inline-flex items-center gap-1 text-[9px] font-extrabold uppercase tracking-wider text-slate-500">
            <Clock className="h-2.5 w-2.5 text-fuchsia-500" />
            Süre
          </span>
          <select
            value={durationSec}
            onChange={(e) => setDurationSec(Number(e.target.value))}
            className="rounded-xl border border-slate-200/90 bg-white px-2.5 py-1.5 text-[11px] font-bold text-slate-800 shadow-sm transition-colors focus:border-fuchsia-400 focus:outline-none focus:ring-2 focus:ring-fuchsia-100"
          >
            {DURATION_OPTIONS.map((sec) => (
              <option key={sec} value={sec}>
                {sec} sn
              </option>
            ))}
          </select>
        </label>
      </div>

      {/* Severity Selector */}
      <div className="mb-3 flex items-center justify-between gap-2 rounded-xl bg-white/85 p-1.5 ring-1 ring-slate-200/70">
        <span className="px-1 text-[9px] font-extrabold uppercase tracking-wider text-slate-400">
          Seviye
        </span>
        <div className="grid flex-1 grid-cols-2 gap-1">
          <button
            type="button"
            onClick={() => handleSeverityChange('warning')}
            className={`inline-flex items-center justify-center gap-1 rounded-lg px-2 py-1 text-[10px] font-bold transition-all ${
              severity === 'warning'
                ? 'bg-amber-500 text-white shadow-sm'
                : 'bg-amber-50/70 text-amber-800 ring-1 ring-amber-200/70 hover:bg-amber-100'
            }`}
          >
            <AlertTriangle className="h-3 w-3" />
            Uyarı (1.5×IQR)
          </button>
          <button
            type="button"
            onClick={() => handleSeverityChange('critical')}
            className={`inline-flex items-center justify-center gap-1 rounded-lg px-2 py-1 text-[10px] font-bold transition-all ${
              severity === 'critical'
                ? 'bg-rose-600 text-white shadow-sm'
                : 'bg-rose-50/70 text-rose-700 ring-1 ring-rose-200/70 hover:bg-rose-100'
            }`}
          >
            <ShieldAlert className="h-3 w-3" />
            Kritik (3.0×IQR)
          </button>
        </div>
      </div>

      {/* Domain Value Inputs */}
      <div className="space-y-2">
        {/* Traffic */}
        <div
          className={`rounded-xl border p-2.5 transition-all duration-200 ${
            enabled.traffic
              ? 'border-blue-300/80 bg-gradient-to-r from-blue-50/75 via-white to-white shadow-sm shadow-blue-500/5'
              : 'border-slate-200/80 bg-white/60 hover:border-slate-300/80'
          }`}
        >
          <div className="flex items-center justify-between gap-2">
            <button
              type="button"
              onClick={() => toggleDomain('traffic')}
              className="flex cursor-pointer items-center gap-2 text-left font-bold text-slate-800"
            >
              <span
                className={`relative inline-flex h-4 w-7 shrink-0 items-center rounded-full transition-colors ${
                  enabled.traffic ? 'bg-blue-600' : 'bg-slate-300'
                }`}
              >
                <span
                  className={`inline-block h-3 w-3 transform rounded-full bg-white shadow transition-transform ${
                    enabled.traffic ? 'translate-x-3.5' : 'translate-x-0.5'
                  }`}
                />
              </span>
              <span
                className={`flex h-6 w-6 items-center justify-center rounded-lg ${
                  enabled.traffic
                    ? 'bg-blue-100 text-blue-600 ring-1 ring-blue-200/70'
                    : 'bg-slate-100 text-slate-400'
                }`}
              >
                <TrafficCone className="h-3.5 w-3.5" />
              </span>
              <span className={enabled.traffic ? 'text-slate-900' : 'text-slate-500'}>
                Trafik Hızı
              </span>
            </button>
            <div className="flex items-center gap-1.5">
              {enabled.traffic && trafficDeltaText && (
                <span className="rounded-md bg-blue-100 px-1.5 py-0.5 font-mono text-[9px] font-extrabold text-blue-700">
                  {trafficDeltaText}
                </span>
              )}
              {typeof currentTraffic === 'number' && (
                <span className="rounded-md bg-slate-100/90 px-1.5 py-0.5 font-mono text-[9px] font-semibold text-slate-500">
                  Şu an: {currentTraffic.toFixed(1)} km/s
                </span>
              )}
            </div>
          </div>
          {enabled.traffic && (
            <div className="mt-2 space-y-1.5">
              <div className="flex items-center overflow-hidden rounded-lg border border-blue-200 bg-white focus-within:border-blue-400 focus-within:ring-2 focus-within:ring-blue-100">
                <input
                  type="number"
                  step="0.5"
                  min="1"
                  max="120"
                  value={values.traffic}
                  onChange={(e) => updateValue('traffic', e.target.value)}
                  className="w-full bg-transparent px-2.5 py-1.5 font-mono text-xs font-extrabold text-slate-800 focus:outline-none"
                  placeholder="Örn: 11"
                />
                <span className="shrink-0 border-l border-blue-100 bg-blue-50/70 px-2.5 py-1.5 text-[10px] font-bold text-blue-700">
                  km/s
                </span>
              </div>
              {availableCorridors.length > 0 && (
                <div className="flex flex-wrap items-center gap-1">
                  <span className="inline-flex items-center gap-0.5 text-[9px] font-bold text-slate-400">
                    <Route className="h-2.5 w-2.5" />
                    Yol:
                  </span>
                  {availableCorridors.map((road) => {
                    const isPicked = selectedRoads.includes(road)
                    return (
                      <button
                        key={road}
                        type="button"
                        onClick={() => toggleRoad(road)}
                        className={`rounded-md px-1.5 py-0.5 text-[9px] font-bold transition-all ${
                          isPicked
                            ? 'bg-blue-600 text-white shadow-sm'
                            : 'bg-white text-slate-700 ring-1 ring-blue-200/80 hover:bg-blue-50'
                        }`}
                      >
                        {road}
                      </button>
                    )
                  })}
                </div>
              )}
            </div>
          )}
        </div>

        {/* Weather */}
        <div
          className={`rounded-xl border p-2.5 transition-all duration-200 ${
            enabled.weather
              ? 'border-cyan-300/80 bg-gradient-to-r from-cyan-50/75 via-white to-white shadow-sm shadow-cyan-500/5'
              : 'border-slate-200/80 bg-white/60 hover:border-slate-300/80'
          }`}
        >
          <div className="flex items-center justify-between gap-2">
            <button
              type="button"
              onClick={() => toggleDomain('weather')}
              className="flex cursor-pointer items-center gap-2 text-left font-bold text-slate-800"
            >
              <span
                className={`relative inline-flex h-4 w-7 shrink-0 items-center rounded-full transition-colors ${
                  enabled.weather ? 'bg-cyan-600' : 'bg-slate-300'
                }`}
              >
                <span
                  className={`inline-block h-3 w-3 transform rounded-full bg-white shadow transition-transform ${
                    enabled.weather ? 'translate-x-3.5' : 'translate-x-0.5'
                  }`}
                />
              </span>
              <span
                className={`flex h-6 w-6 items-center justify-center rounded-lg ${
                  enabled.weather
                    ? 'bg-cyan-100 text-cyan-600 ring-1 ring-cyan-200/70'
                    : 'bg-slate-100 text-slate-400'
                }`}
              >
                <CloudLightning className="h-3.5 w-3.5" />
              </span>
              <span className={enabled.weather ? 'text-slate-900' : 'text-slate-500'}>
                Hava Durumu
              </span>
            </button>
            <div className="flex items-center gap-1.5">
              {enabled.weather && weatherMode === 'temp' && tempDeltaText && (
                <span className="rounded-md bg-cyan-100 px-1.5 py-0.5 font-mono text-[9px] font-extrabold text-cyan-800">
                  {tempDeltaText}
                </span>
              )}
              {typeof currentTemp === 'number' && weatherMode === 'temp' && (
                <span className="rounded-md bg-slate-100/90 px-1.5 py-0.5 font-mono text-[9px] font-semibold text-slate-500">
                  Şu an: {currentTemp.toFixed(1)} °C
                </span>
              )}
            </div>
          </div>
          {enabled.weather && (
            <div className="mt-2 space-y-1.5">
              <div className="flex items-center gap-1.5">
                <select
                  value={weatherMode}
                  onChange={(e) => {
                    setWeatherMode(e.target.value)
                    setErrorMsg('')
                  }}
                  className="rounded-lg border border-cyan-200 bg-white px-2 py-1.5 text-[10px] font-bold text-slate-700 focus:border-cyan-400 focus:outline-none focus:ring-2 focus:ring-cyan-100"
                >
                  <option value="temp">Sıcaklık</option>
                  <option value="wind">Rüzgar</option>
                </select>
                {weatherMode === 'wind' ? (
                  <div className="flex flex-1 items-center overflow-hidden rounded-lg border border-cyan-200 bg-white focus-within:border-cyan-400 focus-within:ring-2 focus-within:ring-cyan-100">
                    <input
                      type="number"
                      step="1"
                      min="5"
                      max="220"
                      value={values.weather_wind}
                      onChange={(e) => updateValue('weather_wind', e.target.value)}
                      className="w-full bg-transparent px-2.5 py-1.5 font-mono text-xs font-extrabold text-slate-800 focus:outline-none"
                      placeholder="Örn: 82"
                    />
                    <span className="shrink-0 border-l border-cyan-100 bg-cyan-50/70 px-2.5 py-1.5 text-[10px] font-bold text-cyan-700">
                      km/s
                    </span>
                  </div>
                ) : (
                  <div className="flex flex-1 items-center overflow-hidden rounded-lg border border-cyan-200 bg-white focus-within:border-cyan-400 focus-within:ring-2 focus-within:ring-cyan-100">
                    <input
                      type="number"
                      step="0.5"
                      value={values.weather_temp}
                      onChange={(e) => updateValue('weather_temp', e.target.value)}
                      className="w-full bg-transparent px-2.5 py-1.5 font-mono text-xs font-extrabold text-slate-800 focus:outline-none"
                      placeholder="Örn: 32 veya -4"
                    />
                    <span className="shrink-0 border-l border-cyan-100 bg-cyan-50/70 px-2.5 py-1.5 text-[10px] font-bold text-cyan-700">
                      °C
                    </span>
                  </div>
                )}
              </div>
              <div className="flex flex-wrap items-center gap-1">
                <span className="text-[9px] font-bold text-slate-400">Hızlı:</span>
                {weatherMode === 'wind'
                  ? [
                      { label: 'Kuvvetli (55)', val: '55' },
                      { label: 'Fırtına (85)', val: '85' },
                      { label: 'Kasırga (115)', val: '115' },
                    ].map((opt) => (
                      <button
                        key={opt.val}
                        type="button"
                        onClick={() => updateValue('weather_wind', opt.val)}
                        className={`rounded-md px-2 py-0.5 text-[9px] font-bold transition-all ${
                          values.weather_wind === opt.val
                            ? 'bg-cyan-600 text-white shadow-sm'
                            : 'bg-white text-slate-700 ring-1 ring-cyan-200/80 hover:bg-cyan-50'
                        }`}
                      >
                        {opt.label}
                      </button>
                    ))
                  : [
                      { label: 'Sıcak (32°C)', val: '32' },
                      { label: 'Aşırı (38°C)', val: '38' },
                      { label: 'Don (-4°C)', val: '-4' },
                    ].map((opt) => (
                      <button
                        key={opt.val}
                        type="button"
                        onClick={() => updateValue('weather_temp', opt.val)}
                        className={`rounded-md px-2 py-0.5 text-[9px] font-bold transition-all ${
                          values.weather_temp === opt.val
                            ? 'bg-cyan-600 text-white shadow-sm'
                            : 'bg-white text-slate-700 ring-1 ring-cyan-200/80 hover:bg-cyan-50'
                        }`}
                      >
                        {opt.label}
                      </button>
                    ))}
              </div>
            </div>
          )}
        </div>

        {/* Air Quality */}
        <div
          className={`rounded-xl border p-2.5 transition-all duration-200 ${
            enabled.air_quality
              ? 'border-emerald-300/80 bg-gradient-to-r from-emerald-50/75 via-white to-white shadow-sm shadow-emerald-500/5'
              : 'border-slate-200/80 bg-white/60 hover:border-slate-300/80'
          }`}
        >
          <div className="flex items-center justify-between gap-2">
            <button
              type="button"
              onClick={() => toggleDomain('air_quality')}
              className="flex cursor-pointer items-center gap-2 text-left font-bold text-slate-800"
            >
              <span
                className={`relative inline-flex h-4 w-7 shrink-0 items-center rounded-full transition-colors ${
                  enabled.air_quality ? 'bg-emerald-600' : 'bg-slate-300'
                }`}
              >
                <span
                  className={`inline-block h-3 w-3 transform rounded-full bg-white shadow transition-transform ${
                    enabled.air_quality ? 'translate-x-3.5' : 'translate-x-0.5'
                  }`}
                />
              </span>
              <span
                className={`flex h-6 w-6 items-center justify-center rounded-lg ${
                  enabled.air_quality
                    ? 'bg-emerald-100 text-emerald-600 ring-1 ring-emerald-200/70'
                    : 'bg-slate-100 text-slate-400'
                }`}
              >
                <Wind className="h-3.5 w-3.5" />
              </span>
              <span className={enabled.air_quality ? 'text-slate-900' : 'text-slate-500'}>
                Hava Kalitesi
              </span>
            </button>
            <div className="flex items-center gap-1.5">
              {enabled.air_quality && aqiDeltaText && (
                <span className="rounded-md bg-emerald-100 px-1.5 py-0.5 font-mono text-[9px] font-extrabold text-emerald-700">
                  {aqiDeltaText}
                </span>
              )}
              {typeof currentAqi === 'number' && (
                <span className="rounded-md bg-slate-100/90 px-1.5 py-0.5 font-mono text-[9px] font-semibold text-slate-500">
                  Şu an: {Math.round(currentAqi)} puan
                </span>
              )}
            </div>
          </div>
          {enabled.air_quality && (
            <div className="mt-2">
              <div className="flex items-center overflow-hidden rounded-lg border border-emerald-200 bg-white focus-within:border-emerald-400 focus-within:ring-2 focus-within:ring-emerald-100">
                <input
                  type="number"
                  step="1"
                  min="1"
                  max="500"
                  value={values.air_quality}
                  onChange={(e) => updateValue('air_quality', e.target.value)}
                  className="w-full bg-transparent px-2.5 py-1.5 font-mono text-xs font-extrabold text-slate-800 focus:outline-none"
                  placeholder="Örn: 140"
                />
                <span className="shrink-0 border-l border-emerald-100 bg-emerald-50/70 px-2.5 py-1.5 text-[10px] font-bold text-emerald-700">
                  puan
                </span>
              </div>
            </div>
          )}
        </div>

        {/* Energy */}
        <div
          className={`rounded-xl border p-2.5 transition-all duration-200 ${
            enabled.energy
              ? 'border-amber-300/80 bg-gradient-to-r from-amber-50/75 via-white to-white shadow-sm shadow-amber-500/5'
              : 'border-slate-200/80 bg-white/60 hover:border-slate-300/80'
          }`}
        >
          <div className="flex items-center justify-between gap-2">
            <button
              type="button"
              onClick={() => toggleDomain('energy')}
              className="flex cursor-pointer items-center gap-2 text-left font-bold text-slate-800"
            >
              <span
                className={`relative inline-flex h-4 w-7 shrink-0 items-center rounded-full transition-colors ${
                  enabled.energy ? 'bg-amber-500' : 'bg-slate-300'
                }`}
              >
                <span
                  className={`inline-block h-3 w-3 transform rounded-full bg-white shadow transition-transform ${
                    enabled.energy ? 'translate-x-3.5' : 'translate-x-0.5'
                  }`}
                />
              </span>
              <span
                className={`flex h-6 w-6 items-center justify-center rounded-lg ${
                  enabled.energy
                    ? 'bg-amber-100 text-amber-600 ring-1 ring-amber-200/70'
                    : 'bg-slate-100 text-slate-400'
                }`}
              >
                <Zap className="h-3.5 w-3.5" />
              </span>
              <span className={enabled.energy ? 'text-slate-900' : 'text-slate-500'}>
                Enerji Yükü
              </span>
            </button>
            <div className="flex items-center gap-1.5">
              {enabled.energy && energyDeltaText && (
                <span className="rounded-md bg-amber-100 px-1.5 py-0.5 font-mono text-[9px] font-extrabold text-amber-800">
                  {energyDeltaText}
                </span>
              )}
              {typeof currentEnergy === 'number' && (
                <span className="rounded-md bg-slate-100/90 px-1.5 py-0.5 font-mono text-[9px] font-semibold text-slate-500">
                  Şu an: {Math.round(currentEnergy)} MW
                </span>
              )}
            </div>
          </div>
          {enabled.energy && (
            <div className="mt-2 flex items-center gap-1.5">
              <select
                value={energyMode}
                onChange={(e) => {
                  const next = e.target.value
                  setEnergyMode(next)
                  if (typeof currentEnergy === 'number' && currentEnergy > 0) {
                    const suggested =
                      next === 'high'
                        ? Math.round(currentEnergy * 1.4)
                        : Math.max(15, Math.round(currentEnergy * 0.6))
                    setValues((prev) => ({ ...prev, energy: String(suggested) }))
                  }
                }}
                className="rounded-lg border border-amber-200 bg-white px-2 py-1.5 text-[10px] font-bold text-slate-700 focus:border-amber-400 focus:outline-none focus:ring-2 focus:ring-amber-100"
              >
                <option value="high">Yüksek Yük</option>
                <option value="low">Düşük Yük</option>
              </select>
              <div className="flex flex-1 items-center overflow-hidden rounded-lg border border-amber-200 bg-white focus-within:border-amber-400 focus-within:ring-2 focus-within:ring-amber-100">
                <input
                  type="number"
                  step="5"
                  min="1"
                  max="2000"
                  value={values.energy}
                  onChange={(e) => updateValue('energy', e.target.value)}
                  className="w-full bg-transparent px-2.5 py-1.5 font-mono text-xs font-extrabold text-slate-800 focus:outline-none"
                  placeholder="Örn: 520"
                />
                <span className="shrink-0 border-l border-amber-100 bg-amber-50/70 px-2.5 py-1.5 text-[10px] font-bold text-amber-800">
                  MW
                </span>
              </div>
            </div>
          )}
        </div>
      </div>

      {/* Multi-impact correlation hint */}
      {expectedCompositeHint && (
        <div className="mt-2.5 flex items-center gap-2 rounded-xl bg-gradient-to-r from-indigo-50 via-violet-50/70 to-white px-2.5 py-2 text-[10px] font-bold text-indigo-800 ring-1 ring-indigo-200/80">
          <span className="flex h-5 w-5 shrink-0 items-center justify-center rounded-md bg-indigo-600 text-white shadow-sm">
            <GitMerge className="h-3 w-3" />
          </span>
          <span>{expectedCompositeHint}</span>
        </div>
      )}

      {errorMsg && (
        <p className="mt-2 rounded-lg bg-rose-50 px-2.5 py-1.5 text-[10px] font-bold text-rose-700 ring-1 ring-rose-200">
          {errorMsg}
        </p>
      )}

      {/* Action Buttons */}
      <div className="mt-3 flex items-center gap-2">
        <button
          type="submit"
          disabled={submitting || isStopping || isOffline}
          className="inline-flex flex-1 items-center justify-center gap-1.5 rounded-xl bg-gradient-to-r from-fuchsia-600 via-purple-600 to-indigo-600 px-3 py-2 text-xs font-extrabold text-white shadow-md shadow-fuchsia-500/20 transition-all hover:brightness-105 active:scale-[0.99] disabled:cursor-not-allowed disabled:opacity-50"
        >
          <Play className="h-3.5 w-3.5 fill-current" />
          {submitting ? 'Gönderiliyor...' : 'Testi Başlat'}
        </button>

        {(remainingSec > 0 || isStopping) && (
          <button
            type="button"
            onClick={handleStop}
            disabled={submitting || isStopping}
            className={`relative inline-flex min-w-[116px] items-center justify-center gap-1.5 overflow-hidden rounded-xl px-3 py-2 text-xs font-bold text-white shadow-sm transition-all ${
              isStopping
                ? 'cursor-wait bg-rose-600 shadow-rose-500/20'
                : 'bg-slate-800 hover:bg-slate-900 active:scale-[0.99]'
            }`}
            title="Aktif test enjeksiyonunu durdur ve temizle"
          >
            <span className="relative z-10 inline-flex items-center gap-1.5">
              {isStopping ? (
                <Loader2 className="h-3.5 w-3.5 animate-spin" />
              ) : (
                <Square className="h-3 w-3 fill-current" />
              )}
              {isStopping ? 'Durduruluyor' : `Durdur (${remainingSec}s)`}
            </span>
            {isStopping && (
              <span
                className="pointer-events-none absolute bottom-0 left-0 h-0.5 bg-white/80 transition-[width] duration-75 ease-linear"
                style={{ width: `${stopProgress}%` }}
              />
            )}
          </button>
        )}
      </div>
    </form>
  )
}

export default TestAnomalyPanel

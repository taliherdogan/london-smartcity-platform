import React, { useEffect, useMemo, useState } from 'react'
import {
  CloudLightning,
  FlaskConical,
  GitMerge,
  Play,
  Square,
  TrafficCone,
  Wind,
  Zap,
} from 'lucide-react'

const FALLBACK_DISTRICTS = [
  { district_id: 'westminster', district_name: 'Westminster' },
  { district_id: 'camden', district_name: 'Camden' },
  { district_id: 'hackney', district_name: 'Hackney' },
  { district_id: 'greenwich', district_name: 'Greenwich' },
  { district_id: 'lambeth', district_name: 'Lambeth' },
]

const DURATION_OPTIONS = [15, 20, 30, 60]

function TestAnomalyPanel({ districts = [], isOffline = false, onClose }) {
  const sortedDistricts = useMemo(() => {
    const src = Array.isArray(districts) && districts.length > 0 ? districts : FALLBACK_DISTRICTS
    return [...src].sort((a, b) =>
      String(a.district_name || '').localeCompare(String(b.district_name || ''), 'tr')
    )
  }, [districts])

  const [districtId, setDistrictId] = useState('westminster')
  const [durationSec, setDurationSec] = useState(20)

  // Enabled domains & user-entered values (default: Traffic + Weather for instant multi-impact)
  const [enabled, setEnabled] = useState({
    traffic: true,
    weather: true,
    air_quality: false,
    energy: false,
  })
  const [weatherMode, setWeatherMode] = useState('wind') // 'wind' (km/s) | 'temp' (°C)
  const [values, setValues] = useState({
    traffic: '8',
    weather_wind: '75',
    weather_temp: '34',
    air_quality: '140',
    energy: '340',
  })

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
    const totalMs = 5000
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

  const toggleDomain = (dom) => {
    setEnabled((prev) => ({ ...prev, [dom]: !prev[dom] }))
    setErrorMsg('')
  }

  const updateValue = (key, val) => {
    setValues((prev) => ({ ...prev, [key]: val }))
    setErrorMsg('')
  }

  const applyPreset = (preset) => {
    setErrorMsg('')
    const energyTarget =
      typeof currentEnergy === 'number' && currentEnergy > 0
        ? String(Math.round(currentEnergy * 1.55))
        : '340'

    if (preset === 'weather_traffic') {
      setEnabled({ traffic: true, weather: true, air_quality: false, energy: false })
      setWeatherMode('wind')
      setValues((v) => ({ ...v, traffic: '8', weather_wind: '75' }))
    } else if (preset === 'traffic_aqi') {
      setEnabled({ traffic: true, weather: false, air_quality: true, energy: false })
      setValues((v) => ({ ...v, traffic: '9', air_quality: '145' }))
    } else if (preset === 'weather_energy') {
      setEnabled({ traffic: false, weather: true, air_quality: false, energy: true })
      setWeatherMode('wind')
      setValues((v) => ({ ...v, weather_wind: '75', energy: energyTarget }))
    } else if (preset === 'multi_3') {
      setEnabled({ traffic: true, weather: true, air_quality: true, energy: false })
      setWeatherMode('wind')
      setValues((v) => ({ ...v, traffic: '8', weather_wind: '75', air_quality: '145' }))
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
        factors.push({ domain: 'traffic', severity: 'warning', subtype: 'low', value: num })
      } else if (dom === 'weather') {
        if (weatherMode === 'wind') {
          const num = Number(values.weather_wind)
          if (!Number.isFinite(num) || num < 0) {
            setErrorMsg('Geçerli bir rüzgar hızı (km/s) girin.')
            return
          }
          factors.push({ domain: 'weather', severity: 'warning', subtype: 'wind', value: num })
        } else {
          const num = Number(values.weather_temp)
          if (!Number.isFinite(num) || num < -30 || num > 55) {
            setErrorMsg('Geçerli bir sıcaklık (-30 ile 55 °C) girin.')
            return
          }
          const refTemp = typeof currentTemp === 'number' ? currentTemp : 12
          factors.push({
            domain: 'weather',
            severity: 'warning',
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
        factors.push({ domain: 'air_quality', severity: 'warning', subtype: 'high', value: num })
      } else if (dom === 'energy') {
        const num = Number(values.energy)
        if (!Number.isFinite(num) || num <= 0) {
          setErrorMsg('Geçerli bir enerji yükü (MW) girin.')
          return
        }
        const refMw = typeof currentEnergy === 'number' ? currentEnergy : 150
        factors.push({
          domain: 'energy',
          severity: 'warning',
          subtype: num < refMw ? 'low' : 'high',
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
          severity: 'warning',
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

  return (
    <form
      onSubmit={handleTrigger}
      className="mb-3 rounded-xl border border-fuchsia-200/90 bg-gradient-to-b from-fuchsia-50/60 via-white to-white p-3 text-[11px] shadow-sm"
    >
      <div className="mb-2 flex items-center justify-between gap-2">
        <div className="flex items-center gap-1.5 font-extrabold text-fuchsia-950">
          <FlaskConical className="h-3.5 w-3.5 text-fuchsia-600" />
          Test Anomalisi Enjekte Et
        </div>
        {onClose && (
          <button
            type="button"
            onClick={onClose}
            className="text-[10px] font-bold text-slate-400 hover:text-slate-700"
          >
            Kapat
          </button>
        )}
      </div>

      {/* Quick Multi-Impact Presets */}
      <div className="mb-2.5 flex flex-wrap items-center gap-1">
        <span className="text-[9px] font-bold uppercase tracking-wide text-slate-400">Şablon:</span>
        <button
          type="button"
          onClick={() => applyPreset('weather_traffic')}
          className="rounded-md bg-indigo-50 px-1.5 py-0.5 text-[10px] font-bold text-indigo-700 ring-1 ring-indigo-200/70 hover:bg-indigo-100"
        >
          Hava + Trafik
        </button>
        <button
          type="button"
          onClick={() => applyPreset('traffic_aqi')}
          className="rounded-md bg-indigo-50 px-1.5 py-0.5 text-[10px] font-bold text-indigo-700 ring-1 ring-indigo-200/70 hover:bg-indigo-100"
        >
          Trafik + AQI
        </button>
        <button
          type="button"
          onClick={() => applyPreset('weather_energy')}
          className="rounded-md bg-indigo-50 px-1.5 py-0.5 text-[10px] font-bold text-indigo-700 ring-1 ring-indigo-200/70 hover:bg-indigo-100"
        >
          Hava + Enerji
        </button>
        <button
          type="button"
          onClick={() => applyPreset('multi_3')}
          className="rounded-md bg-indigo-50 px-1.5 py-0.5 text-[10px] font-bold text-indigo-700 ring-1 ring-indigo-200/70 hover:bg-indigo-100"
        >
          3 Alan
        </button>
      </div>

      {/* District + Duration */}
      <div className="mb-2.5 grid grid-cols-3 gap-1.5">
        <label className="col-span-2 flex flex-col gap-0.5">
          <span className="text-[9px] font-bold uppercase tracking-wide text-slate-500">İlçe</span>
          <select
            value={districtId}
            onChange={(e) => setDistrictId(e.target.value)}
            className="rounded-lg border border-slate-200 bg-white px-2 py-1 text-[11px] font-bold text-slate-800 focus:border-fuchsia-400 focus:outline-none"
          >
            {sortedDistricts.map((d) => (
              <option key={d.district_id} value={d.district_id}>
                {d.district_name}
              </option>
            ))}
          </select>
        </label>
        <label className="flex flex-col gap-0.5">
          <span className="text-[9px] font-bold uppercase tracking-wide text-slate-500">Süre</span>
          <select
            value={durationSec}
            onChange={(e) => setDurationSec(Number(e.target.value))}
            className="rounded-lg border border-slate-200 bg-white px-2 py-1 text-[11px] font-bold text-slate-800 focus:border-fuchsia-400 focus:outline-none"
          >
            {DURATION_OPTIONS.map((sec) => (
              <option key={sec} value={sec}>
                {sec} sn
              </option>
            ))}
          </select>
        </label>
      </div>

      {/* Domain Value Inputs */}
      <div className="space-y-1.5">
        {/* Traffic */}
        <div
          className={`rounded-lg border p-2 transition-colors ${
            enabled.traffic
              ? 'border-blue-200 bg-blue-50/40'
              : 'border-slate-200/80 bg-slate-50/50 opacity-75'
          }`}
        >
          <div className="flex items-center justify-between gap-2">
            <label className="flex cursor-pointer items-center gap-1.5 font-bold text-slate-800">
              <input
                type="checkbox"
                checked={enabled.traffic}
                onChange={() => toggleDomain('traffic')}
                className="h-3.5 w-3.5 rounded accent-blue-600"
              />
              <TrafficCone className="h-3.5 w-3.5 text-blue-600" />
              <span>Trafik Hızı</span>
            </label>
            {typeof currentTraffic === 'number' && (
              <span className="font-mono text-[9px] font-semibold text-slate-500">
                Şu an: {currentTraffic.toFixed(1)} km/s
              </span>
            )}
          </div>
          {enabled.traffic && (
            <div className="mt-1.5 flex items-center gap-1.5">
              <input
                type="number"
                step="0.5"
                min="1"
                max="120"
                value={values.traffic}
                onChange={(e) => updateValue('traffic', e.target.value)}
                className="w-full rounded-md border border-blue-200 bg-white px-2 py-1 font-mono text-[11px] font-bold text-slate-800 focus:border-blue-400 focus:outline-none"
                placeholder="Örn: 8"
              />
              <span className="shrink-0 text-[10px] font-bold text-slate-500">km/s</span>
            </div>
          )}
        </div>

        {/* Weather */}
        <div
          className={`rounded-lg border p-2 transition-colors ${
            enabled.weather
              ? 'border-cyan-200 bg-cyan-50/40'
              : 'border-slate-200/80 bg-slate-50/50 opacity-75'
          }`}
        >
          <div className="flex items-center justify-between gap-2">
            <label className="flex cursor-pointer items-center gap-1.5 font-bold text-slate-800">
              <input
                type="checkbox"
                checked={enabled.weather}
                onChange={() => toggleDomain('weather')}
                className="h-3.5 w-3.5 rounded accent-cyan-600"
              />
              <CloudLightning className="h-3.5 w-3.5 text-cyan-600" />
              <span>Hava Durumu</span>
            </label>
            {typeof currentTemp === 'number' && (
              <span className="font-mono text-[9px] font-semibold text-slate-500">
                Şu an: {currentTemp.toFixed(1)} °C
              </span>
            )}
          </div>
          {enabled.weather && (
            <div className="mt-1.5 flex items-center gap-1.5">
              <select
                value={weatherMode}
                onChange={(e) => setWeatherMode(e.target.value)}
                className="rounded-md border border-cyan-200 bg-white px-1.5 py-1 text-[10px] font-bold text-slate-700 focus:border-cyan-400 focus:outline-none"
              >
                <option value="wind">Rüzgar</option>
                <option value="temp">Sıcaklık</option>
              </select>
              <input
                type="number"
                step="0.5"
                value={weatherMode === 'wind' ? values.weather_wind : values.weather_temp}
                onChange={(e) =>
                  updateValue(
                    weatherMode === 'wind' ? 'weather_wind' : 'weather_temp',
                    e.target.value
                  )
                }
                className="w-full rounded-md border border-cyan-200 bg-white px-2 py-1 font-mono text-[11px] font-bold text-slate-800 focus:border-cyan-400 focus:outline-none"
                placeholder={weatherMode === 'wind' ? 'Örn: 75' : 'Örn: 34 veya -4'}
              />
              <span className="shrink-0 text-[10px] font-bold text-slate-500">
                {weatherMode === 'wind' ? 'km/s' : '°C'}
              </span>
            </div>
          )}
        </div>

        {/* Air Quality */}
        <div
          className={`rounded-lg border p-2 transition-colors ${
            enabled.air_quality
              ? 'border-emerald-200 bg-emerald-50/40'
              : 'border-slate-200/80 bg-slate-50/50 opacity-75'
          }`}
        >
          <div className="flex items-center justify-between gap-2">
            <label className="flex cursor-pointer items-center gap-1.5 font-bold text-slate-800">
              <input
                type="checkbox"
                checked={enabled.air_quality}
                onChange={() => toggleDomain('air_quality')}
                className="h-3.5 w-3.5 rounded accent-emerald-600"
              />
              <Wind className="h-3.5 w-3.5 text-emerald-600" />
              <span>Hava Kalitesi</span>
            </label>
            {typeof currentAqi === 'number' && (
              <span className="font-mono text-[9px] font-semibold text-slate-500">
                Şu an: {Math.round(currentAqi)} puan
              </span>
            )}
          </div>
          {enabled.air_quality && (
            <div className="mt-1.5 flex items-center gap-1.5">
              <input
                type="number"
                step="1"
                min="1"
                max="500"
                value={values.air_quality}
                onChange={(e) => updateValue('air_quality', e.target.value)}
                className="w-full rounded-md border border-emerald-200 bg-white px-2 py-1 font-mono text-[11px] font-bold text-slate-800 focus:border-emerald-400 focus:outline-none"
                placeholder="Örn: 140"
              />
              <span className="shrink-0 text-[10px] font-bold text-slate-500">puan</span>
            </div>
          )}
        </div>

        {/* Energy */}
        <div
          className={`rounded-lg border p-2 transition-colors ${
            enabled.energy
              ? 'border-amber-200 bg-amber-50/40'
              : 'border-slate-200/80 bg-slate-50/50 opacity-75'
          }`}
        >
          <div className="flex items-center justify-between gap-2">
            <label className="flex cursor-pointer items-center gap-1.5 font-bold text-slate-800">
              <input
                type="checkbox"
                checked={enabled.energy}
                onChange={() => toggleDomain('energy')}
                className="h-3.5 w-3.5 rounded accent-amber-600"
              />
              <Zap className="h-3.5 w-3.5 text-amber-600" />
              <span>Enerji Yükü</span>
            </label>
            {typeof currentEnergy === 'number' && (
              <span className="font-mono text-[9px] font-semibold text-slate-500">
                Şu an: {Math.round(currentEnergy)} MW
              </span>
            )}
          </div>
          {enabled.energy && (
            <div className="mt-1.5 flex items-center gap-1.5">
              <input
                type="number"
                step="5"
                min="1"
                max="2000"
                value={values.energy}
                onChange={(e) => updateValue('energy', e.target.value)}
                className="w-full rounded-md border border-amber-200 bg-white px-2 py-1 font-mono text-[11px] font-bold text-slate-800 focus:border-amber-400 focus:outline-none"
                placeholder="Örn: 340"
              />
              <span className="shrink-0 text-[10px] font-bold text-slate-500">MW</span>
            </div>
          )}
        </div>
      </div>

      {/* Multi-impact correlation hint */}
      {expectedCompositeHint && (
        <div className="mt-2 flex items-center gap-1.5 rounded-lg bg-indigo-50/90 px-2 py-1 text-[10px] font-bold text-indigo-700 ring-1 ring-indigo-200/70">
          <GitMerge className="h-3 w-3 shrink-0" />
          <span>{expectedCompositeHint}</span>
        </div>
      )}

      {errorMsg && (
        <p className="mt-2 rounded-md bg-rose-50 px-2 py-1 text-[10px] font-bold text-rose-700 ring-1 ring-rose-200">
          {errorMsg}
        </p>
      )}

      {/* Action Buttons */}
      <div className="mt-2.5 flex items-center gap-1.5">
        <button
          type="submit"
          disabled={submitting || isStopping || isOffline}
          className="inline-flex flex-1 items-center justify-center gap-1.5 rounded-lg bg-fuchsia-600 px-3 py-1.5 text-[11px] font-extrabold text-white shadow-sm transition-colors hover:bg-fuchsia-700 disabled:cursor-not-allowed disabled:opacity-50"
        >
          <Play className="h-3 w-3 fill-current" />
          {submitting ? 'Gönderiliyor...' : 'Testi Başlat'}
        </button>

        {(remainingSec > 0 || isStopping) && (
          <button
            type="button"
            onClick={handleStop}
            disabled={submitting || isStopping}
            className="relative inline-flex min-w-[104px] items-center justify-center gap-1 overflow-hidden rounded-lg bg-slate-800 px-2.5 py-1.5 text-[11px] font-bold text-white transition-colors hover:bg-slate-900 disabled:cursor-wait"
            title="Aktif test enjeksiyonunu 5 saniye içinde durdur ve temizle"
          >
            {isStopping && (
              <span
                className="pointer-events-none absolute inset-y-0 left-0 bg-rose-600/90 transition-[width] duration-75 ease-linear"
                style={{ width: `${stopProgress}%` }}
              />
            )}
            <span className="relative z-10 inline-flex items-center gap-1">
              <Square className="h-2.5 w-2.5 fill-current" />
              {isStopping ? `Durduruluyor` : `Durdur (${remainingSec}s)`}
            </span>
          </button>
        )}
      </div>
    </form>
  )
}

export default TestAnomalyPanel

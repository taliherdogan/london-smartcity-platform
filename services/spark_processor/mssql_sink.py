"""Persistent Microsoft SQL Server (MSSQL) Sink for Spark Structured Streaming.

Stores all aggregated city snapshots, per-borough measurements, anomaly alerts,
streaming telemetry, and platform state in MSSQL (`SmartCityDB`) so data survives
container recreations and can be queried directly from SSMS / Azure Data Studio
or via the backend API.
"""

from __future__ import annotations

import json
import logging
import os
import re
import time
from datetime import datetime, timedelta, timezone
from typing import Any

try:
    import pymssql  # type: ignore[import-not-found]
except ImportError:  # pragma: no cover - optional in slim unit-test environments
    pymssql = None  # type: ignore[assignment]

logger = logging.getLogger("mssql_sink")

_SAFE_DB_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{0,63}$")


def _parse_iso_utc(ts_iso: str) -> datetime:
    cleaned = ts_iso.strip()
    if cleaned.endswith("Z"):
        cleaned = cleaned[:-1] + "+00:00"
    dt = datetime.fromisoformat(cleaned)
    if dt.tzinfo is not None:
        return dt.astimezone(timezone.utc).replace(tzinfo=None)
    return dt


def _utc_to_london_naive(dt_utc_naive: datetime) -> datetime:
    dt_utc = dt_utc_naive.replace(tzinfo=timezone.utc)
    year = dt_utc.year
    mar31 = datetime(year, 3, 31, 1, 0, tzinfo=timezone.utc)
    bst_start = mar31 - timedelta(days=(mar31.weekday() + 1) % 7)
    oct31 = datetime(year, 10, 31, 1, 0, tzinfo=timezone.utc)
    bst_end = oct31 - timedelta(days=(oct31.weekday() + 1) % 7)
    offset = timedelta(hours=1) if bst_start <= dt_utc < bst_end else timedelta(0)
    return (dt_utc + offset).replace(tzinfo=None)


class MSSQLSink:
    """Resilient, non-fatal MSSQL persistence sink for Spark micro-batches."""

    def __init__(
        self,
        *,
        enabled: bool | None = None,
        host: str | None = None,
        port: int | None = None,
        database: str | None = None,
        user: str | None = None,
        password: str | None = None,
        retention_days: int | None = None,
    ) -> None:
        raw_enabled = os.getenv("MSSQL_ENABLED", "true").lower() in ("1", "true", "yes")
        self.enabled = raw_enabled if enabled is None else enabled
        self.host = host or os.getenv("MSSQL_HOST", "mssql")
        self.port = port if port is not None else int(os.getenv("MSSQL_PORT", "1433"))
        self.database = database or os.getenv("MSSQL_DATABASE", "SmartCityDB")
        self.user = user or os.getenv("MSSQL_USER", "sa")
        self.password = password or os.getenv("MSSQL_PASSWORD", "SmartCity#2026!")
        self.retention_days = (
            retention_days
            if retention_days is not None
            else max(0, int(os.getenv("MSSQL_RETENTION_DAYS", "90")))
        )

        if not _SAFE_DB_RE.match(self.database):
            raise ValueError(f"Unsafe MSSQL database name: {self.database!r}")

        self._conn: Any = None
        self._schema_ready = False
        self._batches_written = 0
        self._consecutive_failures = 0
        self._backoff_until = 0.0

    def is_available(self) -> bool:
        return self.enabled and pymssql is not None

    def _in_backoff(self) -> bool:
        return self._backoff_until > 0.0 and time.monotonic() < self._backoff_until

    def _record_failure(self) -> None:
        self._consecutive_failures += 1
        delay = min(60.0, 5.0 * (2 ** min(self._consecutive_failures - 1, 4)))
        self._backoff_until = time.monotonic() + delay

    def _record_success(self) -> None:
        self._consecutive_failures = 0
        self._backoff_until = 0.0

    def _connect(self, database: str | None = None, timeout: int = 5, autocommit: bool = False) -> Any:
        if pymssql is None:
            raise RuntimeError("pymssql is not installed")
        return pymssql.connect(
            server=self.host,
            port=str(self.port),
            user=self.user,
            password=self.password,
            database=database or self.database,
            login_timeout=timeout,
            timeout=timeout,
            autocommit=autocommit,
            charset="UTF-8",
        )

    def _get_conn(self) -> Any:
        if self._conn is None:
            if not self._schema_ready:
                if not self.ensure_schema(retries=1, delay_sec=0.5):
                    raise RuntimeError("MSSQL schema not ready")
            self._conn = self._connect(self.database, timeout=5, autocommit=False)
        return self._conn

    def close(self) -> None:
        if self._conn is not None:
            try:
                self._conn.close()
            except Exception:
                pass
            self._conn = None

    def ensure_schema(self, retries: int = 15, delay_sec: float = 2.0) -> bool:
        """Create SmartCityDB, tables, indexes, and SSMS views idempotently."""
        if not self.is_available():
            logger.info("MSSQL sink disabled or pymssql unavailable; skipping schema init.")
            return False

        last_err: Exception | None = None
        for attempt in range(1, retries + 1):
            master_conn = None
            db_conn = None
            try:
                master_conn = self._connect("master", timeout=10, autocommit=True)
                with master_conn.cursor() as cur:
                    cur.execute(
                        f"IF DB_ID(N'{self.database}') IS NULL CREATE DATABASE [{self.database}];"
                    )
                master_conn.close()
                master_conn = None

                db_conn = self._connect(self.database, timeout=15, autocommit=True)
                with db_conn.cursor() as cur:
                    for stmt in _DDL_STATEMENTS:
                        cur.execute(stmt)
                db_conn.close()
                db_conn = None

                self._schema_ready = True
                logger.info(
                    "MSSQL schema ready | server=%s:%d | db=%s",
                    self.host,
                    self.port,
                    self.database,
                )
                return True
            except Exception as exc:
                last_err = exc
                for c in (master_conn, db_conn):
                    if c is not None:
                        try:
                            c.close()
                        except Exception:
                            pass
                if attempt < retries:
                    logger.info(
                        "Waiting for MSSQL (%s:%d) attempt %d/%d: %s",
                        self.host,
                        self.port,
                        attempt,
                        retries,
                        exc,
                    )
                    time.sleep(delay_sec)

        logger.warning("MSSQL schema init failed after %d attempts: %s", retries, last_err)
        return False

    def restore_state(self) -> dict[str, Any] | None:
        """Recover cumulative counters, Z-score windows, recent alerts & timeseries from MSSQL."""
        if not self.is_available():
            return None
        try:
            conn = self._get_conn()
            result: dict[str, Any] = {
                "cumulative_events": 0,
                "cumulative_alerts": 0,
                "window_history": {},
                "recent_alerts": [],
                "timeseries": [],
            }
            with conn.cursor(as_dict=True) as cur:
                cur.execute(
                    """
                    SELECT toplam_olay_sayisi, toplam_uyari_sayisi, pencere_gecmisi_json
                    FROM dbo.platform_durumu
                    WHERE durum_anahtari = N'spark_streaming'
                    """
                )
                row = cur.fetchone()
                if row:
                    result["cumulative_events"] = max(0, int(row.get("toplam_olay_sayisi") or 0))
                    result["cumulative_alerts"] = max(0, int(row.get("toplam_uyari_sayisi") or 0))
                    raw_win = row.get("pencere_gecmisi_json")
                    if isinstance(raw_win, str) and raw_win:
                        try:
                            parsed_win = json.loads(raw_win)
                            if isinstance(parsed_win, dict):
                                result["window_history"] = parsed_win
                        except Exception:
                            pass

                cur.execute(
                    """
                    SELECT TOP 30
                        uyari_id, kayit_zamani_utc, bolge_id, bolge_adi, alan,
                        metrik_etiketi, birim, seviye, tespit_yontemi, z_skoru,
                        olculen_deger, referans_deger, esik_etiketi, aciklama, test_enjekte,
                        durum, baslangic_zamani_utc, bitis_zamani_utc, sure_sn,
                        pik_deger, tekrar_sayisi, gruplu, etkilenen_bolge_sayisi,
                        iliskili_alanlar_json, etkilenen_bolgeler_json, korelasyon_kurali
                    FROM dbo.anomali_uyarilari
                    ORDER BY COALESCE(bitis_zamani_utc, kayit_zamani_utc) DESC, kayit_zamani_utc DESC, id DESC
                    """
                )
                alerts_out: list[dict[str, Any]] = []
                for al in cur.fetchall() or []:
                    rec_at = al["kayit_zamani_utc"]
                    ts_iso = (
                        rec_at.replace(tzinfo=timezone.utc).isoformat()
                        if isinstance(rec_at, datetime)
                        else str(rec_at)
                    )
                    st_at = al.get("baslangic_zamani_utc")
                    started_iso = (
                        st_at.replace(tzinfo=timezone.utc).isoformat()
                        if isinstance(st_at, datetime)
                        else ts_iso
                    )
                    res_at = al.get("bitis_zamani_utc")
                    resolved_iso = (
                        res_at.replace(tzinfo=timezone.utc).isoformat()
                        if isinstance(res_at, datetime)
                        else None
                    )
                    method = al.get("tespit_yontemi") or ""
                    z_val = float(al["z_skoru"]) if al.get("z_skoru") is not None else 0.0
                    val = float(al["olculen_deger"]) if al.get("olculen_deger") is not None else 0.0
                    peak_val = float(al["pik_deger"]) if al.get("pik_deger") is not None else val
                    ref_val = float(al["referans_deger"]) if al.get("referans_deger") is not None else None
                    is_low = (ref_val is not None and val < ref_val) or (ref_val is None and z_val < 0)

                    related_domains: list[str] = []
                    raw_rel = al.get("iliskili_alanlar_json")
                    if isinstance(raw_rel, str) and raw_rel:
                        try:
                            parsed_rel = json.loads(raw_rel)
                            if isinstance(parsed_rel, list):
                                related_domains = [str(x) for x in parsed_rel]
                        except Exception:
                            pass

                    affected_districts: list[str] = []
                    raw_aff = al.get("etkilenen_bolgeler_json")
                    if isinstance(raw_aff, str) and raw_aff:
                        try:
                            parsed_aff = json.loads(raw_aff)
                            if isinstance(parsed_aff, list):
                                affected_districts = [str(x) for x in parsed_aff]
                        except Exception:
                            pass

                    alerts_out.append(
                        {
                            "alert_id": al["uyari_id"],
                            "timestamp": ts_iso,
                            "started_at": started_iso,
                            "last_seen_at": resolved_iso or ts_iso,
                            "resolved_at": resolved_iso,
                            "status": str(al.get("durum") or "resolved"),
                            "duration_sec": int(al.get("sure_sn") or 0),
                            "district_id": al["bolge_id"],
                            "district_name": al["bolge_adi"],
                            "domain": al["alan"],
                            "metric_label": al.get("metrik_etiketi") or "",
                            "unit": al.get("birim") or "",
                            "severity": al["seviye"],
                            "method": method,
                            "z_score": z_val,
                            "value": val,
                            "peak_value": peak_val,
                            "baseline_value": ref_val,
                            "baseline_label": (
                                "Londra Medyanı"
                                if "Mekansal" in method and "EWMA" not in method
                                else "Adaptif Normal (EWMA)"
                            ),
                            "direction": "low" if is_low else "high",
                            "threshold_label": al.get("esik_etiketi") or "",
                            "message": al.get("aciklama") or "",
                            "injected": bool(al.get("test_enjekte")),
                            "occurrence_count": int(al.get("tekrar_sayisi") or 1),
                            "is_grouped": bool(al.get("gruplu")),
                            "affected_count": int(al.get("etkilenen_bolge_sayisi") or 1),
                            "related_domains": related_domains,
                            "affected_districts": affected_districts,
                            "correlation_rule": al.get("korelasyon_kurali") or None,
                        }
                    )
                result["recent_alerts"] = alerts_out

                cur.execute(
                    """
                    WITH recent_batches AS (
                        SELECT TOP 60
                            kayit_zamani_utc,
                            batch_no,
                            islenen_hiz_olay_sn,
                            p50_gecikme_ms
                        FROM dbo.batch_telemetri
                        ORDER BY kayit_zamani_utc DESC, id DESC
                    )
                    SELECT
                        t.kayit_zamani_utc,
                        t.islenen_hiz_olay_sn,
                        t.p50_gecikme_ms,
                        MAX(CASE WHEN s.alan = N'traffic' THEN s.ortalama_deger END) AS traffic,
                        MAX(CASE WHEN s.alan = N'weather' THEN s.ortalama_deger END) AS weather,
                        MAX(CASE WHEN s.alan = N'air_quality' THEN s.ortalama_deger END) AS air_quality,
                        MAX(CASE WHEN s.alan = N'energy' THEN s.ortalama_deger END) AS energy
                    FROM recent_batches t
                    LEFT JOIN dbo.alan_ozetleri s
                        ON s.kayit_zamani_utc = t.kayit_zamani_utc AND s.batch_no = t.batch_no
                    GROUP BY t.kayit_zamani_utc, t.batch_no, t.islenen_hiz_olay_sn, t.p50_gecikme_ms
                    ORDER BY t.kayit_zamani_utc DESC
                    """
                )
                ts_rows = list(reversed(cur.fetchall() or []))
                ts_out: list[dict[str, Any]] = []
                for tr in ts_rows:
                    rec_at = tr["kayit_zamani_utc"]
                    if isinstance(rec_at, datetime):
                        lon_dt = _utc_to_london_naive(rec_at)
                        ts_iso = rec_at.replace(tzinfo=timezone.utc).isoformat()
                        time_label = lon_dt.strftime("%H:%M:%S")
                    else:
                        ts_iso = str(rec_at)
                        time_label = ts_iso[11:19]
                    ts_out.append(
                        {
                            "time": time_label,
                            "timestamp": ts_iso,
                            "traffic": tr.get("traffic"),
                            "weather": tr.get("weather"),
                            "air_quality": tr.get("air_quality"),
                            "energy": tr.get("energy"),
                            "throughput_eps": tr.get("islenen_hiz_olay_sn"),
                            "latency_ms": tr.get("p50_gecikme_ms"),
                        }
                    )
                result["timeseries"] = ts_out

            return result
        except Exception as exc:
            logger.warning("Non-fatal MSSQL state restore warning: %s", exc)
            self.close()
            return None

    def save_batch(
        self,
        *,
        batch_id: int,
        ts_iso: str,
        domains_summary: dict[str, dict[str, Any]],
        districts_map: dict[str, dict[str, Any]],
        new_alerts: list[dict[str, Any]],
        perf_snapshot: dict[str, Any],
        window_history: dict[tuple[str, str], Any],
    ) -> bool:
        """Persist one micro-batch atomically to MSSQL; reconnect once on transient error."""
        if not self.is_available():
            return False

        rec_utc = _parse_iso_utc(ts_iso)
        lon_naive = _utc_to_london_naive(rec_utc)

        domain_rows = [
            (
                rec_utc,
                lon_naive,
                batch_id,
                dom,
                info.get("metric_name"),
                float(info["avg_value"]),
                float(info["min_value"]) if info.get("min_value") is not None else None,
                float(info["max_value"]) if info.get("max_value") is not None else None,
                info.get("unit"),
                int(info.get("event_count", 0)),
                info.get("data_source"),
                json.dumps(info.get("secondary", {}), separators=(",", ":")),
            )
            for dom, info in domains_summary.items()
        ]

        district_rows = []
        for did, entry in districts_map.items():
            dname = entry.get("district_name") or did
            ztype = entry.get("zone_type") or "urban"
            status = entry.get("status") or "normal"
            disruptions = int(entry.get("tfl_disruptions") or 0)
            for dom, m in (entry.get("metrics") or {}).items():
                district_rows.append(
                    (
                        rec_utc,
                        lon_naive,
                        batch_id,
                        did,
                        dname,
                        ztype,
                        dom,
                        float(m["avg"]),
                        float(m["min"]) if m.get("min") is not None else None,
                        float(m["max"]) if m.get("max") is not None else None,
                        int(m.get("count", 0)),
                        status,
                        disruptions if dom == "traffic" else 0,
                    )
                )

        alert_rows = []
        for al in new_alerts:
            started_utc = _parse_iso_utc(str(al["started_at"])) if al.get("started_at") else rec_utc
            resolved_utc = _parse_iso_utc(str(al["resolved_at"])) if al.get("resolved_at") else None
            val_f = float(al["value"]) if al.get("value") is not None else None
            peak_f = float(al["peak_value"]) if al.get("peak_value") is not None else val_f
            rel_json = json.dumps(al.get("related_domains") or [], separators=(",", ":"))
            aff_json = json.dumps(al.get("affected_districts") or [], separators=(",", ":"))
            alert_rows.append(
                (
                    str(al["alert_id"]),
                    rec_utc,
                    lon_naive,
                    str(al["district_id"]),
                    str(al["district_name"]),
                    str(al["domain"]),
                    str(al.get("metric_label") or ""),
                    str(al.get("unit") or ""),
                    str(al["severity"]),
                    str(al.get("method") or ""),
                    float(al["z_score"]) if al.get("z_score") is not None else None,
                    val_f,
                    float(al["baseline_value"]) if al.get("baseline_value") is not None else None,
                    str(al.get("threshold_label") or ""),
                    str(al.get("message") or ""),
                    1 if al.get("injected") else 0,
                    str(al.get("status") or "active"),
                    started_utc,
                    resolved_utc,
                    int(al.get("duration_sec") or 0),
                    peak_f,
                    int(al.get("occurrence_count") or 1),
                    1 if al.get("is_grouped") else 0,
                    int(al.get("affected_count") or 1),
                    rel_json,
                    aff_json,
                    str(al["correlation_rule"]) if al.get("correlation_rule") else None,
                )
            )

        telemetry_row = (
            rec_utc,
            batch_id,
            int(perf_snapshot.get("target_rate_eps") or 0),
            float(perf_snapshot.get("throughput_eps") or 0.0),
            int(perf_snapshot.get("batch_events") or 0),
            float(perf_snapshot.get("avg_latency_ms") or 0.0),
            float(perf_snapshot.get("p50_latency_ms") or 0.0),
            float(perf_snapshot.get("p95_latency_ms") or 0.0),
            float(perf_snapshot.get("spark_batch_ms") or 0.0),
            int(perf_snapshot.get("cumulative_events") or 0),
            int(perf_snapshot.get("cumulative_alerts") or 0),
            str(perf_snapshot.get("backpressure_status") or "healthy"),
            float(perf_snapshot.get("driver_rss_mb") or 0.0),
            float(perf_snapshot.get("lake_size_mb") or 0.0),
        )

        win_json = json.dumps(
            {f"{k[0]}|{k[1]}": list(v) for k, v in window_history.items()},
            separators=(",", ":"),
        )
        cum_events = int(perf_snapshot.get("cumulative_events") or 0)
        cum_alerts = int(perf_snapshot.get("cumulative_alerts") or 0)

        if self._in_backoff():
            return False

        had_cached_conn = self._conn is not None
        max_attempts = 2 if had_cached_conn else 1
        for attempt in range(max_attempts):
            try:
                conn = self._get_conn()
                with conn.cursor() as cur:
                    if domain_rows:
                        cur.executemany(
                            """
                            INSERT INTO dbo.alan_ozetleri (
                                kayit_zamani_utc, londra_zamani, batch_no, alan, metrik_adi,
                                ortalama_deger, en_dusuk_deger, en_yuksek_deger, birim, olay_sayisi,
                                veri_kaynagi, ikincil_metrikler_json
                            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                            """,
                            domain_rows,
                        )
                    if district_rows:
                        cur.executemany(
                            """
                            INSERT INTO dbo.bolge_olcumleri (
                                kayit_zamani_utc, londra_zamani, batch_no, bolge_id, bolge_adi,
                                bolge_tipi, alan, ortalama_deger, en_dusuk_deger, en_yuksek_deger,
                                olay_sayisi, durum, tfl_yol_aksamasi
                            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                            """,
                            district_rows,
                        )
                    for al_row in alert_rows:
                        cur.execute(
                            """
                            IF EXISTS (SELECT 1 FROM dbo.anomali_uyarilari WHERE uyari_id = %s)
                            UPDATE dbo.anomali_uyarilari
                            SET kayit_zamani_utc = %s,
                                londra_zamani = %s,
                                bolge_adi = %s,
                                metrik_etiketi = %s,
                                birim = %s,
                                seviye = %s,
                                tespit_yontemi = %s,
                                z_skoru = %s,
                                olculen_deger = %s,
                                referans_deger = %s,
                                esik_etiketi = %s,
                                aciklama = %s,
                                test_enjekte = %s,
                                durum = %s,
                                bitis_zamani_utc = %s,
                                sure_sn = %s,
                                pik_deger = %s,
                                tekrar_sayisi = %s,
                                gruplu = %s,
                                etkilenen_bolge_sayisi = %s,
                                iliskili_alanlar_json = %s,
                                etkilenen_bolgeler_json = %s,
                                korelasyon_kurali = %s
                            WHERE uyari_id = %s
                            ELSE
                            INSERT INTO dbo.anomali_uyarilari (
                                uyari_id, kayit_zamani_utc, londra_zamani, bolge_id, bolge_adi,
                                alan, metrik_etiketi, birim, seviye, tespit_yontemi, z_skoru,
                                olculen_deger, referans_deger, esik_etiketi, aciklama, test_enjekte,
                                durum, baslangic_zamani_utc, bitis_zamani_utc, sure_sn, pik_deger,
                                tekrar_sayisi, gruplu, etkilenen_bolge_sayisi,
                                iliskili_alanlar_json, etkilenen_bolgeler_json, korelasyon_kurali
                            ) VALUES (
                                %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s,
                                %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s
                            )
                            """,
                            (
                                al_row[0],  # EXISTS uyari_id
                                al_row[1],  # kayit_zamani_utc
                                al_row[2],  # londra_zamani
                                al_row[4],  # bolge_adi
                                al_row[6],  # metrik_etiketi
                                al_row[7],  # birim
                                al_row[8],  # seviye
                                al_row[9],  # tespit_yontemi
                                al_row[10],  # z_skoru
                                al_row[11],  # olculen_deger
                                al_row[12],  # referans_deger
                                al_row[13],  # esik_etiketi
                                al_row[14],  # aciklama
                                al_row[15],  # test_enjekte
                                al_row[16],  # durum
                                al_row[18],  # bitis_zamani_utc
                                al_row[19],  # sure_sn
                                al_row[20],  # pik_deger
                                al_row[21],  # tekrar_sayisi
                                al_row[22],  # gruplu
                                al_row[23],  # etkilenen_bolge_sayisi
                                al_row[24],  # iliskili_alanlar_json
                                al_row[25],  # etkilenen_bolgeler_json
                                al_row[26],  # korelasyon_kurali
                                al_row[0],  # WHERE uyari_id
                                *al_row,    # INSERT 27 cols
                            ),
                        )

                    cur.execute(
                        """
                        INSERT INTO dbo.batch_telemetri (
                            kayit_zamani_utc, batch_no, hedef_hiz_olay_sn, islenen_hiz_olay_sn, batch_olay_sayisi,
                            ort_gecikme_ms, p50_gecikme_ms, p95_gecikme_ms, spark_islem_suresi_ms,
                            toplam_olay_sayisi, toplam_uyari_sayisi, geri_basinc_durumu,
                            surucu_bellek_mb, veri_golu_boyut_mb
                        ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                        """,
                        telemetry_row,
                    )

                    cur.execute(
                        """
                        UPDATE dbo.platform_durumu
                        SET toplam_olay_sayisi = %s,
                            toplam_uyari_sayisi = %s,
                            son_batch_no = %s,
                            pencere_gecmisi_json = %s,
                            guncelleme_zamani = SYSUTCDATETIME()
                        WHERE durum_anahtari = N'spark_streaming';
                        IF @@ROWCOUNT = 0
                        INSERT INTO dbo.platform_durumu (
                            durum_anahtari, toplam_olay_sayisi, toplam_uyari_sayisi,
                            son_batch_no, pencere_gecmisi_json
                        ) VALUES (N'spark_streaming', %s, %s, %s, %s);
                        """,
                        (
                            cum_events,
                            cum_alerts,
                            batch_id,
                            win_json,
                            cum_events,
                            cum_alerts,
                            batch_id,
                            win_json,
                        ),
                    )

                conn.commit()
                self._record_success()
                self._batches_written += 1

                # Run bounded, best-effort retention outside the batch commit so cleanup never rolls back live data
                if self.retention_days > 0 and self._batches_written % 1000 == 0:
                    try:
                        cutoff = rec_utc - timedelta(days=self.retention_days)
                        with conn.cursor() as ret_cur:
                            ret_cur.execute("DELETE TOP (5000) FROM dbo.bolge_olcumleri WHERE kayit_zamani_utc < %s", (cutoff,))
                            ret_cur.execute("DELETE TOP (5000) FROM dbo.alan_ozetleri WHERE kayit_zamani_utc < %s", (cutoff,))
                            ret_cur.execute("DELETE TOP (5000) FROM dbo.batch_telemetri WHERE kayit_zamani_utc < %s", (cutoff,))
                            ret_cur.execute("DELETE TOP (5000) FROM dbo.anomali_uyarilari WHERE kayit_zamani_utc < %s", (cutoff,))
                        conn.commit()
                    except Exception as ret_exc:
                        logger.warning("Non-fatal MSSQL retention cleanup warning: %s", ret_exc)
                        try:
                            conn.rollback()
                        except Exception:
                            pass

                return True
            except Exception as exc:
                logger.warning("MSSQL write attempt %d failed on batch #%d: %s", attempt + 1, batch_id, exc)
                try:
                    if self._conn is not None:
                        self._conn.rollback()
                except Exception:
                    pass
                self.close()
        self._record_failure()
        return False


_TABLE_RENAMES: list[tuple[str, str]] = [
    ("platform_state", "platform_durumu"),
    ("domain_snapshots", "alan_ozetleri"),
    ("district_measurements", "bolge_olcumleri"),
    ("anomaly_alerts", "anomali_uyarilari"),
    ("batch_telemetry", "batch_telemetri"),
]

_INDEX_RENAMES: list[tuple[str, str, str]] = [
    ("alan_ozetleri", "IX_domain_snapshots_london_domain", "IX_alan_ozetleri_londra_alan"),
    ("bolge_olcumleri", "IX_district_measurements_london_dist_dom", "IX_bolge_olcumleri_londra_bolge_alan"),
    ("anomali_uyarilari", "IX_anomaly_alerts_recorded", "IX_anomali_uyarilari_kayit_zamani"),
    ("batch_telemetri", "IX_batch_telemetry_recorded", "IX_batch_telemetri_kayit_zamani"),
]

_LEGACY_VIEWS: list[str] = [
    "vw_hourly_city_summary",
    "vw_recent_alerts",
    "vw_latest_district_status",
]

_COLUMN_RENAMES: list[tuple[str, str, str]] = [
    # dbo.platform_durumu
    ("platform_durumu", "state_key", "durum_anahtari"),
    ("platform_durumu", "cumulative_events", "toplam_olay_sayisi"),
    ("platform_durumu", "cumulative_alerts", "toplam_uyari_sayisi"),
    ("platform_durumu", "last_batch_id", "son_batch_no"),
    ("platform_durumu", "window_history_json", "pencere_gecmisi_json"),
    ("platform_durumu", "updated_at", "guncelleme_zamani"),
    # dbo.alan_ozetleri
    ("alan_ozetleri", "recorded_at", "kayit_zamani_utc"),
    ("alan_ozetleri", "london_time", "londra_zamani"),
    ("alan_ozetleri", "batch_id", "batch_no"),
    ("alan_ozetleri", "domain", "alan"),
    ("alan_ozetleri", "metric_name", "metrik_adi"),
    ("alan_ozetleri", "avg_value", "ortalama_deger"),
    ("alan_ozetleri", "min_value", "en_dusuk_deger"),
    ("alan_ozetleri", "max_value", "en_yuksek_deger"),
    ("alan_ozetleri", "unit", "birim"),
    ("alan_ozetleri", "event_count", "olay_sayisi"),
    ("alan_ozetleri", "data_source", "veri_kaynagi"),
    ("alan_ozetleri", "secondary_json", "ikincil_metrikler_json"),
    # dbo.bolge_olcumleri
    ("bolge_olcumleri", "recorded_at", "kayit_zamani_utc"),
    ("bolge_olcumleri", "london_time", "londra_zamani"),
    ("bolge_olcumleri", "batch_id", "batch_no"),
    ("bolge_olcumleri", "district_id", "bolge_id"),
    ("bolge_olcumleri", "district_name", "bolge_adi"),
    ("bolge_olcumleri", "zone_type", "bolge_tipi"),
    ("bolge_olcumleri", "domain", "alan"),
    ("bolge_olcumleri", "avg_value", "ortalama_deger"),
    ("bolge_olcumleri", "min_value", "en_dusuk_deger"),
    ("bolge_olcumleri", "max_value", "en_yuksek_deger"),
    ("bolge_olcumleri", "event_count", "olay_sayisi"),
    ("bolge_olcumleri", "status", "durum"),
    ("bolge_olcumleri", "tfl_disruptions", "tfl_yol_aksamasi"),
    # dbo.anomali_uyarilari
    ("anomali_uyarilari", "alert_id", "uyari_id"),
    ("anomali_uyarilari", "recorded_at", "kayit_zamani_utc"),
    ("anomali_uyarilari", "london_time", "londra_zamani"),
    ("anomali_uyarilari", "district_id", "bolge_id"),
    ("anomali_uyarilari", "district_name", "bolge_adi"),
    ("anomali_uyarilari", "domain", "alan"),
    ("anomali_uyarilari", "metric_label", "metrik_etiketi"),
    ("anomali_uyarilari", "unit", "birim"),
    ("anomali_uyarilari", "severity", "seviye"),
    ("anomali_uyarilari", "method", "tespit_yontemi"),
    ("anomali_uyarilari", "z_score", "z_skoru"),
    ("anomali_uyarilari", "measured_value", "olculen_deger"),
    ("anomali_uyarilari", "baseline_value", "referans_deger"),
    ("anomali_uyarilari", "threshold_label", "esik_etiketi"),
    ("anomali_uyarilari", "message", "aciklama"),
    ("anomali_uyarilari", "injected", "test_enjekte"),
    # dbo.batch_telemetri
    ("batch_telemetri", "recorded_at", "kayit_zamani_utc"),
    ("batch_telemetri", "batch_id", "batch_no"),
    ("batch_telemetri", "target_rate_eps", "hedef_hiz_olay_sn"),
    ("batch_telemetri", "throughput_eps", "islenen_hiz_olay_sn"),
    ("batch_telemetri", "batch_events", "batch_olay_sayisi"),
    ("batch_telemetri", "avg_latency_ms", "ort_gecikme_ms"),
    ("batch_telemetri", "p50_latency_ms", "p50_gecikme_ms"),
    ("batch_telemetri", "p95_latency_ms", "p95_gecikme_ms"),
    ("batch_telemetri", "spark_batch_ms", "spark_islem_suresi_ms"),
    ("batch_telemetri", "cumulative_events", "toplam_olay_sayisi"),
    ("batch_telemetri", "cumulative_alerts", "toplam_uyari_sayisi"),
    ("batch_telemetri", "backpressure_status", "geri_basinc_durumu"),
    ("batch_telemetri", "driver_rss_mb", "surucu_bellek_mb"),
    ("batch_telemetri", "lake_size_mb", "veri_golu_boyut_mb"),
]


def _build_table_migration_statements() -> list[str]:
    """Generate idempotent sp_rename statements for zero-data-loss Turkish table rename."""
    return [
        f"""
        IF OBJECT_ID(N'dbo.{old_table}', N'U') IS NOT NULL
           AND OBJECT_ID(N'dbo.{new_table}', N'U') IS NULL
        BEGIN
            EXEC sp_rename N'dbo.{old_table}', N'{new_table}';
        END;
        """
        for old_table, new_table in _TABLE_RENAMES
    ]


def _build_column_migration_statements() -> list[str]:
    """Generate idempotent sp_rename statements for zero-data-loss Turkish column migration."""
    return [
        f"""
        IF COL_LENGTH(N'dbo.{table}', N'{old_col}') IS NOT NULL
           AND COL_LENGTH(N'dbo.{table}', N'{new_col}') IS NULL
        BEGIN
            EXEC sp_rename N'dbo.{table}.{old_col}', N'{new_col}', N'COLUMN';
        END;
        """
        for table, old_col, new_col in _COLUMN_RENAMES
    ]


def _build_index_migration_statements() -> list[str]:
    """Generate idempotent sp_rename statements for Turkish index names."""
    return [
        f"""
        IF EXISTS (
            SELECT 1 FROM sys.indexes
            WHERE name = N'{old_idx}' AND object_id = OBJECT_ID(N'dbo.{table}')
        ) AND NOT EXISTS (
            SELECT 1 FROM sys.indexes
            WHERE name = N'{new_idx}' AND object_id = OBJECT_ID(N'dbo.{table}')
        )
        BEGIN
            EXEC sp_rename N'dbo.{table}.{old_idx}', N'{new_idx}', N'INDEX';
        END;
        """
        for table, old_idx, new_idx in _INDEX_RENAMES
    ]


_TABLE_DDL_STATEMENTS: list[str] = [
    """
    IF OBJECT_ID(N'dbo.platform_durumu', N'U') IS NULL
    CREATE TABLE dbo.platform_durumu (
        durum_anahtari NVARCHAR(64) NOT NULL PRIMARY KEY,
        toplam_olay_sayisi BIGINT NOT NULL DEFAULT 0,
        toplam_uyari_sayisi BIGINT NOT NULL DEFAULT 0,
        son_batch_no BIGINT NOT NULL DEFAULT 0,
        pencere_gecmisi_json NVARCHAR(MAX) NULL,
        guncelleme_zamani DATETIME2 NOT NULL DEFAULT SYSUTCDATETIME()
    );
    """,
    """
    IF OBJECT_ID(N'dbo.alan_ozetleri', N'U') IS NULL
    CREATE TABLE dbo.alan_ozetleri (
        id BIGINT IDENTITY(1,1) NOT NULL PRIMARY KEY,
        kayit_zamani_utc DATETIME2 NOT NULL,
        londra_zamani DATETIME2 NOT NULL,
        batch_no BIGINT NOT NULL,
        alan NVARCHAR(32) NOT NULL,
        metrik_adi NVARCHAR(64) NULL,
        ortalama_deger FLOAT NOT NULL,
        en_dusuk_deger FLOAT NULL,
        en_yuksek_deger FLOAT NULL,
        birim NVARCHAR(32) NULL,
        olay_sayisi INT NOT NULL,
        veri_kaynagi NVARCHAR(128) NULL,
        ikincil_metrikler_json NVARCHAR(MAX) NULL
    );
    """,
    """
    IF OBJECT_ID(N'dbo.bolge_olcumleri', N'U') IS NULL
    CREATE TABLE dbo.bolge_olcumleri (
        id BIGINT IDENTITY(1,1) NOT NULL PRIMARY KEY,
        kayit_zamani_utc DATETIME2 NOT NULL,
        londra_zamani DATETIME2 NOT NULL,
        batch_no BIGINT NOT NULL,
        bolge_id NVARCHAR(64) NOT NULL,
        bolge_adi NVARCHAR(128) NOT NULL,
        bolge_tipi NVARCHAR(32) NULL,
        alan NVARCHAR(32) NOT NULL,
        ortalama_deger FLOAT NOT NULL,
        en_dusuk_deger FLOAT NULL,
        en_yuksek_deger FLOAT NULL,
        olay_sayisi INT NOT NULL,
        durum NVARCHAR(32) NOT NULL,
        tfl_yol_aksamasi INT NOT NULL DEFAULT 0
    );
    """,
    """
    IF OBJECT_ID(N'dbo.anomali_uyarilari', N'U') IS NULL
    CREATE TABLE dbo.anomali_uyarilari (
        id BIGINT IDENTITY(1,1) NOT NULL PRIMARY KEY,
        uyari_id NVARCHAR(64) NOT NULL UNIQUE,
        kayit_zamani_utc DATETIME2 NOT NULL,
        londra_zamani DATETIME2 NOT NULL,
        bolge_id NVARCHAR(64) NOT NULL,
        bolge_adi NVARCHAR(128) NOT NULL,
        alan NVARCHAR(32) NOT NULL,
        metrik_etiketi NVARCHAR(64) NULL,
        birim NVARCHAR(32) NULL,
        seviye NVARCHAR(32) NOT NULL,
        tespit_yontemi NVARCHAR(64) NULL,
        z_skoru FLOAT NULL,
        olculen_deger FLOAT NULL,
        referans_deger FLOAT NULL,
        esik_etiketi NVARCHAR(128) NULL,
        aciklama NVARCHAR(512) NULL,
        test_enjekte BIT NOT NULL DEFAULT 0,
        durum NVARCHAR(24) NOT NULL DEFAULT N'active',
        baslangic_zamani_utc DATETIME2 NULL,
        bitis_zamani_utc DATETIME2 NULL,
        sure_sn INT NOT NULL DEFAULT 0,
        pik_deger FLOAT NULL,
        tekrar_sayisi INT NOT NULL DEFAULT 1,
        gruplu BIT NOT NULL DEFAULT 0,
        etkilenen_bolge_sayisi INT NOT NULL DEFAULT 1,
        iliskili_alanlar_json NVARCHAR(256) NULL,
        etkilenen_bolgeler_json NVARCHAR(MAX) NULL,
        korelasyon_kurali NVARCHAR(64) NULL
    );
    """,
    """
    IF OBJECT_ID(N'dbo.batch_telemetri', N'U') IS NULL
    CREATE TABLE dbo.batch_telemetri (
        id BIGINT IDENTITY(1,1) NOT NULL PRIMARY KEY,
        kayit_zamani_utc DATETIME2 NOT NULL,
        batch_no BIGINT NOT NULL,
        hedef_hiz_olay_sn INT NULL,
        islenen_hiz_olay_sn FLOAT NULL,
        batch_olay_sayisi INT NOT NULL,
        ort_gecikme_ms FLOAT NULL,
        p50_gecikme_ms FLOAT NULL,
        p95_gecikme_ms FLOAT NULL,
        spark_islem_suresi_ms FLOAT NULL,
        toplam_olay_sayisi BIGINT NOT NULL,
        toplam_uyari_sayisi BIGINT NOT NULL,
        geri_basinc_durumu NVARCHAR(32) NULL,
        surucu_bellek_mb FLOAT NULL,
        veri_golu_boyut_mb FLOAT NULL
    );
    """,
]

_INDEX_DDL_STATEMENTS: list[str] = [
    """
    IF NOT EXISTS (
        SELECT 1 FROM sys.indexes
        WHERE name = N'IX_alan_ozetleri_londra_alan'
          AND object_id = OBJECT_ID(N'dbo.alan_ozetleri')
    )
    CREATE INDEX IX_alan_ozetleri_londra_alan
        ON dbo.alan_ozetleri (londra_zamani DESC, alan)
        INCLUDE (ortalama_deger, en_dusuk_deger, en_yuksek_deger, olay_sayisi);
    """,
    """
    IF NOT EXISTS (
        SELECT 1 FROM sys.indexes
        WHERE name = N'IX_bolge_olcumleri_londra_bolge_alan'
          AND object_id = OBJECT_ID(N'dbo.bolge_olcumleri')
    )
    CREATE INDEX IX_bolge_olcumleri_londra_bolge_alan
        ON dbo.bolge_olcumleri (londra_zamani DESC, bolge_id, alan)
        INCLUDE (ortalama_deger, durum, olay_sayisi);
    """,
    """
    IF NOT EXISTS (
        SELECT 1 FROM sys.indexes
        WHERE name = N'IX_anomali_uyarilari_kayit_zamani'
          AND object_id = OBJECT_ID(N'dbo.anomali_uyarilari')
    )
    CREATE INDEX IX_anomali_uyarilari_kayit_zamani
        ON dbo.anomali_uyarilari (kayit_zamani_utc DESC)
        INCLUDE (bolge_id, alan, seviye);
    """,
    """
    IF NOT EXISTS (
        SELECT 1 FROM sys.indexes
        WHERE name = N'IX_batch_telemetri_kayit_zamani'
          AND object_id = OBJECT_ID(N'dbo.batch_telemetri')
    )
    CREATE INDEX IX_batch_telemetri_kayit_zamani
        ON dbo.batch_telemetri (kayit_zamani_utc DESC);
    """,
    """
    IF NOT EXISTS (
        SELECT 1 FROM sys.indexes
        WHERE name = N'IX_alan_ozetleri_kayit_zamani'
          AND object_id = OBJECT_ID(N'dbo.alan_ozetleri')
    )
    CREATE INDEX IX_alan_ozetleri_kayit_zamani
        ON dbo.alan_ozetleri (kayit_zamani_utc DESC, batch_no)
        INCLUDE (alan, ortalama_deger);
    """,
    """
    IF NOT EXISTS (
        SELECT 1 FROM sys.indexes
        WHERE name = N'IX_bolge_olcumleri_kayit_zamani'
          AND object_id = OBJECT_ID(N'dbo.bolge_olcumleri')
    )
    CREATE INDEX IX_bolge_olcumleri_kayit_zamani
        ON dbo.bolge_olcumleri (kayit_zamani_utc DESC, bolge_id, alan)
        INCLUDE (ortalama_deger, durum);
    """,
]

_COLUMN_ADDITIONS: list[tuple[str, str, str]] = [
    ("anomali_uyarilari", "durum", "NVARCHAR(24) NOT NULL DEFAULT N'resolved'"),
    ("anomali_uyarilari", "baslangic_zamani_utc", "DATETIME2 NULL"),
    ("anomali_uyarilari", "bitis_zamani_utc", "DATETIME2 NULL"),
    ("anomali_uyarilari", "sure_sn", "INT NOT NULL DEFAULT 0"),
    ("anomali_uyarilari", "pik_deger", "FLOAT NULL"),
    ("anomali_uyarilari", "tekrar_sayisi", "INT NOT NULL DEFAULT 1"),
    ("anomali_uyarilari", "gruplu", "BIT NOT NULL DEFAULT 0"),
    ("anomali_uyarilari", "etkilenen_bolge_sayisi", "INT NOT NULL DEFAULT 1"),
    ("anomali_uyarilari", "iliskili_alanlar_json", "NVARCHAR(256) NULL"),
    ("anomali_uyarilari", "etkilenen_bolgeler_json", "NVARCHAR(MAX) NULL"),
    ("anomali_uyarilari", "korelasyon_kurali", "NVARCHAR(64) NULL"),
]


def _build_column_addition_statements() -> list[str]:
    """Generate idempotent ALTER TABLE ADD statements for backwards-compatible schema evolution."""
    return [
        f"""
        IF COL_LENGTH(N'dbo.{table}', N'{col}') IS NULL
        BEGIN
            ALTER TABLE dbo.{table} ADD {col} {col_def};
        END;
        """
        for table, col, col_def in _COLUMN_ADDITIONS
    ]


_VIEW_DDL_STATEMENTS: list[str] = [
    *[f"DROP VIEW IF EXISTS dbo.{legacy_view};" for legacy_view in _LEGACY_VIEWS],
    """
    CREATE OR ALTER VIEW dbo.vw_saatlik_sehir_ozeti AS
    SELECT
        DATEADD(HOUR, DATEDIFF(HOUR, 0, londra_zamani), 0) AS saat_londra,
        ROUND(AVG(CASE WHEN alan = N'traffic' THEN ortalama_deger END), 2) AS trafik_hiz_kms,
        ROUND(AVG(CASE WHEN alan = N'weather' THEN ortalama_deger END), 2) AS sicaklik_c,
        ROUND(AVG(CASE WHEN alan = N'air_quality' THEN ortalama_deger END), 2) AS hava_kalitesi_aqi,
        ROUND(AVG(CASE WHEN alan = N'energy' THEN ortalama_deger END), 2) AS enerji_mw,
        SUM(olay_sayisi) AS toplam_kayit
    FROM dbo.alan_ozetleri
    GROUP BY DATEADD(HOUR, DATEDIFF(HOUR, 0, londra_zamani), 0);
    """,
    """
    CREATE OR ALTER VIEW dbo.vw_son_uyarilar AS
    SELECT
        londra_zamani AS zaman_londra,
        durum,
        bolge_adi AS bolge,
        alan,
        seviye,
        metrik_etiketi AS metrik,
        olculen_deger,
        pik_deger,
        birim,
        referans_deger AS normal_deger,
        sure_sn,
        tekrar_sayisi,
        gruplu,
        etkilenen_bolge_sayisi,
        tespit_yontemi AS yontem,
        z_skoru,
        aciklama
    FROM dbo.anomali_uyarilari;
    """,
    """
    CREATE OR ALTER VIEW dbo.vw_son_bolge_durumu AS
    WITH ranked AS (
        SELECT
            bolge_id,
            bolge_adi,
            bolge_tipi,
            alan,
            ortalama_deger,
            durum,
            tfl_yol_aksamasi,
            londra_zamani,
            ROW_NUMBER() OVER (PARTITION BY bolge_id, alan ORDER BY kayit_zamani_utc DESC, id DESC) AS rn
        FROM dbo.bolge_olcumleri
    )
    SELECT
        bolge_id,
        bolge_adi,
        bolge_tipi,
        MAX(londra_zamani) AS son_guncelleme,
        ROUND(MAX(CASE WHEN alan = N'traffic' THEN ortalama_deger END), 2) AS trafik_hiz_kms,
        ROUND(MAX(CASE WHEN alan = N'weather' THEN ortalama_deger END), 2) AS sicaklik_c,
        ROUND(MAX(CASE WHEN alan = N'air_quality' THEN ortalama_deger END), 2) AS hava_kalitesi_aqi,
        ROUND(MAX(CASE WHEN alan = N'energy' THEN ortalama_deger END), 2) AS enerji_mw,
        MAX(tfl_yol_aksamasi) AS yol_aksamasi
    FROM ranked
    WHERE rn = 1
    GROUP BY bolge_id, bolge_adi, bolge_tipi;
    """,
]

_DDL_STATEMENTS: list[str] = (
    _build_table_migration_statements()
    + _TABLE_DDL_STATEMENTS
    + _build_column_migration_statements()
    + _build_column_addition_statements()
    + _build_index_migration_statements()
    + _INDEX_DDL_STATEMENTS
    + _VIEW_DDL_STATEMENTS
)

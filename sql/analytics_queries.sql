-- ============================================================================
-- Аналитические SQL-запросы к витринам слоя Gold (telecom-de-pipeline)
-- Целевая БД: PostgreSQL (схемы bronze, quarantine, silver, gold)
-- ============================================================================

-- 1. Сводный профиль базовых станций и корреляции с внешними факторами
SELECT
    tower_id,
    hours_total,
    hours_congestion,
    hours_degradation,
    ROUND(congestion_share::numeric * 100, 2) AS congestion_pct,
    ROUND(degradation_share::numeric * 100, 2) AS degradation_pct,
    ROUND(availability_share::numeric * 100, 2) AS availability_pct,
    ROUND(users_mean::numeric, 1) AS avg_users,
    users_p95,
    users_max,
    ROUND(download_mean::numeric, 2) AS avg_dl_mbps,
    ROUND(latency_mean::numeric, 2) AS avg_latency_ms,
    latency_max AS max_latency_ms,
    bad_weather_hours,
    corr_users_latency,
    corr_users_precipitation,
    corr_latency_temperature,
    corr_latency_wind_speed,
    corr_users_news_events,
    corr_latency_news_tone,
    corr_users_moex_close
FROM gold.mart_tower_aggregates
ORDER BY tower_id;


-- 2. Влияние неблагоприятных погодных условий (Open-Meteo is_bad_weather) на KPI сети
SELECT
    is_bad_weather,
    ext_weather_category,
    COUNT(*) AS observations,
    ROUND(AVG(users_connected)::numeric, 1) AS avg_users,
    ROUND(AVG(download_speed)::numeric, 2) AS avg_dl_mbps,
    ROUND(AVG(upload_speed)::numeric, 2) AS avg_ul_mbps,
    ROUND(AVG(latency)::numeric, 2) AS avg_latency_ms,
    ROUND(AVG(congestion::numeric) * 100, 2) AS congestion_pct,
    ROUND(AVG(degradation_flag::numeric) * 100, 2) AS degradation_pct
FROM gold.mart_cell_kpi_hourly
GROUP BY is_bad_weather, ext_weather_category
ORDER BY is_bad_weather DESC, observations DESC;


-- 3. Влияние информационных всплесков (GDELT mentions_spike) на нагрузку и задержку
SELECT
    mentions_spike,
    COUNT(*) AS observations,
    ROUND(AVG(events_count)::numeric, 1) AS avg_gdelt_events_per_hour,
    ROUND(AVG(mentions_sum)::numeric, 1) AS avg_mentions_per_hour,
    ROUND(AVG(users_connected)::numeric, 1) AS avg_users,
    ROUND(AVG(download_speed)::numeric, 2) AS avg_dl_mbps,
    ROUND(AVG(latency)::numeric, 2) AS avg_latency_ms,
    ROUND(AVG(congestion::numeric) * 100, 2) AS congestion_pct,
    ROUND(AVG(degradation_flag::numeric) * 100, 2) AS degradation_pct
FROM gold.mart_cell_kpi_hourly
WHERE mentions_spike IS NOT NULL
GROUP BY mentions_spike
ORDER BY mentions_spike DESC;


-- 4. Поведение сети в торговые и внеторговые часы Московской биржи (MOEX ISS)
SELECT
    is_moex_trading_hour,
    EXTRACT(ISODOW FROM hour_ts) IN (6, 7) AS is_weekend,
    COUNT(*) AS observations,
    ROUND(AVG(users_connected)::numeric, 1) AS avg_users,
    ROUND(AVG(download_speed)::numeric, 2) AS avg_dl_mbps,
    ROUND(AVG(latency)::numeric, 2) AS avg_latency_ms,
    ROUND(AVG(congestion::numeric) * 100, 2) AS congestion_pct,
    ROUND(AVG(degradation_flag::numeric) * 100, 2) AS degradation_pct
FROM gold.mart_cell_kpi_hourly
GROUP BY is_moex_trading_hour, EXTRACT(ISODOW FROM hour_ts) IN (6, 7)
ORDER BY is_weekend ASC, is_moex_trading_hour DESC;


-- 5. Топ-15 часов с максимальным отклонением задержки от скользящего среднего (latency_vs_ma24h)
SELECT
    hour_ts,
    tower_id,
    users_connected,
    ROUND(download_speed::numeric, 2) AS dl_mbps,
    ROUND(latency::numeric, 2) AS latency_ms,
    ROUND(latency_vs_ma24h::numeric, 2) AS latency_vs_ma24h_ms,
    congestion,
    degradation_flag,
    ext_weather_category,
    is_bad_weather,
    mentions_spike,
    is_moex_trading_hour
FROM gold.mart_cell_kpi_hourly
WHERE latency_vs_ma24h IS NOT NULL
ORDER BY latency_vs_ma24h DESC, latency DESC
LIMIT 15;


-- 6. Сводка качества данных (Data Quality Scorecard) по всем 23 правилам из Gold
SELECT
    source,
    category,
    rule_id,
    description,
    total_rows,
    passed_rows,
    failed_rows,
    pass_rate_pct,
    reject_rate_pct,
    check_status,
    sample_failed_row_num
FROM gold.mart_dq_incidents
ORDER BY
    CASE check_status WHEN 'INCIDENT' THEN 0 ELSE 1 END,
    failed_rows DESC,
    source,
    rule_id;


-- 7. Аудит карантина (последние изолированные записи из слоя Quarantine)
SELECT
    batch_id,
    detected_at,
    source,
    source_file,
    _source_row_num,
    dq_rule_failed,
    dq_category,
    dq_reason,
    raw_payload
FROM quarantine.quarantine_records
ORDER BY detected_at DESC, _source_row_num ASC
LIMIT 50;
-- ============================================================================
-- Аналитические SQL-запросы к витринам слоя Gold (telecom-de-pipeline)
-- Целевая БД: PostgreSQL (схемы bronze, quarantine, silver, gold)
-- ============================================================================

-- 1. Сводный профиль базовых станций и сравнение с внешними факторами
SELECT
    tower_id,
    hours_observed,
    ROUND(congestion_rate::numeric * 100, 2) AS congestion_pct,
    ROUND(avg_users::numeric, 1) AS avg_users,
    ROUND(avg_download_speed::numeric, 2) AS avg_dl_mbps,
    ROUND(avg_latency::numeric, 2) AS avg_latency_ms,
    ROUND(p95_latency::numeric, 2) AS p95_latency_ms,
    ROUND(avg_congestion_risk_score::numeric, 3) AS avg_risk_score,
    ROUND((congestion_rate_bad_weather - congestion_rate_clear_weather)::numeric * 100, 2) AS weather_congestion_delta_pct,
    ROUND((congestion_rate_news_spike - congestion_rate_normal_news)::numeric * 100, 2) AS news_spike_congestion_delta_pct,
    ROUND((congestion_rate_moex_trading - congestion_rate_moex_closed)::numeric * 100, 2) AS moex_trading_congestion_delta_pct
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
    ROUND(AVG(congestion_risk_score)::numeric, 3) AS avg_risk_score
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
    ROUND(AVG(congestion::numeric) * 100, 2) AS congestion_pct
FROM gold.mart_cell_kpi_hourly
WHERE mentions_spike IS NOT NULL
GROUP BY mentions_spike
ORDER BY mentions_spike DESC;


-- 4. Поведение сети в торговые и внеторговые часы Московской биржи (MOEX ISS)
SELECT
    is_moex_trading_hour,
    is_weekend,
    COUNT(*) AS observations,
    ROUND(AVG(users_connected)::numeric, 1) AS avg_users,
    ROUND(AVG(download_speed)::numeric, 2) AS avg_dl_mbps,
    ROUND(AVG(latency)::numeric, 2) AS avg_latency_ms,
    ROUND(AVG(congestion::numeric) * 100, 2) AS congestion_pct
FROM gold.mart_cell_kpi_hourly
GROUP BY is_moex_trading_hour, is_weekend
ORDER BY is_weekend ASC, is_moex_trading_hour DESC;


-- 5. Топ-15 часов с максимальным композитным индексом риска перегрузки (congestion_risk_score)
SELECT
    hour_ts,
    tower_id,
    users_connected,
    ROUND(download_speed::numeric, 2) AS dl_mbps,
    ROUND(latency::numeric, 2) AS latency_ms,
    congestion,
    ROUND(congestion_risk_score::numeric, 3) AS risk_score,
    ext_weather_category,
    is_bad_weather,
    mentions_spike,
    is_moex_trading_hour
FROM gold.mart_cell_kpi_hourly
ORDER BY congestion_risk_score DESC, latency DESC
LIMIT 15;


-- 6. Сводка качества данных (Data Quality Scorecard) по всем 23 правилам из Gold
SELECT
    source_name,
    dq_category,
    rule_id,
    severity,
    rows_checked,
    incidents_count,
    ROUND(incident_rate_pct::numeric, 3) AS incident_rate_pct,
    status,
    sample_reasons
FROM gold.mart_dq_incidents
ORDER BY
    CASE status WHEN 'FAIL' THEN 0 ELSE 1 END,
    incidents_count DESC,
    source_name,
    rule_id;


-- 7. Аудит карантина (последние изолированные записи из слоя Quarantine)
SELECT
    batch_id,
    detected_at,
    source_name,
    source_row_num,
    dq_rule_failed,
    dq_category,
    dq_reason,
    raw_payload
FROM quarantine.quarantine_records
ORDER BY detected_at DESC, source_row_num ASC
LIMIT 50;

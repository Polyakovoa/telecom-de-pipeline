CREATE SCHEMA IF NOT EXISTS silver;
CREATE SCHEMA IF NOT EXISTS gold;

COMMENT ON SCHEMA silver IS 'Очищенные, типизированные и приведенные к единому часовому поясу данные (Bronze -> Silver)';
COMMENT ON SCHEMA gold IS 'Аналитические витрины признаков для ML и BI (Silver -> Gold)';
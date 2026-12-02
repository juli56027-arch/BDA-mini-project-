-- Weather Data Analytics: Hive table + the 13 queries (same questions as the MapReduce jobs).
-- Run:  docker exec hive-server beeline -u jdbc:hive2://localhost:10000 -f /hive/queries.hql

CREATE DATABASE IF NOT EXISTS weather;
USE weather;

DROP TABLE IF EXISTS weather_raw;
CREATE EXTERNAL TABLE weather_raw (
  city STRING, obs_date STRING, temp_c DOUBLE, humidity INT, rain_mm DOUBLE
)
ROW FORMAT DELIMITED FIELDS TERMINATED BY ','
STORED AS TEXTFILE
LOCATION '/weather/input';

-- Job 1: City-wise avg/max/min temperature, total rainfall, hottest day
SELECT 'Job 1: City-wise avg/max/min temperature, total rainfall, hottest day' AS job;
SELECT s.city, s.records, s.avg_temp, s.max_temp, s.min_temp, s.rain_total, MIN(t.obs_date) AS hottest_day
FROM (
  SELECT city, COUNT(*) AS records, ROUND(AVG(temp_c),2) AS avg_temp,
         MAX(temp_c) AS max_temp, MIN(temp_c) AS min_temp, ROUND(SUM(rain_mm),1) AS rain_total
  FROM weather_raw GROUP BY city
) s
JOIN weather_raw t ON t.city = s.city AND t.temp_c = s.max_temp
GROUP BY s.city, s.records, s.avg_temp, s.max_temp, s.min_temp, s.rain_total
ORDER BY s.city;

-- Job 2: Records per city
SELECT 'Job 2: Records per city' AS job;
SELECT city, COUNT(*) FROM weather_raw GROUP BY city ORDER BY city;

-- Job 3: Month-wise average temperature
SELECT 'Job 3: Month-wise average temperature' AS job;
SELECT SUBSTR(obs_date,6,2) AS month, COUNT(*), ROUND(AVG(temp_c),2)
FROM weather_raw GROUP BY SUBSTR(obs_date,6,2) ORDER BY month;

-- Job 4: Year-wise average temperature
SELECT 'Job 4: Year-wise average temperature' AS job;
SELECT SUBSTR(obs_date,1,4) AS yr, COUNT(*), ROUND(AVG(temp_c),2)
FROM weather_raw GROUP BY SUBSTR(obs_date,1,4) ORDER BY yr;

-- Job 5: City and year average temperature
SELECT 'Job 5: City and year average temperature' AS job;
SELECT CONCAT(city,'-',SUBSTR(obs_date,1,4)) AS city_year, COUNT(*), ROUND(AVG(temp_c),2)
FROM weather_raw GROUP BY city, SUBSTR(obs_date,1,4) ORDER BY city_year;

-- Job 6: Average humidity per city
SELECT 'Job 6: Average humidity per city' AS job;
SELECT city, COUNT(*), ROUND(AVG(humidity),2) FROM weather_raw GROUP BY city ORDER BY city;

-- Job 7: Rainy days per city
SELECT 'Job 7: Rainy days per city' AS job;
SELECT city, COUNT(*) AS days,
       SUM(CASE WHEN rain_mm > 0 THEN 1 ELSE 0 END) AS rainy_days,
       ROUND(100 * SUM(CASE WHEN rain_mm > 0 THEN 1 ELSE 0 END) / COUNT(*), 1) AS rainy_pct
FROM weather_raw GROUP BY city ORDER BY city;

-- Job 8: Month-wise total rainfall
SELECT 'Job 8: Month-wise total rainfall' AS job;
SELECT SUBSTR(obs_date,6,2) AS month, ROUND(SUM(rain_mm),1)
FROM weather_raw GROUP BY SUBSTR(obs_date,6,2) ORDER BY month;

-- Job 9: Heavy rain days (>= 40 mm)
SELECT 'Job 9: Heavy rain days (>= 40 mm)' AS job;
SELECT city, COUNT(*) FROM weather_raw WHERE rain_mm >= 40 GROUP BY city ORDER BY city;

-- Job 10: Hot days (>= 35 C)
SELECT 'Job 10: Hot days (>= 35 C)' AS job;
SELECT city, COUNT(*) FROM weather_raw WHERE temp_c >= 35 GROUP BY city ORDER BY city;

-- Job 11: Temperature category distribution
SELECT 'Job 11: Temperature category distribution' AS job;
SELECT CASE WHEN temp_c < 20 THEN '1-cold (<20)'
            WHEN temp_c < 28 THEN '2-mild (20-27.9)'
            WHEN temp_c < 35 THEN '3-warm (28-34.9)'
            ELSE '4-hot (>=35)' END AS category,
       COUNT(*)
FROM weather_raw
GROUP BY CASE WHEN temp_c < 20 THEN '1-cold (<20)'
              WHEN temp_c < 28 THEN '2-mild (20-27.9)'
              WHEN temp_c < 35 THEN '3-warm (28-34.9)'
              ELSE '4-hot (>=35)' END
ORDER BY category;

-- Job 12: Monsoon (Jun-Sep) vs other rainfall per city
SELECT 'Job 12: Monsoon (Jun-Sep) vs other rainfall per city' AS job;
SELECT CONCAT(city,'-',CASE WHEN SUBSTR(obs_date,6,2) IN ('06','07','08','09') THEN 'monsoon' ELSE 'other' END) AS city_season,
       ROUND(SUM(rain_mm),1)
FROM weather_raw
GROUP BY city, CASE WHEN SUBSTR(obs_date,6,2) IN ('06','07','08','09') THEN 'monsoon' ELSE 'other' END
ORDER BY city_season;

-- Job 13: Extreme heat records (>= 38 C)
SELECT 'Job 13: Extreme heat records (>= 38 C)' AS job;
SELECT temp_c, city, obs_date FROM weather_raw WHERE temp_c >= 38 ORDER BY temp_c DESC;

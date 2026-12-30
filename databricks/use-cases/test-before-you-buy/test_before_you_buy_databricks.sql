-- Databricks notebook source
-- MAGIC %md
-- MAGIC # Test the traffic samples before you buy
-- MAGIC
-- MAGIC SQL checks that show whether the free TomTom samples can carry road risk features for your
-- MAGIC area. The numbering follows the six checks in TomTom's
-- MAGIC newsroom article [How to evaluate traffic data for an insurance risk model before you buy it](https://www.tomtom.com/newsroom/product-focus/how-to-evaluate-traffic-data-for-an-insurance-risk-model-before-you-buy-it/): checks 1, 2 and 4 run on the samples, and check 0 first
-- MAGIC lists what the samples hold. Checks 3, 5 and 6 need the feature notebooks, your own claims
-- MAGIC or a contract; the last cell says where.
-- MAGIC
-- MAGIC Run it on a SQL warehouse or serverless compute. The default area is the City of Los
-- MAGIC Angeles bounding box, and with the defaults the queries take about two minutes in total on
-- MAGIC a Small serverless SQL warehouse. The last cell links the notebooks that build the
-- MAGIC features.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Set up: Pick the data and the area
-- MAGIC
-- MAGIC If you installed the listings under other names, change the catalog names here.
-- MAGIC
-- MAGIC The sample regions are wider than their names, so checks 1 and 2 filter to an explicit
-- MAGIC box. A box cannot follow a city line, so the default box around Los Angeles takes in
-- MAGIC neighboring cities too. A segment counts only if it lies fully inside the box. `check_day`
-- MAGIC is the UTC date that check 2 measures.

-- COMMAND ----------

DECLARE OR REPLACE VARIABLE stats_schema STRING DEFAULT 'TomTom_Traffic_Stats.traffic_stats_batch';
DECLARE OR REPLACE VARIABLE volumes_schema STRING DEFAULT 'TomTom_Traffic_Volumes.traffic_volumes';
DECLARE OR REPLACE VARIABLE maps_schema STRING DEFAULT 'TomTom_Orbis_Maps.orbis_maps';
DECLARE OR REPLACE VARIABLE sample_region STRING DEFAULT 'losangeles';
DECLARE OR REPLACE VARIABLE volumes_vintage INT DEFAULT 2025;
DECLARE OR REPLACE VARIABLE check_day DATE DEFAULT DATE '2025-09-09';
DECLARE OR REPLACE VARIABLE box_west DOUBLE DEFAULT -118.67;
DECLARE OR REPLACE VARIABLE box_east DOUBLE DEFAULT -118.15;
DECLARE OR REPLACE VARIABLE box_south DOUBLE DEFAULT 33.70;
DECLARE OR REPLACE VARIABLE box_north DOUBLE DEFAULT 34.34;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Check 0: What the samples hold
-- MAGIC
-- MAGIC This lists every region in the three listings, with the bounding box of all its features
-- MAGIC and its dates. `hourly_stats` has no region column, so the Traffic Stats dates come from 50
-- MAGIC major-road segments per region.
-- MAGIC
-- MAGIC Three results stand out. The regions reach far past their names: `losangeles` runs from
-- MAGIC 120.94 W to 115.30 W, and `austin` takes in San Antonio and Houston. Traffic Stats holds
-- MAGIC two months of hourly speeds, Sep 1 to Oct 31, 2025, which is enough to test coverage and
-- MAGIC features and too short to train a model. Orbis Maps has no Melbourne extract.

-- COMMAND ----------

WITH d AS (
  SELECT region, dseg_id FROM (
    SELECT region, dseg_id, row_number() OVER (PARTITION BY region ORDER BY dseg_id) AS r
    FROM IDENTIFIER(stats_schema || '.segments') WHERE frc <= 2) WHERE r <= 50
),
ts_dates AS (
  SELECT d.region, min(h.observation_date) AS first_date, max(h.observation_date) AS last_date,
         count(DISTINCT h.observation_date) AS dates
  FROM IDENTIFIER(stats_schema || '.hourly_stats') h JOIN d USING (dseg_id) GROUP BY d.region
),
ts AS (
  SELECT region, min(min_lon) AS w, max(max_lon) AS e, min(min_lat) AS s, max(max_lat) AS n
  FROM IDENTIFIER(stats_schema || '.segments') GROUP BY region
),
tv AS (
  SELECT region, concat_ws(',', sort_array(collect_set(string(vintage_year)))) AS vintages,
         min(min_lon) AS w, max(max_lon) AS e, min(min_lat) AS s, max(max_lat) AS n
  FROM IDENTIFIER(volumes_schema || '.aadt_segments') GROUP BY region
),
om AS (
  SELECT region, min(bbox.xmin) AS w, max(bbox.xmax) AS e, min(bbox.ymin) AS s, max(bbox.ymax) AS n
  FROM IDENTIFIER(maps_schema || '.segment') GROUP BY region
)
SELECT 'traffic_stats' AS listing, ts.region, round(w, 2) AS west, round(e, 2) AS east, round(s, 2) AS south, round(n, 2) AS north,
       concat(first_date, ' to ', last_date, ' (', dates, ' dates)') AS dates
FROM ts LEFT JOIN ts_dates USING (region)
UNION ALL
SELECT 'traffic_volumes', region, round(w, 2), round(e, 2), round(s, 2), round(n, 2), concat('vintages ', vintages, ' (modeled typical week)') FROM tv
UNION ALL
SELECT 'orbis_maps', region, round(w, 2), round(e, 2), round(s, 2), round(n, 2), 'map snapshot, no dates' FROM om
ORDER BY region, listing

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Check 1: Coverage, roads and driving per road class
-- MAGIC
-- MAGIC Coverage is usually counted in road miles. A risk model cares about exposure, so this
-- MAGIC check counts both, per functional road class (FRC 0 for freeways up to FRC 7 for minor and
-- MAGIC residential streets): road miles in the Traffic Stats road table, road miles with a
-- MAGIC traffic count estimate, and the vehicle-miles a day those counts carry. Both datasets
-- MAGIC count each direction of travel.
-- MAGIC
-- MAGIC In the Los Angeles box, traffic counts cover 98% to 100% of the road miles on FRC 0 to 4,
-- MAGIC 79% on FRC 6 and 54% on FRC 7. The main roads carry 94% of the counted driving, and
-- MAGIC freeways alone 46%. Side streets are most of the road miles and about 5% of the driving.
-- MAGIC Whether that gap matters depends on the roads your model needs.

-- COMMAND ----------

WITH ts AS (
  SELECT frc, count(*) AS stats_segments, sum(length_m) / 1609.344 AS stats_miles
  FROM IDENTIFIER(stats_schema || '.segments')
  WHERE region = sample_region
    AND min_lon >= box_west AND max_lon <= box_east AND min_lat >= box_south AND max_lat <= box_north
  GROUP BY frc
),
tv AS (
  SELECT frc, count(*) AS volumes_segments, sum(length_m) / 1609.344 AS volumes_miles,
         sum(aadt * length_m) / 1609.344 AS vehicle_miles_per_day
  FROM IDENTIFIER(volumes_schema || '.aadt_segments')
  WHERE region = sample_region AND vintage_year = volumes_vintage
    AND min_lon >= box_west AND max_lon <= box_east AND min_lat >= box_south AND max_lat <= box_north
  GROUP BY frc
)
SELECT frc, stats_segments, round(stats_miles) AS stats_miles, volumes_segments, round(volumes_miles) AS volumes_miles,
       round(100 * volumes_miles / stats_miles) AS volumes_pct_of_stats_miles,
       round(vehicle_miles_per_day, -3) AS vehicle_miles_per_day
FROM ts FULL JOIN tv USING (frc)
ORDER BY frc

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Check 1, continued: Speed limits
-- MAGIC
-- MAGIC Coverage includes quality: speeding features compare speeds with posted limits, so the
-- MAGIC limits have to be there. Per road class, this check gives the share of road miles with a
-- MAGIC posted limit, the share flagged `has_verified_speed`, and the median limit in mph.
-- MAGIC
-- MAGIC In the Los Angeles box, every road mile has a posted limit. 97% to 100% of road miles on
-- MAGIC FRC 0 to 4 are flagged as field verified, 91% on FRC 6 and 55% on FRC 7. Median limits run
-- MAGIC from 65 mph on freeways to 22 mph on residential streets. Before you use the unverified
-- MAGIC limits for speeding on side streets, ask how they are set.

-- COMMAND ----------

SELECT frc, count(*) AS segments, round(sum(length_m) / 1609.344) AS miles,
       round(100 * sum(CASE WHEN speed_limit_kph > 0 THEN length_m ELSE 0 END) / sum(length_m), 2) AS pct_with_limit,
       round(100 * sum(CASE WHEN has_verified_speed THEN length_m ELSE 0 END) / sum(length_m), 2) AS pct_verified,
       round(percentile(speed_limit_kph / 1.609344, 0.5)) AS median_limit_mph
FROM IDENTIFIER(stats_schema || '.segments')
WHERE region = sample_region
  AND min_lon >= box_west AND max_lon <= box_east AND min_lat >= box_south AND max_lat <= box_north
GROUP BY frc ORDER BY frc

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Check 2: Hours with full speed readings
-- MAGIC
-- MAGIC A feature built per road and hour depends on how many hours have a reading. On quiet roads
-- MAGIC some hours see too few vehicles, and the 19 speed percentiles come back empty. This check
-- MAGIC takes one day and measures, per road class, the share of road-mile hours with a row and
-- MAGIC with all 19 percentiles.
-- MAGIC
-- MAGIC For Tuesday, Sep 9, 2025, in the Los Angeles box: FRC 0 to 3 have all 19 percentiles in
-- MAGIC 97% to 100% of road-mile hours, FRC 4 in 82%, FRC 6 in 42.5% and FRC 7 in 21%. Run it on a
-- MAGIC weekend day too. Then check what your method does with an empty hour. The
-- MAGIC `territory-risk-assessment` notebook counts the driving in it as unmeasured, so a quiet
-- MAGIC hour cannot pass as a safe one.

-- COMMAND ----------

WITH seg AS (
  SELECT dseg_id, frc, length_m FROM IDENTIFIER(stats_schema || '.segments')
  WHERE region = sample_region
    AND min_lon >= box_west AND max_lon <= box_east AND min_lat >= box_south AND max_lat <= box_north
),
h AS (
  SELECT dseg_id, count(*) AS hours, count(speed_percentiles_kph) AS hours_with_percentiles
  FROM IDENTIFIER(stats_schema || '.hourly_stats') WHERE observation_date = check_day GROUP BY dseg_id
)
SELECT frc, count(*) AS segments, round(sum(length_m) / 1609.344) AS miles,
       round(100 * sum(coalesce(h.hours, 0) * length_m) / (24 * sum(length_m)), 1) AS pct_hours_with_a_row,
       round(100 * sum(coalesce(h.hours_with_percentiles, 0) * length_m) / (24 * sum(length_m)), 1) AS pct_hours_with_percentiles
FROM seg LEFT JOIN h USING (dseg_id)
GROUP BY frc ORDER BY frc

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Check 4: A key to your own tables
-- MAGIC
-- MAGIC The samples hold no policies or claims, so this check runs on your own data and has no
-- MAGIC query here. Both traffic samples carry an H3 cell id at resolution 9 (`h3_r9`), and Traffic
-- MAGIC Stats also carries the segment id (`dseg_id`). For a territory model, place your geocoded
-- MAGIC policies in the same H3 cells and join on `h3_r9`. For a finer model, map-match claim
-- MAGIC locations to road segments and join on the segment id. Before you build features, count
-- MAGIC how many of your policies land in a cell with traffic data.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Next: Checks 3 and 5 in the feature notebooks
-- MAGIC
-- MAGIC Check 3 asks whether the samples give risk features you can explain. Two notebooks build
-- MAGIC them:
-- MAGIC [`territory-risk-assessment`](https://github.com/tomtom-international/tomtom-data-examples/tree/main/databricks/use-cases/insurance/territory-risk-assessment)
-- MAGIC in Python, and
-- MAGIC [`territory-risk-sql`](https://github.com/tomtom-international/tomtom-data-examples/tree/main/databricks/use-cases/insurance/territory-risk-sql)
-- MAGIC in SQL alone. Both measure driving over the speed limit, with a wide speed spread and in a
-- MAGIC jam, as vehicle-miles.
-- MAGIC
-- MAGIC For the Los Angeles box and the week of Sep 8 to 14, 2025, the SQL build gives 119.6
-- MAGIC million vehicle-miles a day, 99.9% of it with speed data: 22.5% over the limit, 32.5% with
-- MAGIC a wide speed spread and 40.0% in a jam. The conditions overlap, so the shares do not add up
-- MAGIC to 100.
-- MAGIC
-- MAGIC Check 5 needs claims: a sample cannot show whether the features add lift to your rating
-- MAGIC plan, because it holds none. The
-- MAGIC [`territory-risk-modeling`](https://github.com/tomtom-international/tomtom-data-examples/tree/main/databricks/use-cases/insurance/territory-risk-modeling)
-- MAGIC notebook shows how to test that on held-out months and map blocks. Check 6, the license
-- MAGIC and the history, is a question for TomTom, not a query.

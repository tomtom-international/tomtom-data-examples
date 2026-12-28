-- Databricks notebook source
-- MAGIC %md
-- MAGIC # Territory risk features in Databricks SQL
-- MAGIC
-- MAGIC Road risk features for auto insurance in SQL alone: the three measures of the
-- MAGIC `territory-risk-assessment` notebook, per H3 cell and hour of the week.
-- MAGIC
-- MAGIC The notebook reads the TomTom Traffic Stats and Traffic Volumes samples, tests every road
-- MAGIC and hour for driving over the speed limit, a wide speed spread and a jam, and turns each
-- MAGIC condition into vehicle-miles. The result is one table, with one row per H3 cell and hour
-- MAGIC of the week. Short queries on top give a headline, the hotspots, a check of how much of
-- MAGIC the hotspot list comes from traffic and a roll-up to larger hexagons.
-- MAGIC
-- MAGIC You need a SQL warehouse or serverless compute, and no Python. The terms are defined in
-- MAGIC the
-- MAGIC [insurance README](https://github.com/tomtom-international/tomtom-data-examples/blob/main/databricks/use-cases/insurance/README.md#terms).

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 1. Pick the data, the area and the week
-- MAGIC
-- MAGIC The sample regions are wider than their names. The `losangeles` region runs from 120.94 W
-- MAGIC to 115.30 W, far past the city, so the notebook filters to an explicit box. The default is
-- MAGIC the City of Los Angeles bounding box. A box cannot follow the city line, so it takes in
-- MAGIC neighboring cities too. A segment counts only if it lies fully inside the box. Traffic
-- MAGIC Stats and Traffic Volumes rows are both per directional segment, so each direction of a
-- MAGIC road is its own segment.
-- MAGIC
-- MAGIC The default week runs from Monday, Sep 8, to Sunday, Sep 14, 2025. The week before starts
-- MAGIC on Labor Day, so it is not a typical week.
-- MAGIC
-- MAGIC If you installed the listings under other names, change the catalog names. Set
-- MAGIC `feature_table` to a schema you can write to.

-- COMMAND ----------

DECLARE OR REPLACE VARIABLE stats_schema STRING DEFAULT 'TomTom_Traffic_Stats.traffic_stats_batch';
DECLARE OR REPLACE VARIABLE volumes_schema STRING DEFAULT 'TomTom_Traffic_Volumes.traffic_volumes';
DECLARE OR REPLACE VARIABLE sample_region STRING DEFAULT 'losangeles';
DECLARE OR REPLACE VARIABLE volumes_vintage INT DEFAULT 2025;
DECLARE OR REPLACE VARIABLE first_day DATE DEFAULT DATE '2025-09-08';
DECLARE OR REPLACE VARIABLE last_day DATE DEFAULT DATE '2025-09-14';
DECLARE OR REPLACE VARIABLE box_west DOUBLE DEFAULT -118.67;
DECLARE OR REPLACE VARIABLE box_east DOUBLE DEFAULT -118.15;
DECLARE OR REPLACE VARIABLE box_south DOUBLE DEFAULT 33.70;
DECLARE OR REPLACE VARIABLE box_north DOUBLE DEFAULT 34.34;
DECLARE OR REPLACE VARIABLE feature_table STRING DEFAULT 'workspace.default.territory_risk_cell_week';
DECLARE OR REPLACE VARIABLE top_cells INT DEFAULT 20;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 2. Build the features per cell and hour of the week
-- MAGIC
-- MAGIC `cell_week` turns the 168 hourly volumes of each directional road segment into rows with
-- MAGIC `posexplode` and sums vehicle-km per cell and hour of the week.
-- MAGIC
-- MAGIC `hours` tests every road and hour. Each of the 19 percentiles stands for 5% of vehicles,
-- MAGIC so the share over the limit is the count above the limit times 0.05. A wide spread is a
-- MAGIC standard deviation above 0.4 times the harmonic mean. A jam is a harmonic mean below 60%
-- MAGIC of the limit.
-- MAGIC
-- MAGIC `cell_conditions` averages the conditions per cell and hour, weighted by road length.
-- MAGIC
-- MAGIC Speeds are stored in UTC, so the query reads one extra UTC day on each side and keeps the
-- MAGIC hours whose local date falls in the week. Hours without percentiles count as unmeasured, not as safe.
-- MAGIC With the defaults, the build takes 60 to 90 seconds on a Small serverless SQL warehouse.

-- COMMAND ----------

CREATE OR REPLACE TABLE IDENTIFIER(feature_table) AS
WITH cell_week AS (
  SELECT h3_r9, slot, sum(vehicles * length_m) / 1000 AS vehicle_km
  FROM IDENTIFIER(volumes_schema || '.aadt_segments') LATERAL VIEW posexplode(aadt_by_day_hour) AS slot, vehicles
  WHERE region = sample_region AND vintage_year = volumes_vintage
    AND min_lon >= box_west AND max_lon <= box_east AND min_lat >= box_south AND max_lat <= box_north
  GROUP BY h3_r9, slot
),
hours AS (
  SELECT s.h3_r9, s.length_m,
         from_utc_timestamp(timestampadd(HOUR, h.hour_utc, timestamp(h.observation_date)), s.time_zone) AS local_time,
         size(filter(h.speed_percentiles_kph, x -> x > s.speed_limit_kph)) * 0.05 AS over_limit,
         int(h.stddev_speed_kph / h.harmonic_speed_kph > 0.4) AS wide_spread,
         int(h.harmonic_speed_kph < 0.6 * s.speed_limit_kph) AS jammed,
         h.harmonic_speed_kph
  FROM IDENTIFIER(stats_schema || '.segments') s
  JOIN IDENTIFIER(stats_schema || '.hourly_stats') h USING (dseg_id)
  WHERE s.region = sample_region AND s.speed_limit_kph > 0 AND h.harmonic_speed_kph > 0
    AND h.speed_percentiles_kph IS NOT NULL
    AND s.min_lon >= box_west AND s.max_lon <= box_east AND s.min_lat >= box_south AND s.max_lat <= box_north
    AND h.observation_date BETWEEN date_sub(first_day, 1) AND date_add(last_day, 1)
),
cell_conditions AS (
  SELECT h3_r9, ((dayofweek(local_time) + 5) % 7) * 24 + hour(local_time) AS slot,
         sum(length_m * over_limit) / sum(length_m) AS over_limit,
         sum(length_m * wide_spread) / sum(length_m) AS wide_spread,
         sum(length_m * jammed) / sum(length_m) AS jammed,
         sum(length_m * harmonic_speed_kph) / sum(length_m) AS mean_speed_kph
  FROM hours WHERE to_date(local_time) BETWEEN first_day AND last_day
  GROUP BY 1, 2
)
SELECT w.h3_r9, h3_toparent(w.h3_r9, 6) AS hex_r6, h3_toparent(w.h3_r9, 7) AS hex_r7, w.slot,
       w.vehicle_km,
       CASE WHEN c.over_limit IS NOT NULL THEN w.vehicle_km END AS measured_km,
       w.vehicle_km * c.over_limit AS over_limit_km,
       w.vehicle_km * c.wide_spread AS wide_spread_km,
       w.vehicle_km * c.jammed AS jammed_km,
       c.mean_speed_kph
FROM cell_week w LEFT JOIN cell_conditions c ON c.h3_r9 = w.h3_r9 AND c.slot = w.slot
WHERE w.h3_r9 IS NOT NULL

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 3. Check the headline before any map
-- MAGIC
-- MAGIC One row for the whole area, in miles (1 mile is 1.609344 km). With the defaults: 119.6
-- MAGIC million vehicle-miles a day, 99.9% of them with speed data, with 22.5% over the limit,
-- MAGIC 32.5% with a wide speed spread and 40.0% in a jam.
-- MAGIC
-- MAGIC The three conditions overlap. A mile in stop-and-go traffic can be both jammed and widely
-- MAGIC spread, so the shares do not add up to 100. If the measured share is far below 99%, look
-- MAGIC at the side streets first, where speed data is thinner.

-- COMMAND ----------

SELECT round(sum(vehicle_km) / 7 / 1.609344, -3) AS vehicle_miles_per_day,
       round(100 * sum(measured_km) / sum(vehicle_km), 1) AS measured_pct,
       round(100 * sum(over_limit_km) / sum(measured_km), 1) AS over_limit_pct,
       round(100 * sum(wide_spread_km) / sum(measured_km), 1) AS wide_spread_pct,
       round(100 * sum(jammed_km) / sum(measured_km), 1) AS jammed_pct,
       count(DISTINCT h3_r9) AS cells, count(DISTINCT hex_r6) AS hexagons_r6
FROM IDENTIFIER(feature_table)

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 4. Find the hotspots, two ways
-- MAGIC
-- MAGIC There are two fair ways to rank cells. They give different lists, so say which one you
-- MAGIC use.
-- MAGIC
-- MAGIC **Cell plus neighbors.** The first query adds each cell's risky miles to those of its six
-- MAGIC neighbors (`h3_kring` with k=1), so one odd cell cannot top the list on its own. With the
-- MAGIC defaults, West Century Boulevard and World Way by the airport and US-101 at the Four
-- MAGIC Level interchange lead the list.
-- MAGIC
-- MAGIC **Cell alone.** The second query ranks each cell on its own value, and the freeways take
-- MAGIC over: I-405, I-110, I-10, CA-110 and CA-2.
-- MAGIC
-- MAGIC **Why the lists differ.** A freeway is a thin line through the grid. The neighbors of a
-- MAGIC freeway cell can be quiet local streets, so with its neighbors the cell moves down the
-- MAGIC list. Where busy roads lie side by side, as around the airport and the Four Level
-- MAGIC interchange, groups of cells score high together.
-- MAGIC
-- MAGIC Risky miles add up the three conditions, so one mile can count up to three times. Read the
-- MAGIC sum as an index for ranking, not as a distance. Each row carries the cell boundary as WKT,
-- MAGIC ready for a map.

-- COMMAND ----------

WITH cell AS (
  SELECT h3_r9, sum(vehicle_km) / 7 / 1.609344 AS vmiles_day,
         sum(coalesce(over_limit_km, 0) + coalesce(wide_spread_km, 0) + coalesce(jammed_km, 0)) / 7 / 1.609344 AS risky_miles_day
  FROM IDENTIFIER(feature_table) GROUP BY h3_r9
),
smoothed AS (
  SELECT c.h3_r9, c.vmiles_day, c.risky_miles_day, sum(n.risky_miles_day) AS risky_miles_day_with_neighbors
  FROM (SELECT *, explode(h3_kring(h3_r9, 1)) AS nb FROM cell) c
  JOIN cell n ON n.h3_r9 = c.nb
  GROUP BY ALL
),
ranked AS (
  SELECT *, rank() OVER (ORDER BY risky_miles_day_with_neighbors DESC) AS rk FROM smoothed
),
top AS (SELECT * FROM ranked WHERE rk <= top_cells),
road AS (
  SELECT h3_r9, street_name FROM (
    SELECT s.h3_r9, s.street_name, row_number() OVER (PARTITION BY s.h3_r9 ORDER BY sum(s.length_m) DESC) AS r
    FROM IDENTIFIER(stats_schema || '.segments') s JOIN top t ON s.h3_r9 = t.h3_r9
    WHERE s.region = sample_region AND s.street_name IS NOT NULL
    GROUP BY s.h3_r9, s.street_name
  ) WHERE r = 1
)
SELECT t.rk, t.h3_r9, road.street_name AS main_road,
       round(t.vmiles_day, -2) AS vehicle_miles_per_day, round(t.risky_miles_day, -2) AS risky_miles_per_day,
       round(100 * t.risky_miles_day / t.vmiles_day) AS risky_index_pct,
       round(t.risky_miles_day_with_neighbors, -3) AS risky_miles_per_day_with_neighbors,
       h3_boundaryaswkt(t.h3_r9) AS cell_wkt
FROM top t LEFT JOIN road USING (h3_r9)
ORDER BY t.rk

-- COMMAND ----------

WITH cell AS (
  SELECT h3_r9, sum(vehicle_km) / 7 / 1.609344 AS vmiles_day,
         sum(coalesce(over_limit_km, 0) + coalesce(wide_spread_km, 0) + coalesce(jammed_km, 0)) / 7 / 1.609344 AS risky_miles_day
  FROM IDENTIFIER(feature_table) GROUP BY h3_r9
),
top AS (
  SELECT *, rank() OVER (ORDER BY risky_miles_day DESC) AS rk FROM cell QUALIFY rk <= top_cells
),
road AS (
  SELECT h3_r9, street_name FROM (
    SELECT s.h3_r9, s.street_name, row_number() OVER (PARTITION BY s.h3_r9 ORDER BY sum(s.length_m) DESC) AS r
    FROM IDENTIFIER(stats_schema || '.segments') s JOIN top t ON s.h3_r9 = t.h3_r9
    WHERE s.region = sample_region AND s.street_name IS NOT NULL
    GROUP BY s.h3_r9, s.street_name
  ) WHERE r = 1
)
SELECT t.rk, t.h3_r9, road.street_name AS main_road,
       round(t.vmiles_day) AS vehicle_miles_per_day, round(t.risky_miles_day) AS risky_miles_per_day,
       round(100 * t.risky_miles_day / t.vmiles_day) AS risky_index_pct,
       h3_boundaryaswkt(t.h3_r9) AS cell_wkt
FROM top t LEFT JOIN road USING (h3_r9)
ORDER BY t.rk

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 5. Check how much of the list is traffic
-- MAGIC
-- MAGIC A list of the cells with the most risky miles is partly a list of the busiest cells. This
-- MAGIC query shows how much. It takes the cells of the cell-alone list (`top_cells`, 20 by
-- MAGIC default) and gives their share of all risky miles next to their share of all driving.
-- MAGIC
-- MAGIC With the defaults, the 20 cells are 0.1% of all cells. They hold 1.9% of the risky miles
-- MAGIC and 1.4% of the vehicle-miles. So most of their lead comes from traffic. To compare the
-- MAGIC listed cells on how the traffic drives, read the `risky_index_pct` column in step 4.

-- COMMAND ----------

WITH cell AS (
  SELECT h3_r9, sum(vehicle_km) AS vehicle_km,
         sum(coalesce(over_limit_km, 0) + coalesce(wide_spread_km, 0) + coalesce(jammed_km, 0)) AS risky_km
  FROM IDENTIFIER(feature_table) GROUP BY h3_r9
),
ranked AS (
  SELECT *, rank() OVER (ORDER BY risky_km DESC) AS rk FROM cell
)
SELECT count_if(rk <= top_cells) AS cells_in_list,
       round(100 * count_if(rk <= top_cells) / count(*), 1) AS share_of_cells_pct,
       round(100 * sum(CASE WHEN rk <= top_cells THEN risky_km END) / sum(risky_km), 1) AS share_of_risky_miles_pct,
       round(100 * sum(CASE WHEN rk <= top_cells THEN vehicle_km END) / sum(vehicle_km), 1) AS share_of_vehicle_miles_pct
FROM ranked

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 6. Roll up to a territory
-- MAGIC
-- MAGIC The table carries the parent hexagons at resolutions 6 and 7, so a roll-up is a
-- MAGIC `GROUP BY` with the same sums as the headline. Resolution 7 hexagons are about 2 square
-- MAGIC miles each, and the Los Angeles box holds 431 of them.
-- MAGIC
-- MAGIC For ZIP codes or your own rating territories, join the resolution 9 cells to your boundary
-- MAGIC file. The samples carry no ZIP code boundaries.

-- COMMAND ----------

SELECT hex_r7,
       round(sum(vehicle_km) / 7 / 1.609344, -2) AS vehicle_miles_per_day,
       round(100 * sum(measured_km) / sum(vehicle_km), 1) AS measured_pct,
       round(100 * sum(over_limit_km) / sum(measured_km), 1) AS over_limit_pct,
       round(100 * sum(wide_spread_km) / sum(measured_km), 1) AS wide_spread_pct,
       round(100 * sum(jammed_km) / sum(measured_km), 1) AS jammed_pct,
       h3_boundaryaswkt(hex_r7) AS hexagon_wkt
FROM IDENTIFIER(feature_table)
GROUP BY hex_r7
ORDER BY vehicle_miles_per_day DESC

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 7. Run it on another area
-- MAGIC
-- MAGIC The area is just variables, so a second area is a second run: change the box in step 1,
-- MAGIC give `feature_table` a new name and run all. With the same week and the same definitions,
-- MAGIC each area gets its own mix.
-- MAGIC
-- MAGIC | Area | Box | Over the limit | In a jam |
-- MAGIC |---|---|---|---|
-- MAGIC | Los Angeles (`losangeles`) | 118.67 to 118.15 W, 33.70 to 34.34 N | 22.5% | 40.0% |
-- MAGIC | Antelope Valley (`losangeles`) | 118.30 to 117.90 W, 34.50 to 34.75 N | 36.3% | 22.3% |
-- MAGIC | Austin (`austin`) | 97.94 to 97.56 W, 30.10 to 30.52 N | 27.8% | 28.6% |
-- MAGIC
-- MAGIC The city jams most and the exurb drives fastest. Two areas can carry the same driving and
-- MAGIC very different risk, which is why the notebook keeps the three conditions apart.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Before you use the results
-- MAGIC
-- MAGIC - **No claims here.** The samples hold no claims, so nothing in this notebook shows that
-- MAGIC   the features predict losses. The `territory-risk-modeling` notebook shows how to test
-- MAGIC   that on held-out months and map blocks. Use the features alongside your existing rating
-- MAGIC   factors.
-- MAGIC - **One week.** Hourly speeds in the sample run from Sep 1 to Oct 31, 2025. Build more
-- MAGIC   weeks and check that the cells keep their order.
-- MAGIC - **A typical week of volumes.** Traffic Volumes is a modeled typical week (vintage 2025),
-- MAGIC   while speeds are measured in the week itself.
-- MAGIC - **Close to the Python notebook.** This notebook leaves out hours without percentiles; the
-- MAGIC   Python notebook leaves out hours measured from a single vehicle. Expect small
-- MAGIC   differences.
-- MAGIC - **Roads, not drivers.** The conditions describe traffic on roads, and they rank places
-- MAGIC   within one sample.

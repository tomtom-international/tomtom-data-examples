# Territory risk features in SQL

Road risk features for auto insurance in Databricks SQL alone: the three measures of
[`territory-risk-assessment`](https://github.com/tomtom-international/tomtom-data-examples/tree/main/databricks/use-cases/insurance/territory-risk-assessment), per H3 cell and hour of the week.

## The question

Many teams that price auto insurance work in SQL. They need the same road risk features the
territory risk assessment notebook computes in Python, as a SQL job they can schedule and join
to their own tables.

## What the notebook does

One statement builds a table with one row per H3 cell at resolution 9 and hour of the week.
Traffic Volumes gives the driving on each directional road segment in each hour, and Traffic
Stats gives how that traffic drove. Both carry a road segment id, so they can be joined road
by road, and the same H3 cell id. This build combines them per H3 cell and hour of the week,
an aggregation choice that needs no spatial function.

Each directional road segment and hour gets the same three tests as in the Python notebook:

- **Over the limit:** the share of traffic above the posted limit, read from the hour's 19
  speed percentiles.
- **Wide speed spread:** the standard deviation of speeds is above 0.4 times the harmonic
  mean.
- **Jam:** the harmonic mean speed is below 60% of the limit.

Each condition becomes vehicle-miles. Short queries on top give a headline for the area, the
hotspots ranked two ways (each cell alone, and each cell with its six neighbors), and a
roll-up to resolution 7 hexagons.

## Why it is built this way

- **An explicit box.** The sample regions reach far past their names, so the area is a
  bounding box rather than the region.
- **Local time.** Speeds are stored by UTC date and hour. The build reads one extra UTC day
  on each side and keeps the hours whose local date falls in the week, so each hour of the
  week is exactly one local day.
- **Unmeasured is not safe.** Hours without speed percentiles are left out, and the driving in
  them counts as unmeasured.
- **Three measures, kept apart.** The conditions overlap, so they stay separate; their sum is
  used only to rank cells.

## Before you use it

The measures describe roads and traffic, not drivers, and the samples hold no claims. Whether
the features predict losses is a question for the
[`territory-risk-modeling`](https://github.com/tomtom-international/tomtom-data-examples/tree/main/databricks/use-cases/insurance/territory-risk-modeling) notebook and your own data. Use them
alongside your existing rating factors.

Traffic Volumes is a modeled typical week, while speeds are measured in the week itself. This
notebook leaves out hours without percentiles, and the Python notebook leaves out hours
measured from a single vehicle, so expect small differences between the two. The terms are
defined in the
[insurance README](https://github.com/tomtom-international/tomtom-data-examples/blob/main/databricks/use-cases/insurance/README.md#terms).

## What you need

The TomTom Traffic Stats and Traffic Volumes samples, and a SQL warehouse or serverless
compute that supports SQL session variables. The defaults use the City of Los Angeles bounding
box and the week of Sep 8 to 14, 2025. On a Small serverless SQL warehouse the build takes 60
to 90 seconds, and each query after it under 10 seconds. It writes one table,
`workspace.default.territory_risk_cell_week` by default; set `feature_table` to a schema you
can write to.

## Learn more

About the speed data behind the features:
[TomTom Traffic Stats](https://www.tomtom.com/products/traffic-stats/).

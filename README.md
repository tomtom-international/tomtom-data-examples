# TomTom Data Samples and Use Cases

Ready-to-run notebooks for TomTom data samples, organized by the platform you run them on:

- **[`databricks/`](databricks/)**: the free samples on Databricks Marketplace. Traffic Stats,
  Traffic Volumes and Orbis Maps.
- **[`fabric/`](fabric/)**: the Area Analytics and Orbis Maps samples for Microsoft Fabric.

Each platform folder has the same two parts: `getting-started/`, with one notebook per dataset
that takes you from the data to a first result in minutes, and `use-cases/`, with notebooks that
join the datasets to answer one industry question end to end.

Want the samples on another platform? Open an issue and say which one.

## Databricks

Hourly traffic speeds per road (Traffic Stats), average daily traffic per road (Traffic
Volumes), and the TomTom Orbis road network in the Overture schema (Orbis Maps). Install a
sample, import a notebook, and **Run all**.

### Use cases

Each one answers a single question end to end with the free Traffic Stats, Traffic Volumes and
Orbis Maps samples; each README says which samples it needs. The notebooks that draw maps draw
them on the roads of the Orbis Maps sample.

**Insurance**

- **[Territory risk assessment](databricks/use-cases/insurance/territory-risk-assessment/)**: where and when the risky kilometres are driven: above the speed limit, with a wide spread of speeds, or in a jam. It also shows how one driver's speed compares with the traffic on the same road. No claims data needed.
- **[Territory risk modeling](databricks/use-cases/insurance/territory-risk-modeling/)**: how far road data gets a pricing model for postcodes with no claims history, and which road features help.
- **[Territory risk features in SQL](databricks/use-cases/insurance/territory-risk-sql/)**: the three road risk measures of the territory risk assessment in Databricks SQL alone, per H3 cell and hour of the week.

**Site selection**

- **[Reachable passes](databricks/use-cases/site-selection/reachable-passes/)**: why the feature you choose matters: how much of the traffic passing London fuel stations can turn in, why the access point decides the answer, and how far a simple count of the traffic within 250 m is from it. An illustrative example on sample data.
- **[Competitor analysis](databricks/use-cases/site-selection/competitor-analysis/)**: the fuel brands of central London compared by reachable passes, by hour, on weekdays and weekends, and by area. Builds on reachable passes. An illustrative example on sample data.

**Evaluating the data**

- **[Test the traffic samples before you buy](databricks/use-cases/test-before-you-buy/)**: SQL checks on the free samples that show what they hold, how much of the roads and the driving they cover, and how many hours have full speed readings.

### Getting started

Install a sample from Databricks Marketplace, then open its getting started notebook. The
[Databricks guide](databricks/docs/setup.md) has the steps, the compute to use, and what to
check when a notebook fails.

| Dataset | What it measures | Databricks | TomTom docs |
|---|---|---|---|
| **Traffic Stats** | Hourly speed and travel time statistics for individual road segments, from anonymised probe vehicles. | [sample, docs and notebooks](https://marketplace.databricks.com/details/2fef5730-7ec7-498f-bd46-e53d5eb61e53/TomTom_Traffic-Stats) | [docs](https://docs.tomtom.com/traffic-stats/documentation/batch/introduction) |
| **Traffic Volumes** | Annual average daily traffic per road segment, with a profile for every hour of the week. | [sample, docs and notebooks](https://marketplace.databricks.com/details/402bfd69-8015-4d8b-8420-a1856792f9a1/TomTom_Traffic-Volumes) | [docs](https://docs.tomtom.com/historical-traffic-volumes/documentation/product-information/introduction) |
| **Orbis Maps** | The TomTom Orbis road network in the Overture schema, with speed limits, speed profiles, signs and signals. | [sample, docs and notebooks](https://marketplace.databricks.com/details/c67659f9-b681-4c5b-a1f6-50a422102dd9/TomTom_Orbis-Maps) | [docs](https://docs.tomtom.com/tomtom-orbis-maps/documentation/introduction) |

The samples are metropolitan extracts rather than whole countries. Traffic Stats and Traffic
Volumes cover London, Austin, Los Angeles and Melbourne. Orbis Maps covers the first three, on
the same extents, so the datasets join with each other, which is what the use cases do.

## Microsoft Fabric

Hourly speed, congestion and travel time per ZIP code area (Area Analytics), and the TomTom
Orbis road network in the Overture schema (Orbis Maps), for the same 164 ZIP codes in Los
Angeles and Austin. The [Fabric README](fabric/README.md) lists the notebooks and how to run
them.

### Use cases

**Insurance**

- **[Territory risk assessment](fabric/use-cases/insurance/territory-risk/territory_risk_assessment.ipynb)**: what kind of driving happens in each ZIP code, and when: jams, and speed against the posted limit. No claims data needed.
- **[Territory risk modeling](fabric/use-cases/insurance/territory-risk/territory_risk_modeling.ipynb)**: what those measurements are worth as features of a risk model, tested against collisions reported in Los Angeles.

### Getting started

- **[Area Analytics](fabric/getting-started/area-analytics/area_analytics_getting_started.ipynb)**: what is in the tables and how to read them correctly.
- **[Orbis Maps](fabric/getting-started/orbis-maps/orbis_maps_getting_started.ipynb)**: the roads, speed limits, signs and signals, and the join to Area Analytics.

## Licence and support

The code in this repository is Apache-2.0. It does not cover the data: use of the data is
governed by the
[TomTom terms and conditions](https://docs.tomtom.com/legal/terms-and-conditions).

Questions about a marketplace listing, a wider extract, more history, or a commercial licence:
contact our tech expert team at
[tomtom.com/talk-with-an-expert](https://www.tomtom.com/talk-with-an-expert).

Problems with the code here: open an issue.

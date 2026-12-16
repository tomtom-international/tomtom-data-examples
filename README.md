# TomTom Data Samples and Use Cases

Ready-to-run notebooks for the free TomTom data samples on Databricks Marketplace: hourly
traffic speeds per road (Traffic Stats), average daily traffic per road (Traffic Volumes), and
the TomTom Orbis road network in the Overture schema (Orbis Maps). Install a sample, import a
notebook, and **Run all**.

- **[`getting-started/`](getting-started/)**: one notebook per dataset that takes you from a
  freshly installed sample to a first result in minutes.
- **[`use-cases/`](use-cases/)**: notebooks that join the datasets to answer one industry
  question end to end.

## Use cases

Each one answers a single question end to end with the free Traffic Stats, Traffic Volumes and
Orbis Maps samples; each README says which samples it needs. The notebooks that draw maps draw
them on the roads of the Orbis Maps sample.

**Insurance**

- **[Territory risk assessment](use-cases/insurance/territory-risk-assessment/)**: where and when the risky kilometres are driven: above the speed limit, with a wide spread of speeds, or in a jam. It also shows how one driver's speed compares with the traffic on the same road. No claims data needed.
- **[Territory risk modeling](use-cases/insurance/territory-risk-modeling/)**: how far road data gets a pricing model for postcodes with no claims history, and which road features help.
- **[Territory risk features in SQL](use-cases/insurance/territory-risk-sql/)**: the three road risk measures of the territory risk assessment in Databricks SQL alone, per H3 cell and hour of the week.

**Site selection**

- **[Reachable passes](use-cases/site-selection/reachable-passes/)**: why the feature you choose matters: how much of the traffic passing London fuel stations can turn in, why the access point decides the answer, and how far a simple count of the traffic within 250 m is from it. An illustrative example on sample data.
- **[Competitor analysis](use-cases/site-selection/competitor-analysis/)**: the fuel brands of central London compared by reachable passes, by hour, on weekdays and weekends, and by area. Builds on reachable passes. An illustrative example on sample data.

**Evaluating the data**

- **[Test the traffic samples before you buy](use-cases/test-before-you-buy/)**: SQL checks on the free samples that show what they hold, how much of the roads and the driving they cover, and how many hours have full speed readings.

## Getting started

Install a sample from Databricks Marketplace, then open its getting started notebook. The
[Databricks guide](docs/databricks.md) has the steps, the compute to use, and what to check when
a notebook fails.

| Dataset | What it measures | Databricks | TomTom docs |
|---|---|---|---|
| **Traffic Stats** | Hourly speed and travel time statistics for individual road segments, from anonymised probe vehicles. | [sample, docs and notebooks](https://marketplace.databricks.com/details/2fef5730-7ec7-498f-bd46-e53d5eb61e53/TomTom_Traffic-Stats) | [docs](https://docs.tomtom.com/traffic-stats/documentation/batch/introduction) |
| **Traffic Volumes** | Annual average daily traffic per road segment, with a profile for every hour of the week. | [sample, docs and notebooks](https://marketplace.databricks.com/details/402bfd69-8015-4d8b-8420-a1856792f9a1/TomTom_Traffic-Volumes) | [docs](https://docs.tomtom.com/historical-traffic-volumes/documentation/product-information/introduction) |
| **Orbis Maps** | The TomTom Orbis road network in the Overture schema, with speed limits, speed profiles, signs and signals. | [sample, docs and notebooks](https://marketplace.databricks.com/details/c67659f9-b681-4c5b-a1f6-50a422102dd9/TomTom_Orbis-Maps) | [docs](https://docs.tomtom.com/tomtom-orbis-maps/documentation/introduction) |

The samples are metropolitan extracts rather than whole countries. Traffic Stats and Traffic
Volumes cover London, Austin, Los Angeles and Melbourne. Orbis Maps covers the first three, on
the same extents, so the datasets join with each other, which is what the use cases do.

Want the samples on another platform? Open an issue and say which one.

## Licence and support

The code in this repository is Apache-2.0. It does not cover the data: use of the data is
governed by the
[TomTom terms and conditions](https://docs.tomtom.com/legal/terms-and-conditions).

Questions about a marketplace listing, a wider extract, more history, or a commercial licence:
contact our tech expert team at
[tomtom.com/talk-with-an-expert](https://www.tomtom.com/talk-with-an-expert).

Problems with the code here: open an issue.

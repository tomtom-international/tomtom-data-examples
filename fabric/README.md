# TomTom data samples on Microsoft Fabric

Notebooks for the TomTom Area Analytics and Orbis Maps samples, which cover the same 162 ZIP
codes in Los Angeles and Austin, so the two join with each other.

## Getting started

| Notebook | Dataset | What it covers |
|---|---|---|
| [`area_analytics_getting_started.ipynb`](getting-started/area-analytics/area_analytics_getting_started.ipynb) | Area Analytics | Speed, free-flow speed, congestion and travel time per ZIP code area, hour by hour and by road class, November 2025 to October 2026. |
| [`orbis_maps_getting_started.ipynb`](getting-started/orbis-maps/orbis_maps_getting_started.ipynb) | Orbis Maps | The road network in the Overture schema: segments with speed limits and driven speeds, traffic signs and traffic signals. |

## Use cases

**Insurance**

| Notebook | Question |
|---|---|
| [`territory_risk_assessment.ipynb`](use-cases/insurance/territory-risk/territory_risk_assessment.ipynb) | What kind of driving happens in each ZIP code, and when? Jams and speed against the limit, from Area Analytics and Orbis Maps together. No claims data needed. |
| [`territory_risk_modeling.ipynb`](use-cases/insurance/territory-risk/territory_risk_modeling.ipynb) | What are those measurements worth as model features? Tested against collisions reported in Los Angeles. |

The two share a folder because the modeling notebook reads what the assessment notebook saves
next to itself. See the [folder README](use-cases/insurance/territory-risk/).

## Running the notebooks

Each notebook reads the samples from Azure with DuckDB and keeps a local copy in a folder next
to itself, so the first run takes a few minutes and later runs are quick. Sign in first with
`az login`, using an account that can read the samples. Each notebook installs its own Python
packages in its first cell.

The notebooks are saved with their outputs, so the charts and tables can be read on GitHub
without running anything.

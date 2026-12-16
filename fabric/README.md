# TomTom data samples on Microsoft Fabric

Notebooks for the TomTom Area Analytics and Orbis Maps samples, which both cover Los Angeles
and Austin, so the two join with each other.

## Getting started

| Notebook | Dataset | What it covers |
|---|---|---|
| [`area_analytics_getting_started.ipynb`](getting-started/area-analytics/area_analytics_getting_started.ipynb) | Area Analytics | Speed, free-flow speed, congestion and travel time per ZIP code area, hour by hour and by road class, December 2025 to November 2026. |
| [`orbis_maps_getting_started.ipynb`](getting-started/orbis-maps/orbis_maps_getting_started.ipynb) | Orbis Maps | The road network in the Overture schema: segments with speed limits and driven speeds, traffic signs and traffic signals. |

## Documentation

- **Area Analytics:** the [product documentation](https://docs.tomtom.com/area-analytics/documentation/product-information/introduction) explains the product, its metrics and
  how they are calculated.
- **Orbis Maps:** the [product documentation](https://docs.tomtom.com/tomtom-orbis-maps/documentation/introduction) gives an overview of the map. The full
  specification of the tables and columns ships with the data, in the sample folder of the
  Orbis Maps lakehouse.

## Use cases

**Insurance**

| Notebook | Question |
|---|---|
| [`territory_risk_assessment.ipynb`](use-cases/insurance/territory-risk/territory_risk_assessment.ipynb) | What kind of driving happens in each ZIP code, and when? Jams and speed against the limit, from Area Analytics and Orbis Maps together. No claims data needed. |
| [`territory_risk_modeling.ipynb`](use-cases/insurance/territory-risk/territory_risk_modeling.ipynb) | What are those measurements worth as model features? Tested against collisions reported in Los Angeles. |

Run them in that order: the modeling notebook reads the feature table that the assessment
notebook saves in the lakehouse. See the [folder README](use-cases/insurance/territory-risk/).

## Running the notebooks

The notebooks run in Microsoft Fabric. They read the samples from your lakehouses with DuckDB,
so there is nothing to sign in to. For each notebook:

1. **Download** the `.ipynb` file from this repository.
2. **Import** it into your Fabric workspace: in the workspace, choose **Import**, then
   **Notebook**, then **From this computer**.
3. **Attach the default lakehouse**: open the notebook, and in the Explorer pane on the left
   choose **Add data items** and pick the lakehouse in the table below.
4. **Run all cells.** The first cell installs the Python packages the notebook needs, at fixed
   versions.

Where the table lists a second lakehouse, the notebook finds and mounts it. It uses the first
lakehouse with the folder in the table, in the workspace of the default lakehouse or of the
notebook. To use another lakehouse, put its name in the setup cell. If that lakehouse is in
another workspace, also put the workspace ID in the setup cell.

| Notebook | Default lakehouse | Second lakehouse | Setting to name it |
|---|---|---|---|
| `orbis_maps_getting_started.ipynb` | Orbis Maps | Area Analytics, with a `Tables/aa` folder, for section 8 | `AA_LAKEHOUSE` |
| `area_analytics_getting_started.ipynb` | Area Analytics | Orbis Maps, with a `Files/ogp` folder | `ORBIS_LAKEHOUSE` |
| `territory_risk_assessment.ipynb` | Area Analytics | Orbis Maps, with a `Files/ogp` folder | `ORBIS_LAKEHOUSE` |
| `territory_risk_modeling.ipynb` | Area Analytics | Orbis Maps, with a `Files/ogp` folder | `ORBIS_LAKEHOUSE` |

A notebook file uploaded to the `Files` folder of a lakehouse cannot be run from there. It has
to be imported into the workspace as in step 2.

**What the notebooks read.** The Orbis Maps notebook reads the Parquet files of the newest
release folder under `Files/ogp`, such as `26380.001.sample`. To read another release, set
`ORBIS_RELEASE` in the setup cell. The Area Analytics notebook reads every monthly Delta table
in the `aa` schema under `Tables`, so a new month is read on the next run. Those tables name
each ZIP area by an ID. That ID is the ID of the same ZIP in the Orbis Maps postal areas, so
the notebook also reads the ZIP codes from the Orbis Maps lakehouse.

**What the notebooks save.** The notebooks save their tables in folders under `Files` in the
default lakehouse, which keeps them after the session ends. The Area Analytics notebook saves
to `area_analytics`, and the two territory risk notebooks save to `territory_risk`.

The notebooks are saved with their outputs from a run on the full Area Analytics and Orbis Maps
samples, so their charts and tables can be read on GitHub without running anything.

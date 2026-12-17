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
- **Orbis Maps:** the [product documentation](https://docs.tomtom.com/tomtom-orbis-maps/documentation/introduction) gives an overview of the map. The full specification of the tables and columns ships with the data, in the sample folder of
the Orbis Maps data, next to the theme folders.

## Use cases

**Insurance**

| Notebook | Question |
|---|---|
| [`territory_risk_assessment.ipynb`](use-cases/insurance/territory-risk/territory_risk_assessment.ipynb) | What kind of driving happens in each ZIP code, and when? Jams and speed against the limit, from Area Analytics and Orbis Maps together. No claims data needed. |
| [`territory_risk_modeling.ipynb`](use-cases/insurance/territory-risk/territory_risk_modeling.ipynb) | What are those measurements worth as model features? Tested against collisions reported in Los Angeles. |

Each runs on its own: the modeling notebook builds the assessment's feature table itself. Read
the assessment first to see what the measurements mean. See the
[folder README](use-cases/insurance/territory-risk/).

## Running the notebooks

The notebooks run in Microsoft Fabric and read the samples from your Fabric data share. For each
notebook:

1. **Download** the `.ipynb` file from this repository.
2. **Import** it into a Fabric workspace: choose **Import**, then **Notebook**, then **From this
   computer**.
3. **Name your share** in the setup cell, the second code cell under **Setup**:

   ```python
   SHARE_WORKSPACE = "Your_Workspace"        # the workspace that accepted the share
   AA_ITEM = "aa_sample_2026..._abe8..."     # the Area Analytics item of the share
   OGP_ITEM = "ogp_sample_2026..._8c61..."   # the Orbis Maps item of the share
   ```

   Copy the two item names from the **Items** tab of the share. Leave `SHARE_WORKSPACE` empty if
   the notebook is in that workspace. The Orbis Maps notebook needs only `OGP_ITEM`.
4. **Run all cells.**

The notebooks save their tables as CSV files in the notebook itself. To download one, open
**Resources**, then **Built-in**, in the Explorer pane on the left. To save them in a lakehouse
instead, put its name in `OUTPUT_LAKEHOUSE` in the setup cell.

The first run of `territory_risk_modeling.ipynb` downloads about 140,000 collisions from
data.ca.gov, which takes ten to fifteen minutes. Later runs use the saved copy.

The notebooks are saved with their outputs from a run on the full Area Analytics and Orbis Maps
samples, so their charts and tables can be read on GitHub without running anything.

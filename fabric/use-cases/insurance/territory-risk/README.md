# Territory risk

Two notebooks that describe each ZIP code by its roads and by how they are driven, for the
ZIP codes in Los Angeles and Austin that the Area Analytics and Orbis Maps samples share.

| Order | Notebook | What it does |
|---|---|---|
| 1 | [`territory_risk_assessment.ipynb`](territory_risk_assessment.ipynb) | Measures two conditions per ZIP code and keeps them apart: jams, and speed against the posted limit. Saves the measurements as `territory_risk_features`. No claims data needed. |
| 2 | [`territory_risk_modeling.ipynb`](territory_risk_modeling.ipynb) | Fits those measurements against collisions reported in Los Angeles, from the open California Crash Reporting System, and shows how to test what each dataset adds. The sample is too small to measure it. Saves `territory_risk_scores`. |

Both run in a Microsoft Fabric notebook and read the Area Analytics and Orbis Maps samples from
your Fabric data share. Set `AA_ITEM` and `OGP_ITEM` in the setup cell to the names of the two
items of the share, as its **Items** tab shows them. If the share is in another workspace than
the notebook, also set `SHARE_WORKSPACE` to that workspace's name.

The two notebooks do not depend on each other. The modeling notebook builds the assessment's
feature table itself, for both cities, and then models Los Angeles. Both save their tables as
CSV files in a `territory_risk` folder in the notebook's built-in resources: to download one,
open **Resources**, then **Built-in**, in the Explorer pane. The modeling notebook keeps the
collisions it downloads there too, so later runs skip the download. To save in a lakehouse
instead, put its name in `OUTPUT_LAKEHOUSE` in the setup cell.

The assessment notebook takes a minute or two. The first run of the modeling notebook downloads
about 140,000 collisions, which takes ten to fifteen minutes.

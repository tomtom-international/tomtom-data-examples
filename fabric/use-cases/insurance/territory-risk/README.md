# Territory risk

Two notebooks that describe each ZIP code by its roads and by how they are driven, for the 164
ZIP codes in Los Angeles and Austin that the Area Analytics and Orbis Maps samples share.

| Order | Notebook | What it does |
|---|---|---|
| 1 | [`territory_risk_assessment.ipynb`](territory_risk_assessment.ipynb) | Measures two conditions per ZIP code and keeps them apart: jams, and speed against the posted limit. Saves the measurements as `territory_risk_features.parquet`. No claims data needed. |
| 2 | [`territory_risk_modeling.ipynb`](territory_risk_modeling.ipynb) | Fits those measurements against collisions reported in Los Angeles, from the open California Crash Reporting System, and shows what each dataset adds. Saves `territory_risk_scores.parquet`. |

Both run in a Microsoft Fabric notebook and read two lakehouses. Attach the lakehouse with the
Area Analytics tables as the default lakehouse. The notebook finds the lakehouse with the Orbis
Maps files and mounts it: the first lakehouse with a `Files/ogp` folder, in the workspace of the
default lakehouse or of the notebook. To use another lakehouse, set `ORBIS_LAKEHOUSE` in the
setup cell.

Run the assessment notebook first, and give both notebooks the same default lakehouse. The
assessment notebook saves the feature table in a `territory_risk` folder under `Files` there.
The modeling notebook reads it from that folder, keeps its collisions and its scores in the
same place, and stops with a message if the feature table is missing.

The assessment notebook takes a minute or two. The first run of the modeling notebook downloads
about 140,000 collisions, which takes ten to fifteen minutes.

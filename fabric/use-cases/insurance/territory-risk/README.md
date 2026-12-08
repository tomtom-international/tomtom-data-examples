# Territory risk

Two notebooks that describe each ZIP code by its roads and by how they are driven, for the 162
ZIP codes in Los Angeles and Austin that the Area Analytics and Orbis Maps samples share.

| Order | Notebook | What it does |
|---|---|---|
| 1 | [`territory_risk_assessment.ipynb`](territory_risk_assessment.ipynb) | Measures two conditions per ZIP code and keeps them apart: jams, and speed against the posted limit. Saves the measurements as `territory_risk_features.parquet`. No claims data needed. |
| 2 | [`territory_risk_modeling.ipynb`](territory_risk_modeling.ipynb) | Fits those measurements against collisions reported in Los Angeles, from the open California Crash Reporting System, and shows what each dataset adds. Saves `territory_risk_scores.parquet`. |

Run the assessment notebook first, and keep both notebooks in the same folder. The modeling
notebook reads the feature table and the local copies of the samples that the assessment
notebook leaves next to itself, and stops with a message if they are missing.

The first run of the assessment notebook downloads about 215 MB and takes six to seven minutes.
The first run of the modeling notebook downloads about 140,000 collisions, which takes ten to
fifteen minutes.

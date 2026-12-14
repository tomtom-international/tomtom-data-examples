# Databricks notebook source
# MAGIC %md
# MAGIC # Reachable passes: how much passing traffic can turn in?
# MAGIC
# MAGIC A fuel site on a road with 60,000 vehicles a day sounds like a winner. But a driver on
# MAGIC the far carriageway of a dual carriageway cannot reach it without a U-turn, and a driver
# MAGIC on the far side of a busy two-way road has to turn across oncoming traffic. Raw traffic
# MAGIC counts all of them.
# MAGIC
# MAGIC **Reachable passes** counts only the traffic that can turn in: the vehicles passing on
# MAGIC the side of the road a driver can enter from, weighted by how likely a turn is on that
# MAGIC kind of road. It is the first question a site analyst asks: is this site worth studying
# MAGIC at all?
# MAGIC
# MAGIC This notebook computes reachable passes for three candidate fuel sites and compares them
# MAGIC hour by hour, against each other and against every kerb in the city. It uses an
# MAGIC explainable proxy, so every step is a line of code you can change.
# MAGIC
# MAGIC | Step | Data |
# MAGIC |---|---|
# MAGIC | Which roads pass the site, in which direction, and on which side | TomTom Traffic Stats directional segments |
# MAGIC | How many vehicles pass, for every hour of the week | TomTom Traffic Volumes |
# MAGIC | How fast they pass, hour by hour | TomTom Traffic Stats hourly speeds |
# MAGIC | The roads the maps are drawn on | TomTom Orbis Maps |
# MAGIC
# MAGIC **What you need.** The three free samples from Databricks Marketplace: TomTom Traffic
# MAGIC Stats, TomTom Traffic Volumes and TomTom Orbis Maps, the same ones the insurance use
# MAGIC cases use. The `region` widget picks the city. Orbis Maps has no Melbourne extract, so
# MAGIC there the maps are drawn without roads.
# MAGIC
# MAGIC The three sites are hypothetical candidates that the notebook picks from the data. To
# MAGIC test your own, put them in the `sites` widget.

# COMMAND ----------

# MAGIC %pip install h3==4.5.0 shapely==2.1.2 pydeck==0.9.1 plotly==5.24.1

# COMMAND ----------

import html

import h3
import numpy as np
import pandas as pd
import plotly.graph_objects as go
import pydeck as pdk
import shapely
from plotly.subplots import make_subplots
from pyspark.sql.types import DecimalType


def collect(query):
    """Run a query into pandas. Spark types expressions built from literals such as `1.0` as
    DECIMAL, which pandas receives as decimal.Decimal objects that plotting cannot use."""
    frame = spark.sql(query)
    decimals = {f.name: float for f in frame.schema if isinstance(f.dataType, DecimalType)}
    return frame.toPandas().astype(decimals)


# One colour per site, in a fixed order, checked for colour-vision deficiency as a set of three.
SITE_COLORS = ["#257de0", "#f47230", "#00b894"]
GREY = "#9e9e9e"
FONT = dict(family="Inter, Helvetica, Arial, sans-serif", size=13, color="#191919")
LAYOUT = dict(template="plotly_white", font=FONT, margin=dict(l=40, r=20, t=70, b=40),
              hoverlabel=dict(font_family=FONT["family"]))
DAYS = ["Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"]


def rgb(hex_color, alpha=255):
    """A hex colour as [r, g, b, alpha], the form pydeck takes."""
    return [int(hex_color[i:i + 2], 16) for i in (1, 3, 5)] + [alpha]


def rgba(hex_color, opacity):
    """A hex colour with an opacity from 0 to 1, as CSS, the form Plotly takes."""
    r, g, b, _ = rgb(hex_color)
    return f"rgba({r},{g},{b},{opacity})"

# COMMAND ----------

dbutils.widgets.text("stats_catalog", "TomTom_Traffic_Stats", "Traffic Stats catalog")
dbutils.widgets.text("volumes_catalog", "TomTom_Traffic_Volumes", "Traffic Volumes catalog")
dbutils.widgets.text("maps_catalog", "TomTom_Orbis_Maps", "Orbis Maps catalog")
dbutils.widgets.text("region", "london", "Region: london, austin, losangeles or melbourne")
dbutils.widgets.text("vintage_year", "2025", "Traffic Volumes vintage")
dbutils.widgets.text("first_date", "2025-09-01", "First Traffic Stats date, UTC")
dbutils.widgets.text("last_date", "2025-09-07", "Last Traffic Stats date, UTC")
dbutils.widgets.text("radius_km", "5", "Study area radius around the centre, km")
dbutils.widgets.text("sites", "", "Your own sites: name,lat,lon; name,lat,lon (empty: pick 3)")

stats = dbutils.widgets.get("stats_catalog") + ".traffic_stats_batch"
volumes = dbutils.widgets.get("volumes_catalog") + ".traffic_volumes"
maps = dbutils.widgets.get("maps_catalog") + ".orbis_maps"
region = dbutils.widgets.get("region")
vintage_year = int(dbutils.widgets.get("vintage_year"))
first_date = dbutils.widgets.get("first_date")
last_date = dbutils.widgets.get("last_date")
radius_km = float(dbutils.widgets.get("radius_km"))
own_sites = dbutils.widgets.get("sites").strip()

CENTRES = {"london": (51.5074, -0.1278), "austin": (30.2672, -97.7431),
           "losangeles": (34.0522, -118.2437), "melbourne": (-37.8136, 144.9631)}
if region not in CENTRES:
    raise ValueError(f"Unknown region '{region}'. Use one of {', '.join(CENTRES)}.")
centre_lat, centre_lon = CENTRES[region]
# Drivers keep left in the UK and Australia, so the kerb a driver can pull in to is on the left.
DRIVE_ON_LEFT = region in ("london", "melbourne")

for schema in (stats, volumes, maps):
    try:
        spark.sql(f"DESCRIBE SCHEMA {schema}")
    except Exception as error:
        raise ValueError(
            f"Cannot read {schema}. The error was: {error}. Set the catalog widgets at the top "
            f"of this notebook to the catalogs you accepted when you installed the three "
            f"listings. Run SHOW CATALOGS if you are not sure what they were called."
        ) from None

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. The roads, their directions and their traffic
# MAGIC
# MAGIC Traffic Stats stores one row per **direction** of a road: a two-way street is two rows
# MAGIC whose lines run in opposite directions, and each carriageway of a dual carriageway is
# MAGIC one row of its own. That is what tells us which side of the road a driver is on.
# MAGIC Traffic Volumes gives the vehicles per day and per hour of the week on each road.
# MAGIC
# MAGIC Both datasets are TomTom roads, so each direction finds its traffic estimate by lying
# MAGIC on the same line. The notebook works in local metres, which keeps distances and sides
# MAGIC simple.

# COMMAND ----------

# The study area as H3 cells of resolution 9 (about 0.1 km² each), the cell both datasets carry.
centre_cell = h3.latlng_to_cell(centre_lat, centre_lon, 9)
# Neighbouring cells are sqrt(3) edge lengths apart.
rings = int(radius_km * 1000 / (np.sqrt(3) * h3.average_hexagon_edge_length(9, unit="m"))) + 1
study_cells = pd.DataFrame({"cell": sorted(h3.grid_disk(centre_cell, rings))})
study_cells["cell_int"] = [str(h3.str_to_int(c)) for c in study_cells.cell]
spark.createDataFrame(study_cells).createOrReplaceTempView("study_cells")
# The H3 column may be stored as text or as a number, so the join accepts both.
IN_STUDY = "CAST({col} AS STRING) IN (SELECT cell FROM study_cells UNION ALL SELECT cell_int FROM study_cells)"

directions = collect(f"""
    SELECT dseg_id, new_segment_id, frc, speed_limit_kph, street_name, length_m,
           form_of_way, bearing_deg, CAST(h3_r9 AS STRING) AS h3_r9, geometry_wkt
    FROM {stats}.segments
    WHERE region = '{region}' AND is_navigable AND NOT coalesce(has_restricted_access, false)
      AND {IN_STUDY.format(col="h3_r9")}
    """)
traffic = collect(f"""
    SELECT segment_id, frc AS aadt_frc, aadt, aadt_by_day_hour, geometry_wkt
    FROM {volumes}.aadt_segments
    WHERE region = '{region}' AND vintage_year = {vintage_year}
      AND {IN_STUDY.format(col="h3_r9")}
    """)
if directions.empty or traffic.empty:
    raise ValueError(f"No roads found within {radius_km} km of the centre of {region}. Check "
                     f"the region and the vintage year.")

LAT0 = np.radians(centre_lat)


def to_metres(lon, lat):
    """Local equirectangular metres around the study centre. Good to a few centimetres over
    tens of kilometres, which is all a kerb-side question needs."""
    return np.c_[(np.asarray(lon) - centre_lon) * 111_320 * np.cos(LAT0),
                 (np.asarray(lat) - centre_lat) * 110_540]


def to_lonlat(xy):
    xy = np.atleast_2d(xy)
    return np.c_[centre_lon + xy[:, 0] / (111_320 * np.cos(LAT0)), centre_lat + xy[:, 1] / 110_540]


def project(wkt):
    return shapely.transform(shapely.from_wkt(wkt), lambda c: to_metres(c[:, 0], c[:, 1]))


directions["line"] = project(directions.geometry_wkt.to_numpy())
traffic["line"] = project(traffic.geometry_wkt.to_numpy())

# Each direction takes the traffic estimate of the road it lies on: the nearest Traffic Volumes
# line to its midpoint, within 8 m.
mids = shapely.line_interpolate_point(directions.line.to_numpy(), 0.5, normalized=True)
tree = shapely.STRtree(traffic.line.to_numpy())
(hit, match), gap = tree.query_nearest(mids, max_distance=8, return_distance=True, all_matches=False)
directions["traffic_row"] = pd.Series(match, index=hit).reindex(range(len(directions)))
directions = directions.dropna(subset=["traffic_row"]).astype({"traffic_row": int})
# The tree returns positions, so join on positions, not on index labels.
directions = directions.join(traffic[["aadt", "aadt_by_day_hour"]].reset_index(drop=True),
                             on="traffic_row")
directions = directions[directions.aadt > 0]

# A road is two-way when another direction runs the same line backwards.
ends = np.array([[l.coords[0], l.coords[-1]] for l in directions.line]).round(0)
keys = [tuple(e.ravel()) for e in ends]
reverse = {tuple(np.r_[e[1], e[0]]) for e in ends}
shared = directions.new_segment_id.map(directions.new_segment_id.value_counts()) > 1
directions["two_way"] = np.array([k in reverse for k in keys]) | shared.to_numpy()
directions = directions.reset_index(drop=True)
print(f"{len(directions):,} road directions with a traffic estimate within {radius_km:g} km "
      f"of the centre of {region}, {directions.two_way.mean():.0%} of them on two-way roads.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. The reachable passes model
# MAGIC
# MAGIC For each direction of road that passes a site:
# MAGIC
# MAGIC 1. **Direction split.** A two-way road's daily traffic is split 50/50 between its two
# MAGIC    directions. A one-way road or carriageway keeps all of it.
# MAGIC 2. **Side of the road.** Traffic on the kerb side can pull straight in (weight 1). On a
# MAGIC    two-way road, traffic on the far side has to turn across oncoming traffic (weight
# MAGIC    0.3). On a one-way street both kerbs are easy (weight 1). The far carriageway of a dual
# MAGIC    carriageway needs a U-turn (weight 0).
# MAGIC 3. **Turn-in rate.** The share of reachable drivers who would turn in, which rises on
# MAGIC    slower, more local roads: `0.05 + 0.05 × frc / 7`, where the road class `frc` runs
# MAGIC    from 0 (motorway) to 7 (local road).
# MAGIC
# MAGIC **Reachable passes = vehicles × direction split × side weight × turn-in rate**, summed
# MAGIC over the directions passing the site. It is an index of daily turn-in opportunities, not
# MAGIC a sales forecast. The weights are judgement, not fitted, so section 8 tests how much the
# MAGIC ranking depends on them.

# COMMAND ----------

TWO_WAY_SHARE = 0.5      # share of a two-way road's traffic in each direction
ACROSS_WEIGHT = 0.3      # far side of a two-way road: a turn across oncoming traffic
TURN_BASE, TURN_SLOPE = 0.05, 0.05
SNAP_M = 40              # how far from the site a passing road may be
KERB = "kerb side"
SIDE_WEIGHTS = {KERB: 1.0, "far side, one-way street": 1.0, "far side, across traffic": ACROSS_WEIGHT,
                "far carriageway, needs a U-turn": 0.0}


def travel_direction(line, at, bearing_deg):
    """Unit vector of travel at distance `at` along a direction's line. The line's own order
    gives the local direction; the segment's bearing settles it if the line runs backwards."""
    a = shapely.line_interpolate_point(line, max(at - 1, 0))
    b = shapely.line_interpolate_point(line, min(at + 1, line.length))
    v = np.array([b.x - a.x, b.y - a.y])
    v = v / (np.linalg.norm(v) or 1)
    if pd.notna(bearing_deg):
        heading = np.radians(bearing_deg)
        if v @ np.array([np.sin(heading), np.cos(heading)]) < 0:
            v = -v
    return v


def frontage(site_xy, roads=directions):
    """The road directions passing one site, with the side of the road each one is on and its
    reachable passes. One row per direction: the nearest road on each side of the site."""
    site = shapely.Point(site_xy)
    near = roads[shapely.distance(roads.line.to_numpy(), site) <= SNAP_M].copy()
    if near.empty:
        return near
    near["distance_m"] = shapely.distance(near.line.to_numpy(), site)
    nearest = near.loc[near.distance_m.idxmin()]
    # The roads of the frontage are the nearest road's: the same name, or the same class if
    # it has none. Side streets drop out.
    same_road = (near.street_name == nearest.street_name) if pd.notna(nearest.street_name) \
        else (near.frc == nearest.frc)
    near = near[same_road].copy()
    left = []
    for line, bearing in zip(near.line, near.bearing_deg):
        at = line.project(site)
        p = line.interpolate(at)
        d = travel_direction(line, at, bearing)
        left.append(d[0] * (site.y - p.y) - d[1] * (site.x - p.x) > 0)
    near["on_kerb_side"] = np.array(left) == DRIVE_ON_LEFT
    # Two directions on the same side would count one stream of traffic twice, so keep the
    # nearest direction on each side.
    near = near.sort_values("distance_m").drop_duplicates("on_kerb_side")
    closest = near.distance_m.min()

    def side(row):
        if row.on_kerb_side:
            return KERB
        if row.two_way:
            return "far side, across traffic"
        return "far side, one-way street" if row.distance_m == closest \
            else "far carriageway, needs a U-turn"

    near["side"] = near.apply(side, axis=1)
    near["vehicles"] = near.aadt * np.where(near.two_way, TWO_WAY_SHARE, 1.0)
    near["side_weight"] = near.side.map(SIDE_WEIGHTS)
    near["turn_rate"] = TURN_BASE + TURN_SLOPE * near.frc / 7
    near["reachable"] = near.vehicles * near.side_weight * near.turn_rate
    return near

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Three candidate sites
# MAGIC
# MAGIC Unless you gave your own sites, the notebook picks three road layouts a fuel retailer
# MAGIC meets every day, each the busiest of its kind in the study area:
# MAGIC
# MAGIC - **Site A, dual carriageway**: a fast main road whose two directions are separate.
# MAGIC - **Site B, one-way street**: an urban road with all its traffic in one direction.
# MAGIC - **Site C, two-way road**: a main road with both directions on one carriageway.
# MAGIC
# MAGIC Each site sits 20 m from the road on the kerb side, as a forecourt would. Motorways,
# MAGIC slip roads and roundabouts are left out, and the sites are at least 1 km apart.

# COMMAND ----------

OFFSET_M = 20
pickable = directions[
    directions.frc.between(1, 4) & (directions.length_m >= 80) & directions.street_name.notna()
    & ~directions.form_of_way.fillna("").str.lower().str.contains("slip|roundabout|ramp")
].copy()
speed_limit = pickable.speed_limit_kph.fillna(0)
ARCHETYPES = [
    ("Site A · dual carriageway", ~pickable.two_way & (pickable.frc <= 2) & (speed_limit >= 60)),
    ("Site B · one-way street", ~pickable.two_way & (pickable.frc >= 3) & (speed_limit <= 50)),
    ("Site C · two-way road", pickable.two_way & pickable.frc.between(2, 3)),
]


def kerb_point(line, bearing_deg):
    """A point OFFSET_M from the middle of a direction's line, on its kerb side."""
    at = line.length / 2
    p, d = line.interpolate(at), travel_direction(line, at, bearing_deg)
    normal = np.array([-d[1], d[0]]) * (1 if DRIVE_ON_LEFT else -1)
    return np.array([p.x, p.y]) + OFFSET_M * normal


sites = []
if own_sites:
    for part in own_sites.split(";"):
        name, lat, lon = [x.strip() for x in part.split(",")]
        sites.append({"site": name, "xy": to_metres([float(lon)], [float(lat)])[0]})
else:
    for name, mask in ARCHETYPES:
        for _, row in pickable[mask].sort_values("aadt", ascending=False).iterrows():
            xy = kerb_point(row.line, row.bearing_deg)
            if all(np.hypot(*(xy - s["xy"])) > 1000 for s in sites) and \
                    row.street_name not in {s["street"] for s in sites}:
                sites.append({"site": name, "xy": xy, "street": row.street_name})
                break
        else:
            print(f"No road in the study area fits '{name}'; try a larger radius_km.")

fronts = []
for i, s in enumerate(sites[:3]):
    f = frontage(s["xy"])
    if f.empty:
        print(f"{s['site']}: no road with a traffic estimate within {SNAP_M} m, so it is skipped.")
        continue
    s["lon"], s["lat"] = to_lonlat(s["xy"])[0]
    s["color"] = SITE_COLORS[len(fronts)]
    s["street"] = f.sort_values("distance_m").street_name.iloc[0] or "unnamed road"
    fronts.append(f.assign(site=s["site"]))
sites = [s for s in sites[:3] if "color" in s]
front = pd.concat(fronts, ignore_index=True)
COLOR = {s["site"]: s["color"] for s in sites}
NAMES = [s["site"] for s in sites]

summary = (front.groupby("site", sort=False)
           .agg(passing=("vehicles", "sum"), reachable=("reachable", "sum"))
           .reindex(NAMES))
summary["share"] = summary.reachable / summary.passing
summary["street"] = [s["street"] for s in sites]
display(front[["site", "street_name", "side", "two_way", "frc", "aadt", "vehicles",
               "side_weight", "turn_rate", "reachable", "distance_m"]].round(3))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. The sites at a glance

# COMMAND ----------

tiles = "".join(f"""
  <div style="flex:1;min-width:220px;border-radius:14px;padding:18px 20px;background:#ffffff;
              border:1px solid #e6e6e6;border-top:6px solid {COLOR[name]};">
    <div style="font-size:15px;font-weight:600;color:#191919;">{html.escape(name)}</div>
    <div style="font-size:12px;color:#666;margin-bottom:12px;">{html.escape(str(row.street))}</div>
    <div style="font-size:34px;font-weight:700;color:#191919;line-height:1;">{row.reachable:,.0f}</div>
    <div style="font-size:12px;color:#666;margin-bottom:10px;">reachable passes per day</div>
    <div style="font-size:13px;color:#191919;">{row.passing:,.0f} vehicles pass ·
         <b>{row.share:.1%}</b> can turn in</div>
  </div>""" for name, row in summary.iterrows())
displayHTML(f"""<div style="display:flex;gap:16px;flex-wrap:wrap;font-family:{FONT['family']};
                padding:4px;">{tiles}</div>""")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Every kerb in the city, and where the sites stand
# MAGIC
# MAGIC The same model runs for a hypothetical site on the kerb of **every** road direction in
# MAGIC the study area: its own traffic on the kerb side, plus, on a two-way road, the opposite
# MAGIC direction across traffic. Each hexagon rises with the best kerb inside it. The columns
# MAGIC are the three sites. Drag to rotate, scroll to zoom, hover for numbers.

# COMMAND ----------

turn = TURN_BASE + TURN_SLOPE * directions.frc / 7
directions["kerb_potential"] = np.where(
    directions.two_way,
    directions.aadt * TWO_WAY_SHARE * turn * (1 + ACROSS_WEIGHT),
    directions.aadt * turn)
hexes = (directions.groupby("h3_r9").kerb_potential.max().rename("potential").reset_index())
# The hexagon layer needs H3 cells as text.
hexes["hex"] = [c if not c.isdigit() else h3.int_to_str(int(c)) for c in hexes.h3_r9]
top = hexes.potential.quantile(0.99)
hexes["t"] = (hexes.potential / top).clip(0, 1)
hexes["fill"] = [[int(30 + 60 * t), int(80 + 120 * t), int(140 + 115 * t), int(60 + 170 * t)]
                 for t in hexes.t]
hexes["label"] = [f"best kerb: {p:,.0f} reachable passes a day" for p in hexes.potential]

# The Orbis roads are the base map, so the map needs no tile service.
west, south = to_lonlat([-radius_km * 1000, -radius_km * 1000])[0]
east, north = to_lonlat([radius_km * 1000, radius_km * 1000])[0]
roads = collect(f"""
    SELECT class AS road_class, geometry FROM {maps}.segment
    WHERE region = '{region}' AND subtype = 'road'
      AND class IN ('motorway', 'trunk', 'primary', 'secondary', 'tertiary')
      AND bbox.xmax >= {west} AND bbox.xmin <= {east}
      AND bbox.ymax >= {south} AND bbox.ymin <= {north}
    """)
if roads.empty:
    print(f"Orbis Maps has no roads for region '{region}', so the maps are drawn without them.")
road_lines = shapely.simplify(shapely.from_wkb(roads.geometry.map(bytes).to_numpy()), 0.00003)
road_paths = pd.DataFrame({
    "path": [np.asarray(l.coords)[:, :2].round(6).tolist() for l in road_lines
             if l.geom_type == "LineString"],
    "width": [3.0 if c in ("motorway", "trunk", "primary") else 1.5
              for c, l in zip(roads.road_class, road_lines) if l.geom_type == "LineString"]})



columns = pd.DataFrame([{
    "site": s["site"], "short": s["site"].split(" · ")[0], "position": [s["lon"], s["lat"]], "reachable": summary.reachable[s["site"]],
    "fill": rgb(s["color"]), "label": f"{s['site']}: {summary.reachable[s['site']]:,.0f} a day"}
    for s in sites])
# The tallest site column rises to a third of the study radius; hexagons stay below it.
height = radius_km * 1000 / 3 / columns.reachable.max()
hexes["elevation"] = hexes.potential.clip(upper=top)

# Plain records, which pydeck serialises under every pandas version.
deck = pdk.Deck(
    layers=[
        pdk.Layer("PathLayer", road_paths.to_dict("records"), get_path="path", get_width="width",
                  width_units="pixels", get_color=[150, 160, 175, 90]),
        pdk.Layer("H3HexagonLayer", hexes.drop(columns="h3_r9").to_dict("records"), get_hexagon="hex", get_fill_color="fill",
                  extruded=True, get_elevation="elevation", elevation_scale=height * 0.5,
                  coverage=0.85, pickable=True, opacity=0.9),
        pdk.Layer("ColumnLayer", columns.to_dict("records"), get_position="position", get_elevation="reachable",
                  elevation_scale=height, radius=90, get_fill_color="fill", pickable=True),
        pdk.Layer("TextLayer", columns.assign(top=[[*p, h * height + 200] for p, h in
                                                   zip(columns.position, columns.reachable)]).to_dict("records"),
                  get_position="top", get_text="short", get_color=[255, 255, 255],
                  get_size=15, get_alignment_baseline="'bottom'"),
    ],
    initial_view_state=pdk.ViewState(latitude=centre_lat, longitude=centre_lon,
                                     zoom=11.2, pitch=55, bearing=-20),
    map_provider=None,
    map_style=None,
    tooltip={"text": "{label}"},
)
page = deck.to_html(as_string=True, notebook_display=False)
page = page.replace("<head>", "<head><style>html,body{margin:0;background:#0d1117;}</style>", 1)
displayHTML(page)

# COMMAND ----------

# MAGIC %md
# MAGIC How rare is each site? The distribution of the kerb potential over every road direction
# MAGIC in the study area, on a log scale, with the three sites marked.

# COMMAND ----------

values = directions.kerb_potential[directions.kerb_potential > 0]
fig = go.Figure(go.Histogram(x=np.log10(values), nbinsx=70, marker_color="#c9d3df",
                             marker_line=dict(color="#ffffff", width=1), hoverinfo="skip"))
for s in sites:
    v = summary.reachable[s["site"]]
    pct = (values < v).mean()
    fig.add_vline(x=np.log10(v), line=dict(color=s["color"], width=3))
    fig.add_annotation(x=np.log10(v), y=1, yref="paper", yanchor="bottom", showarrow=False,
                       text=f"<b>{s['site'].split(' · ')[0]}</b><br>top {1 - pct:.1%}",
                       font=dict(color="#191919", size=12))
ticks = [1, 3, 10, 30, 100, 300, 1000, 3000, 10000]
fig.update_layout(**LAYOUT, height=380, showlegend=False, bargap=0,
                  title="Reachable passes per day of every kerb in the study area",
                  xaxis=dict(title="Reachable passes per day (log scale)",
                             tickvals=np.log10(ticks), ticktext=[f"{t:,}" for t in ticks]),
                  yaxis=dict(title="Road directions", gridcolor="#eeeeee"))
fig.show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Where the passing traffic goes
# MAGIC
# MAGIC Follow the vehicles that pass each site from left to right: which side of the road they
# MAGIC are on, and how many of them become reachable passes. The width of each band is
# MAGIC vehicles per day.

# COMMAND ----------

STAGES = list(SIDE_WEIGHTS) + ["reachable passes", "drive past"]
labels = NAMES + STAGES
index = {name: i for i, name in enumerate(labels)}
src, dst, val, col, hover = [], [], [], [], []
for _, r in front.iterrows():
    color = COLOR[r.site]
    for a, b, v in [(r.site, r.side, r.vehicles),
                    (r.side, "reachable passes", r.reachable),
                    (r.side, "drive past", r.vehicles - r.reachable)]:
        if v > 0:
            src.append(index[a]); dst.append(index[b]); val.append(v)
            col.append(rgba(color, 0.55)); hover.append(r.site)
node_colors = [COLOR[n] for n in NAMES] + ["#5b6b7f"] * len(SIDE_WEIGHTS) + ["#191919", "#d0d0d0"]
fig = go.Figure(go.Sankey(
    arrangement="snap", valueformat=",.0f", valuesuffix=" vehicles a day",
    node=dict(label=labels, color=node_colors, pad=18, thickness=16,
              line=dict(color="#ffffff", width=2)),
    link=dict(source=src, target=dst, value=val, color=col, customdata=hover,
              hovertemplate="%{customdata}<br>%{source.label} → %{target.label}"
                            "<br>%{value}<extra></extra>"),
))
fig.update_layout(**LAYOUT, height=520,
                  title="From passing traffic to reachable passes, vehicles per day")
fig.show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. When the reachable passes come
# MAGIC
# MAGIC Traffic Volumes has a traffic estimate for each of the 168 hours of an average week, so
# MAGIC reachable passes have one too. Each square is one hour, Monday at the top, on one colour
# MAGIC scale for all three sites.

# COMMAND ----------

# Each hour's share of the day's traffic. A road without an hourly profile gets a flat one.
front["profile"] = [np.asarray(p, dtype=float) / max(a, 1) if p is not None
                    else np.full(168, 1 / 24) for p, a in zip(front.aadt_by_day_hour, front.aadt)]
week = {name: np.sum([r.reachable * r.profile for _, r in front[front.site == name].iterrows()],
                     axis=0) for name in NAMES}
zmax = max(w.max() for w in week.values())
fig = make_subplots(rows=1, cols=len(NAMES), subplot_titles=NAMES, horizontal_spacing=0.04)
for i, name in enumerate(NAMES, start=1):
    fig.add_trace(go.Heatmap(
        z=week[name].reshape(7, 24), x=list(range(24)), y=DAYS, zmin=0, zmax=zmax,
        colorscale="Blues", xgap=2, ygap=2, showscale=(i == len(NAMES)),
        colorbar=dict(title="per hour", thickness=12),
        hovertemplate=f"{name}<br>%{{y}} %{{x}}:00<br>%{{z:,.1f}} reachable passes<extra></extra>"),
        row=1, col=i)
fig.update_yaxes(autorange="reversed")
fig.update_xaxes(tickvals=[0, 6, 12, 18, 23], ticktext=["00", "06", "12", "18", "23"])
fig.update_layout(**LAYOUT, height=340,
                  title="Reachable passes in each hour of an average week")
fig.show()

# COMMAND ----------

# MAGIC %md
# MAGIC The same numbers as a 24-hour clock: an average weekday and an average weekend day.
# MAGIC A forecourt with a morning peak needs staff at different hours from one with an
# MAGIC evening peak.

# COMMAND ----------

fig = make_subplots(rows=1, cols=2, specs=[[{"type": "polar"}] * 2],
                    subplot_titles=["Weekday", "Weekend"])
theta = [f"{h:02d}:00" for h in range(24)] + ["00:00"]
for name in NAMES:
    days = week[name].reshape(7, 24)
    for col, block in ((1, days[:5]), (2, days[5:])):
        r = block.mean(axis=0)
        fig.add_trace(go.Scatterpolar(
            r=np.r_[r, r[0]], theta=theta, name=name, legendgroup=name, showlegend=(col == 1),
            mode="lines", line=dict(color=COLOR[name], width=2.5), fill="toself",
            fillcolor=rgba(COLOR[name], 0.13),
            hovertemplate=f"{name}<br>%{{theta}}: %{{r:,.1f}} per hour<extra></extra>"),
            row=1, col=col)
polar = dict(angularaxis=dict(direction="clockwise", rotation=90, tickvals=theta[0:24:3],
                              gridcolor="#eeeeee"),
             radialaxis=dict(range=[0, zmax], gridcolor="#eeeeee", tickfont=dict(size=10)))
fig.update_annotations(yshift=28)  # lift the panel titles clear of the 00:00 label
fig.update_layout(**{**LAYOUT, "margin": dict(l=40, r=40, t=110, b=40)}, height=500,
                  polar=polar, polar2=polar,
                  legend=dict(orientation="h", y=-0.08, x=0.5, xanchor="center"),
                  title="Reachable passes per hour, around the clock")
fig.show()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Can drivers slow down to turn in?
# MAGIC
# MAGIC Turning in is easier when traffic is not fast. Traffic Stats measures the spread of
# MAGIC speeds on each road for every hour. The band is the middle 80% of vehicles on the kerb
# MAGIC side of each site, the line is the median, in local time over the dates of the widgets.

# COMMAND ----------

kerb_ids = front[front.side == KERB].set_index("dseg_id").site
speeds = collect(f"""
    SELECT h.dseg_id,
           hour(from_utc_timestamp(timestampadd(HOUR, h.hour_utc, timestamp(h.observation_date)),
                                   s.time_zone)) AS hour,
           element_at(h.speed_percentiles_kph, 2)  AS p10,
           element_at(h.speed_percentiles_kph, 10) AS p50,
           element_at(h.speed_percentiles_kph, 18) AS p90
    FROM {stats}.hourly_stats h JOIN {stats}.segments s USING (dseg_id)
    WHERE s.region = '{region}' AND h.speed_percentiles_kph IS NOT NULL
      AND h.dseg_id IN ({", ".join(f"'{d}'" for d in kerb_ids.index) or "NULL"})
      AND h.observation_date BETWEEN DATE '{first_date}' AND DATE '{last_date}'
    """)
if speeds.empty:
    print("Traffic Stats has no speeds for the kerb side of these sites on these dates.")
else:
    speeds["site"] = speeds.dseg_id.astype(str).map(kerb_ids.rename(index=str))
    by_hour = speeds.groupby(["site", "hour"])[["p10", "p50", "p90"]].median().reset_index()
    fig = make_subplots(rows=1, cols=len(NAMES), subplot_titles=NAMES, shared_yaxes=True,
                        horizontal_spacing=0.04)
    for i, name in enumerate(NAMES, start=1):
        h = by_hour[by_hour.site == name]
        if h.empty:
            fig.add_annotation(text="no speeds measured", showarrow=False, row=1, col=i,
                               x=11.5, y=50, font=dict(color="#666666"))
            continue
        fig.add_trace(go.Scatter(x=np.r_[h.hour, h.hour[::-1]], y=np.r_[h.p90, h.p10[::-1]],
                                 fill="toself", fillcolor=rgba(COLOR[name], 0.2), line=dict(width=0),
                                 hoverinfo="skip", showlegend=False), row=1, col=i)
        fig.add_trace(go.Scatter(x=h.hour, y=h.p50, mode="lines", line=dict(color=COLOR[name],
                                 width=2.5), showlegend=False, customdata=h[["p10", "p90"]],
                                 hovertemplate="%{x}:00<br>median %{y:.0f} km/h<br>"
                                               "80% between %{customdata[0]:.0f} and "
                                               "%{customdata[1]:.0f} km/h<extra></extra>"),
                      row=1, col=i)
    fig.update_xaxes(tickvals=[0, 6, 12, 18, 23], title_text="Hour of day")
    fig.update_yaxes(title_text="Speed (km/h)", row=1, col=1, rangemode="tozero")
    fig.update_layout(**LAYOUT, height=360,
                      title="Speed of the traffic on the kerb side, by hour of day")
    fig.show()

# COMMAND ----------

# MAGIC %md
# MAGIC ### The sites up close
# MAGIC
# MAGIC Each passing direction, drawn with its direction of travel. A solid line can pull in
# MAGIC from the kerb, a dashed line has to turn across traffic, and a grey line passes by out
# MAGIC of reach.

# COMMAND ----------

VIEW_M = 180
fig = make_subplots(rows=1, cols=len(NAMES), subplot_titles=NAMES, horizontal_spacing=0.03)
for i, s in enumerate(sites, start=1):
    box = shapely.box(*(s["xy"] - VIEW_M), *(s["xy"] + VIEW_M))
    local = directions[shapely.intersects(directions.line.to_numpy(), box)]
    for line in shapely.intersection(local.line.to_numpy(), box):
        for part in shapely.get_parts(line):
            xy = np.asarray(part.coords) - s["xy"]
            fig.add_trace(go.Scatter(x=xy[:, 0], y=xy[:, 1], mode="lines", hoverinfo="skip",
                                     line=dict(color="#dddddd", width=4), showlegend=False),
                          row=1, col=i)
    for _, r in front[front.site == s["site"]].iterrows():
        part = shapely.intersection(r.line, box)
        if part.is_empty:
            continue
        part = max(shapely.get_parts(part), key=lambda g: g.length)
        if r.two_way:
            # The two directions of a two-way road share one line; draw each on its own side.
            part = shapely.offset_curve(part, 5 if DRIVE_ON_LEFT else -5)
        xy = np.asarray(part.coords) - s["xy"]
        reachable = r.side_weight > 0
        style = dict(color=s["color"] if reachable else GREY, width=6,
                     dash="solid" if r.side_weight == 1 else "dash")
        fig.add_trace(go.Scatter(
            x=xy[:, 0], y=xy[:, 1], mode="lines", line=style, showlegend=False,
            hovertemplate=f"{html.escape(str(r.street_name))}<br>{r.side}<br>"
                          f"{r.vehicles:,.0f} vehicles a day<br>"
                          f"{r.reachable:,.0f} reachable passes<extra></extra>"),
            row=1, col=i)
        a, b = xy[len(xy) // 2 - 1], xy[len(xy) // 2]
        axis = "" if i == 1 else str(i)
        fig.add_annotation(x=b[0], y=b[1], ax=a[0], ay=a[1], xref=f"x{axis}", yref=f"y{axis}",
                           axref=f"x{axis}", ayref=f"y{axis}", showarrow=True, arrowhead=3,
                           arrowsize=1.6, arrowwidth=2,
                           arrowcolor=s["color"] if reachable else GREY, text="")
    fig.add_trace(go.Scatter(x=[0], y=[0], mode="markers", showlegend=False,
                             marker=dict(symbol="star", size=20, color=s["color"],
                                         line=dict(color="#ffffff", width=2)),
                             hovertemplate=f"{s['site']}<extra></extra>"), row=1, col=i)
    axis = "" if i == 1 else str(i)
    fig.update_xaxes(range=[-VIEW_M, VIEW_M], visible=False, row=1, col=i)
    fig.update_yaxes(range=[-VIEW_M, VIEW_M], visible=False, scaleanchor=f"x{axis}",
                     row=1, col=i)
fig.update_layout(**LAYOUT, height=420, plot_bgcolor="#fafafa",
                  title=f"The roads passing each site, {2 * VIEW_M} m across")
fig.show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 8. How sure is the ranking?
# MAGIC
# MAGIC The model has four weights that nobody fitted: the direction split, the across-traffic
# MAGIC weight and the two turn-in parameters. A Monte Carlo run draws 10,000 plausible sets of
# MAGIC them and recomputes every site each time. The spread of each violin is how much the
# MAGIC number depends on the weights. The probability of ranking first is how much the
# MAGIC **order** does, which is the question a site analyst actually has.

# COMMAND ----------

DRAWS = 10_000
rng = np.random.default_rng(7)
split = rng.uniform(0.4, 0.6, DRAWS)          # two-way direction split
across = rng.uniform(0.1, 0.5, DRAWS)         # across-traffic weight
base = rng.uniform(0.03, 0.07, DRAWS)         # turn-in rate on a motorway
slope = rng.uniform(0.0, 0.10, DRAWS)         # extra turn-in rate on a local road

draws = {}
for name in NAMES:
    f = front[front.site == name]
    share = np.where(f.two_way.to_numpy()[:, None], split, 1.0)
    weight = np.select([f.side.to_numpy()[:, None] == "far side, across traffic",
                        f.side_weight.to_numpy()[:, None] == 0], [across, 0.0], 1.0)
    rate = base + slope * f.frc.to_numpy()[:, None] / 7
    draws[name] = (f.aadt.to_numpy()[:, None] * share * weight * rate).sum(axis=0)
matrix = np.vstack([draws[n] for n in NAMES])
first = pd.Series(np.bincount(matrix.argmax(axis=0), minlength=len(NAMES)) / DRAWS, index=NAMES)

fig = go.Figure()
for name in NAMES:
    fig.add_trace(go.Violin(
        y=[name] * DRAWS, x=draws[name], orientation="h", name=name, line_color=COLOR[name],
        fillcolor=rgba(COLOR[name], 0.33), meanline_visible=True, points=False, spanmode="hard",
        hoverinfo="skip"))
    fig.add_annotation(x=draws[name].max(), y=name, xanchor="left", showarrow=False,
                       text=f"  ranks first in <b>{first[name]:.0%}</b> of draws",
                       font=dict(size=12, color="#191919"))
fig.update_layout(**{**LAYOUT, "margin": dict(l=40, r=220, t=70, b=50)}, height=380,
                  showlegend=False,
                  title="Reachable passes per day over 10,000 draws of the model weights",
                  xaxis=dict(title="Reachable passes per day", gridcolor="#eeeeee"),
                  yaxis=dict(autorange="reversed"))
fig.show()

display(summary.assign(
    p10=[np.percentile(draws[n], 10) for n in NAMES],
    p90=[np.percentile(draws[n], 90) for n in NAMES],
    ranks_first=first.to_numpy()).round(3))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Where to take it next
# MAGIC
# MAGIC - **Rank your own candidates.** Put them in the `sites` widget as
# MAGIC   `name,lat,lon; name,lat,lon` and run the notebook again.
# MAGIC - **Change the model.** The side weights and turn-in rates are the constants at the top
# MAGIC   of section 2. With your own station sales you could fit them instead of guessing.
# MAGIC - **Use the hours.** Weight each hour of the week by the hours your customers refuel,
# MAGIC   so a site whose traffic comes at the right time ranks higher.
# MAGIC - **Add the next features.** Competitors that drivers pass first, how slow the traffic
# MAGIC   is, the share of trucks and the trend over the years all come from the same data.
# MAGIC - **Try another city.** Set `region` to `austin` or `losangeles`, where drivers keep to
# MAGIC   the right and the kerb side flips.
# MAGIC
# MAGIC Want this on whole countries, with more history, or as a ready ranking for your
# MAGIC candidate list? Talk with our tech experts at
# MAGIC [tomtom.com/talk-with-an-expert](https://www.tomtom.com/talk-with-an-expert).

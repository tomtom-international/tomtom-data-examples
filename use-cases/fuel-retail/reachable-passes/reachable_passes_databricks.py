# Databricks notebook source
# MAGIC %md
# MAGIC # Reachable passes: How much passing traffic can turn in?
# MAGIC
# MAGIC A road with 60,000 vehicles a day looks like a great place for a fuel station. But not every
# MAGIC driver on it can get to you. On a divided road, drivers heading the other way would need a
# MAGIC U-turn. On a busy two-way road, drivers on the far side have to turn across oncoming traffic.
# MAGIC A raw traffic count includes all of them.
# MAGIC
# MAGIC **Reachable passes** counts only the drivers who can turn in. It takes the vehicles passing on
# MAGIC the side of the road the site is on, adds a smaller share from the far side where a turn across
# MAGIC traffic is possible, and weights the result by how often drivers turn in on that kind of road.
# MAGIC It answers the first question in any site search: is this site worth a closer look?
# MAGIC
# MAGIC This notebook works out reachable passes for three candidate sites. It compares them with each
# MAGIC other, with every other stretch of road in the city, and hour by hour through the week. Every
# MAGIC step is a few lines of code that you can read and change.
# MAGIC
# MAGIC | Question | TomTom dataset |
# MAGIC |---|---|
# MAGIC | Which roads pass the site, in which direction and on which side? | Traffic Stats, which stores each driving direction of a road as its own segment |
# MAGIC | How many vehicles pass, in each hour of the week? | Traffic Volumes |
# MAGIC | How fast do they pass, hour by hour? | Traffic Stats hourly speeds |
# MAGIC | What do the roads look like on the map? | Orbis Maps |
# MAGIC
# MAGIC **What you need.** The three free samples on Databricks Marketplace: TomTom Traffic Stats,
# MAGIC TomTom Traffic Volumes and TomTom Orbis Maps. These are the same samples the insurance use cases
# MAGIC use. The `region` widget picks the city. Orbis Maps has no Melbourne extract, so the Melbourne
# MAGIC maps have no roads drawn under them.
# MAGIC
# MAGIC The notebook picks the three sites from the data. They are examples, not real stations. To try
# MAGIC your own, enter them in the `sites` widget.

# COMMAND ----------

# MAGIC %pip install h3==4.5.0 shapely==2.1.2 plotly==5.24.1

# COMMAND ----------

import html

import h3
import numpy as np
import pandas as pd
import plotly.graph_objects as go
import shapely
from plotly.subplots import make_subplots
from pyspark.sql.types import DecimalType


def collect(query):
    """Run a query into pandas. Spark types expressions built from literals such as `1.0` as
    DECIMAL, which pandas receives as decimal.Decimal objects that plotting cannot use."""
    frame = spark.sql(query)
    decimals = {f.name: float for f in frame.schema if isinstance(f.dataType, DecimalType)}
    return frame.toPandas().astype(decimals)


# One color per site, in a fixed order, checked for color-vision deficiency as a set of three.
SITE_COLORS = ["#257de0", "#f47230", "#00b894"]
GRAY = "#9e9e9e"
FONT = dict(family="Inter, Helvetica, Arial, sans-serif", size=13, color="#191919")
MUTED = "#666666"
# Storytelling with data: a white page, no gridlines, gray for context, color for the story.
LAYOUT = dict(template="simple_white", font=FONT, margin=dict(l=40, r=30, t=30, b=150),
              hoverlabel=dict(font_family=FONT["family"]), showlegend=False)
DAYS = ["Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"]


def rgb(hex_color, alpha=255):
    """A hex color as [r, g, b, alpha]."""
    return [int(hex_color[i:i + 2], 16) for i in (1, 3, 5)] + [alpha]


def figure_title(number, headline, subtitle=""):
    """The caption under a figure: a headline that states what it shows, written from this
    run's numbers, and a gray line that says how to read it. Figures are captioned below,
    tables above."""
    title = f"<b>Figure {number}.</b> {headline}"
    if subtitle:
        title += f"<br><span style='font-size:13px;color:{MUTED}'>{subtitle}</span>"
    return dict(text=title, x=0.01, xanchor="left", yref="container", yanchor="top")


def show(fig):
    """Show a figure with its caption in the bottom margin, under the x-axis title if there is
    one. Plotly drops caption lines that run below the figure, so the caption hangs from the
    top of the margin instead."""
    below_axis = 62 if fig.layout.xaxis.title.text and fig.layout.xaxis.visible is not False else 14
    fig.update_layout(title_y=1 - (fig.layout.height - fig.layout.margin.b + below_axis)
                      / fig.layout.height)
    fig.show()


def table_caption(number, text):
    """The caption above a table."""
    displayHTML(f'<div style="font-family:{FONT["family"]};font-size:16px;color:#191919;'
                f'margin:6px 2px;"><b>Table {number}.</b> {html.escape(text)}</div>')


def label(site):
    """'Site A · divided road' as 'Site A (divided road)', for headlines."""
    name, _, kind = site.partition(" · ")
    return f"{name} ({kind})" if kind else name


def swatch(color, label):
    return f"<span style='color:{color}'>■</span> {label}"


def rgba(hex_color, opacity):
    """A hex color with an opacity from 0 to 1, as CSS, the form Plotly takes."""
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
dbutils.widgets.text("radius_km", "5", "Study area radius around the center, km")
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

CENTERS = {"london": (51.5074, -0.1278), "austin": (30.2672, -97.7431),
           "losangeles": (34.0522, -118.2437), "melbourne": (-37.8136, 144.9631)}
if region not in CENTERS:
    raise ValueError(f"Unknown region '{region}'. Use one of {', '.join(CENTERS)}.")
center_lat, center_lon = CENTERS[region]
# Drivers keep left in the UK and Australia, so there the near side, where a driver can pull
# straight in, is to the driver's left.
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
# MAGIC ## 1. The roads and their traffic
# MAGIC
# MAGIC Traffic Stats stores each driving direction as its own segment. A two-way street is two
# MAGIC segments that run in opposite directions. Each side of a divided road is a separate segment.
# MAGIC This is what lets the notebook tell which side of the road a driver is on.
# MAGIC
# MAGIC Traffic Volumes gives the vehicles per day on each road, and how they spread over the 168 hours
# MAGIC of an average week. Both datasets use TomTom roads, so each direction picks up the traffic of
# MAGIC the road line it sits on. The notebook measures everything in meters around the center of the
# MAGIC study area.

# COMMAND ----------

# The study area as H3 cells of resolution 9 (about 0.1 km² each), the cell both datasets carry.
center_cell = h3.latlng_to_cell(center_lat, center_lon, 9)
# Neighboring cells are sqrt(3) edge lengths apart.
rings = int(radius_km * 1000 / (np.sqrt(3) * h3.average_hexagon_edge_length(9, unit="m"))) + 1
study_cells = pd.DataFrame({"cell": sorted(h3.grid_disk(center_cell, rings))})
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
    raise ValueError(f"No roads found within {radius_km} km of the center of {region}. Check "
                     f"the region and the vintage year.")

LAT0 = np.radians(center_lat)


def to_meters(lon, lat):
    """Local equirectangular meters around the study center. Good to a few centimeters over
    tens of kilometers, which is all a side-of-the-road question needs."""
    return np.c_[(np.asarray(lon) - center_lon) * 111_320 * np.cos(LAT0),
                 (np.asarray(lat) - center_lat) * 110_540]


def to_lonlat(xy):
    xy = np.atleast_2d(xy)
    return np.c_[center_lon + xy[:, 0] / (111_320 * np.cos(LAT0)), center_lat + xy[:, 1] / 110_540]


def project(wkt):
    return shapely.transform(shapely.from_wkt(wkt), lambda c: to_meters(c[:, 0], c[:, 1]))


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
      f"of the center of {region}, {directions.two_way.mean():.0%} of them on two-way roads.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. The model
# MAGIC
# MAGIC For each driving direction that passes a site, the notebook multiplies four numbers:
# MAGIC
# MAGIC 1. **Vehicles.** The daily traffic of the road from Traffic Volumes.
# MAGIC 2. **Direction split.** A two-way road carries half its traffic in each direction. A one-way
# MAGIC    road carries all of it in one.
# MAGIC 3. **Side weight.** The *near side* is the side of the road the site is on. Drivers there can
# MAGIC    pull straight in, so they count in full (weight 1). On a two-way road, drivers on the far
# MAGIC    side have to turn across oncoming traffic, so they count for 0.3. On a one-way street,
# MAGIC    drivers can turn in from either side (weight 1). On a divided road, drivers on the other
# MAGIC    side need a U-turn, so they count for nothing (weight 0).
# MAGIC 4. **Turn-in rate.** The share of those drivers who turn in. It is higher on slower, local
# MAGIC    roads: `0.05 + 0.05 × frc / 7`, where the road class `frc` runs from 0 (freeway) to 7
# MAGIC    (local street).
# MAGIC
# MAGIC **Reachable passes = vehicles × direction split × side weight × turn-in rate**, added up over
# MAGIC the directions passing the site. The result is a daily count of turn-in opportunities. It is
# MAGIC not a sales forecast. The weights are reasoned guesses, not fitted values, so section 8 tests
# MAGIC how much the ranking depends on them.

# COMMAND ----------

TWO_WAY_SHARE = 0.5      # share of a two-way road's traffic in each direction
ACROSS_WEIGHT = 0.3      # far side of a two-way road: a turn across oncoming traffic
TURN_BASE, TURN_SLOPE = 0.05, 0.05
SNAP_M = 40              # how far from the site a passing road may be
NEAR = "near side"  # the side of the road the site is on
SIDE_WEIGHTS = {NEAR: 1.0, "far side, one-way street": 1.0, "far side, across traffic": ACROSS_WEIGHT,
                "opposite roadway, needs a U-turn": 0.0}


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
    near["on_near_side"] = np.array(left) == DRIVE_ON_LEFT
    # Two directions on the same side would count one stream of traffic twice, so keep the
    # nearest direction on each side.
    near = near.sort_values("distance_m").drop_duplicates("on_near_side")
    closest = near.distance_m.min()

    def side(row):
        if row.on_near_side:
            return NEAR
        if row.two_way:
            return "far side, across traffic"
        return "far side, one-way street" if row.distance_m == closest \
            else "opposite roadway, needs a U-turn"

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
# MAGIC If the `sites` widget is empty, the notebook picks three road layouts that fuel retailers deal
# MAGIC with every day. Each is the busiest road of its kind in the study area:
# MAGIC
# MAGIC - **Site A, divided road.** A fast main road with its two directions on separate roadways.
# MAGIC - **Site B, one-way street.** An urban street with all its traffic in one direction.
# MAGIC - **Site C, two-way road.** A main road with both directions on one roadway.
# MAGIC
# MAGIC Each site sits 20 m from the road, on the near side, where a station's lot would be. Freeways,
# MAGIC ramps and roundabouts are left out, and the sites are at least 1 km apart. Table 1 lists the
# MAGIC road directions that pass each site and what each one adds.

# COMMAND ----------

OFFSET_M = 20
pickable = directions[
    directions.frc.between(1, 4) & (directions.length_m >= 80) & directions.street_name.notna()
    & ~directions.form_of_way.fillna("").str.lower().str.contains("slip|roundabout|ramp")
].copy()
speed_limit = pickable.speed_limit_kph.fillna(0)
ARCHETYPES = [
    ("Site A · divided road", ~pickable.two_way & (pickable.frc <= 2) & (speed_limit >= 60)),
    ("Site B · one-way street", ~pickable.two_way & (pickable.frc >= 3) & (speed_limit <= 50)),
    ("Site C · two-way road", pickable.two_way & pickable.frc.between(2, 3)),
]


def roadside_point(line, bearing_deg):
    """A point OFFSET_M from the middle of a direction's line, on its near side."""
    at = line.length / 2
    p, d = line.interpolate(at), travel_direction(line, at, bearing_deg)
    normal = np.array([-d[1], d[0]]) * (1 if DRIVE_ON_LEFT else -1)
    return np.array([p.x, p.y]) + OFFSET_M * normal


sites = []
if own_sites:
    for part in own_sites.split(";"):
        name, lat, lon = [x.strip() for x in part.split(",")]
        sites.append({"site": name, "xy": to_meters([float(lon)], [float(lat)])[0]})
else:
    for name, mask in ARCHETYPES:
        for _, row in pickable[mask].sort_values("aadt", ascending=False).iterrows():
            xy = roadside_point(row.line, row.bearing_deg)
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
table_caption(1, "The road directions passing each site, and the reachable passes each one adds")
display(front[["site", "street_name", "side", "two_way", "frc", "aadt", "vehicles",
               "side_weight", "turn_rate", "reachable", "distance_m"]]
        .rename(columns={"site": "Site", "street_name": "Road", "side": "Side of the road",
                         "two_way": "Two-way road", "frc": "Road class (frc)",
                         "aadt": "Vehicles a day on the road", "vehicles": "Vehicles a day in this direction",
                         "side_weight": "Side weight", "turn_rate": "Turn-in rate",
                         "reachable": "Reachable passes a day", "distance_m": "Distance to site (m)"})
        .round(3))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. The sites at a glance
# MAGIC
# MAGIC Figure 1 puts the three sites side by side. The big number is the reachable passes per day.
# MAGIC The line under it compares that with all the vehicles that pass the site.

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
best, busiest = summary.reachable.idxmax(), summary.passing.idxmax()
headline = (f"{label(best)} gets the most reachable passes: {summary.reachable[best]:,.0f} a day"
            if best == busiest else
            f"{label(busiest)} has the most traffic, but {label(best)} gets the most reachable passes")
displayHTML(f"""<div style="display:flex;gap:16px;flex-wrap:wrap;font-family:{FONT['family']};
                padding:4px;">{tiles}</div>
<div style="font-family:{FONT['family']};font-size:16px;color:#191919;margin:12px 4px 4px;">
  <b>Figure 1.</b> {html.escape(headline)}<br>
  <span style="font-size:13px;color:{MUTED}">Reachable passes per day for each site, and the
  share of its passing traffic they make up.</span></div>""")


# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Why most passing traffic never turns in
# MAGIC
# MAGIC A busy road is not the same as a good site. Figure 2 takes 100 vehicles that pass each site and
# MAGIC shows what happens to them. Most drive past: some could have turned in easily, some would have
# MAGIC to turn across oncoming traffic and some would need a U-turn. Only the colored squares become
# MAGIC reachable passes. Hover over a square to see its group.

# COMMAND ----------

# Where the passing traffic of each site goes, as a share of all the vehicles that pass it.
GROUPS = [("turn in", None),
          ("could turn in easily, but drive past", "#d5d9df"),
          ("would have to turn across traffic", "#a3abb6"),
          ("would need a U-turn", "#5f6b7a")]


def per_hundred(f):
    """Split the site's passing vehicles into the four groups, as whole squares out of 100."""
    easy = f.side_weight == 1
    across = f.side == "far side, across traffic"
    counts = np.array([
        f.reachable.sum(),
        (f.vehicles - f.reachable)[easy].sum(),
        (f.vehicles - f.reachable)[across].sum(),
        f.vehicles[f.side_weight == 0].sum()])
    raw = 100 * counts / counts.sum()
    squares = np.floor(raw).astype(int)
    # Largest remainder, so the squares add up to 100. A site with any reachable passes keeps
    # at least one colored square.
    for k in np.argsort(raw - squares)[::-1][:100 - squares.sum()]:
        squares[k] += 1
    if counts[0] > 0 and squares[0] == 0:
        squares[0], squares[np.argmax(squares)] = 1, squares[np.argmax(squares)] - 1
    return squares, raw


fig = make_subplots(rows=1, cols=len(NAMES), horizontal_spacing=0.06,
                    subplot_titles=[f"<b>{n}</b><br><span style='color:{MUTED}'>"
                                    f"{summary.passing[n]:,.0f} vehicles pass a day</span>"
                                    for n in NAMES])
share = {}
for i, name in enumerate(NAMES, start=1):
    squares, raw = per_hundred(front[front.site == name])
    share[name] = raw[0]
    colors = sum(([COLOR[name] if c is None else c] * k
                  for (_, c), k in zip(GROUPS, squares)), [])
    groups = sum(([g] * k for (g, _), k in zip(GROUPS, squares)), [])
    cell = np.arange(100)
    fig.add_trace(go.Scatter(
        x=cell % 10, y=cell // 10, mode="markers", customdata=groups,
        marker=dict(symbol="square", size=17, color=colors, line=dict(color="#ffffff", width=1)),
        hovertemplate="%{customdata}<extra></extra>"), row=1, col=i)
    fig.add_annotation(x=4.5, y=-1.6, row=1, col=i, showarrow=False, font=dict(size=14),
                       text=f"<b>{raw[0]:.1f}</b> of every 100 turn in")
    fig.update_xaxes(visible=False, range=[-0.7, 9.7], row=1, col=i)
    fig.update_yaxes(visible=False, range=[-2.4, 9.7], scaleanchor=f"x{'' if i == 1 else i}",
                     row=1, col=i)
top, low = max(share, key=share.get), min(share, key=share.get)
key = " · ".join([swatch("#257de0", "turn in (site color)")]
                 + [swatch(c, g) for g, c in GROUPS[1:]])
fig.update_layout(**{**LAYOUT, "margin": dict(l=20, r=20, t=80, b=150)}, height=480,
                  title=figure_title(
                      2, f"{top.split(' · ')[0]} turns {share[top]:.1f} of every 100 passing "
                         f"vehicles into reachable passes, {low.split(' · ')[0]} only "
                         f"{share[low]:.1f}",
                      f"Each square is one of every 100 vehicles that pass the site.<br>{key}"))
show(fig)

# COMMAND ----------

# MAGIC %md
# MAGIC Figure 3 shows why the sites differ. It zooms in on each one: the star is the site and each line
# MAGIC is one driving direction, with an arrow for the direction of travel. Traffic on a solid colored
# MAGIC line can pull straight in. Traffic on a dashed colored line has to turn across oncoming traffic.
# MAGIC Traffic on a gray line would need a U-turn. Hover over a line to see its numbers.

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
        style = dict(color=s["color"] if reachable else GRAY, width=6,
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
                           arrowcolor=s["color"] if reachable else GRAY, text="")
    fig.add_trace(go.Scatter(x=[0], y=[0], mode="markers", showlegend=False,
                             marker=dict(symbol="star", size=20, color=s["color"],
                                         line=dict(color="#ffffff", width=2)),
                             hovertemplate=f"{s['site']}<extra></extra>"), row=1, col=i)
    axis = "" if i == 1 else str(i)
    fig.update_xaxes(range=[-VIEW_M, VIEW_M], visible=False, row=1, col=i)
    fig.update_yaxes(range=[-VIEW_M, VIEW_M], visible=False, scaleanchor=f"x{axis}",
                     row=1, col=i)
fig.update_layout(**{**LAYOUT, "margin": dict(l=20, r=20, t=60, b=120)}, height=480,
                  plot_bgcolor="#fafafa",
                  title=figure_title(
                      3, "The road layout decides who can turn in",
                      f"The roads passing each site, {2 * VIEW_M} m across. ★ the site · solid: "
                      "can pull straight in · dashed: has to turn across traffic · gray: needs a "
                      "U-turn"))
show(fig)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. How the sites compare with the rest of the city
# MAGIC
# MAGIC To judge a site you also need to know what else is out there. The notebook runs the same model
# MAGIC for a station beside every road direction in the study area: the drivers on that direction,
# MAGIC plus, on a two-way road, the drivers going the other way who could turn across.
# MAGIC
# MAGIC Figure 4 maps the result. The study area is cut into hexagons of about 0.1 km², and each
# MAGIC hexagon takes the color of the best spot for a station inside it. To keep the map readable,
# MAGIC only the top fifth of hexagons are colored: the darker the purple, the more reachable passes.
# MAGIC The gray lines are the main roads and the stars are the three candidate sites. Hover over a
# MAGIC hexagon to see its number.

# COMMAND ----------

turn = TURN_BASE + TURN_SLOPE * directions.frc / 7
directions["roadside_potential"] = np.where(
    directions.two_way,
    directions.aadt * TWO_WAY_SHARE * turn * (1 + ACROSS_WEIGHT),
    directions.aadt * turn)

# The best spot in each H3 hexagon. The map colors only the top fifth, so the story stays clear.
hexes = directions.groupby("h3_r9").roadside_potential.max().rename("potential").reset_index()
hexes["hex"] = [c if not c.isdigit() else h3.int_to_str(int(c)) for c in hexes.h3_r9]
hexes = hexes[hexes.potential >= hexes.potential.quantile(0.8)].copy()
BANDS = ["#dcd3f0", "#b3a2e0", "#8a72d0", "#5f45b4", "#3b2384"]  # one hue, light to dark
edges = np.quantile(hexes.potential, np.linspace(0, 1, len(BANDS) + 1))
hexes["band"] = np.clip(np.searchsorted(edges, hexes.potential, side="right") - 1, 0, len(BANDS) - 1)

# Main roads from Orbis Maps, drawn thin and gray as context.
west, south = to_lonlat([-radius_km * 1000, -radius_km * 1000])[0]
east, north = to_lonlat([radius_km * 1000, radius_km * 1000])[0]
roads = collect(f"""
    SELECT geometry FROM {maps}.segment
    WHERE region = '{region}' AND subtype = 'road'
      AND class IN ('motorway', 'trunk', 'primary', 'secondary')
      AND bbox.xmax >= {west} AND bbox.xmin <= {east}
      AND bbox.ymax >= {south} AND bbox.ymin <= {north}
    """)
if roads.empty:
    print(f"Orbis Maps has no roads for region '{region}', so the map is drawn without them.")


def with_gaps(parts):
    """Many lines or rings as one x, y pair with None between them: one trace, fast to draw."""
    xs, ys = [], []
    for xy in parts:
        xs += list(xy[:, 0]) + [None]
        ys += list(xy[:, 1]) + [None]
    return xs, ys


road_lines = shapely.simplify(project(shapely.to_wkt(shapely.from_wkb(
    roads.geometry.map(bytes).to_numpy()))), 5) if len(roads) else []
fig = go.Figure()
rx, ry = with_gaps(np.asarray(part.coords) for line in road_lines
                   for part in shapely.get_parts(line))
fig.add_trace(go.Scatter(x=rx, y=ry, mode="lines", line=dict(color="#cfd3d8", width=1),
                         hoverinfo="skip"))
for band, color in enumerate(BANDS):
    cells = hexes[hexes.band == band]
    rings = (to_meters(*np.array(h3.cell_to_boundary(c))[:, ::-1].T) for c in cells.hex)
    hx, hy = with_gaps(np.vstack([r, r[:1]]) for r in rings)
    fig.add_trace(go.Scatter(x=hx, y=hy, mode="lines", fill="toself", fillcolor=color,
                             line=dict(color="#ffffff", width=0.5), hoverinfo="skip"))
centers = to_meters(*np.array([h3.cell_to_latlng(c) for c in hexes.hex])[:, ::-1].T)
fig.add_trace(go.Scatter(x=centers[:, 0], y=centers[:, 1], mode="markers",
                         marker=dict(size=8, opacity=0), customdata=hexes.potential,
                         hovertemplate="best spot: %{customdata:,.0f} reachable passes a day"
                                       "<extra></extra>"))
for s in sites:
    fig.add_trace(go.Scatter(
        x=[s["xy"][0]], y=[s["xy"][1]], mode="markers",
        marker=dict(symbol="star", size=22, color=s["color"], line=dict(color="#ffffff", width=2)),
        hovertemplate=f"{s['site']}<br>{summary.reachable[s['site']]:,.0f} reachable passes a day"
                      "<extra></extra>"))
    fig.add_annotation(x=s["xy"][0], y=s["xy"][1], ax=30, ay=-30, arrowhead=0,
                       arrowcolor=s["color"], font=dict(size=13),
                       text=f"<b>{s['site'].split(' · ')[0]}</b>")

# How concentrated is the opportunity? The share of all reachable passes on the top 10% of roads.
pot = directions.roadside_potential.sort_values(ascending=False)
top_share = pot.head(max(len(pot) // 10, 1)).sum() / pot.sum()
key = " ".join(f"<span style='color:{c}'>■</span>" for c in BANDS)
r = radius_km * 1000
fig.update_xaxes(visible=False, range=[-r, r])
fig.update_yaxes(visible=False, range=[-r, r], scaleanchor="x")
fig.update_layout(**{**LAYOUT, "margin": dict(l=10, r=10, t=10, b=120)}, height=760,
                  plot_bgcolor="#ffffff",
                  title=figure_title(
                      4, f"The best spots cluster along a few main roads: the top 10% of roads "
                         f"hold {top_share:.0%} of the reachable passes in the study area",
                      f"Hexagons of about 0.1 km², colored by the best spot for a station inside "
                      f"them. Only the top fifth is colored, from {key} fewer to more reachable "
                      f"passes. Gray lines: main roads. Stars: the three candidate sites."))
show(fig)

# COMMAND ----------

# MAGIC %md
# MAGIC Figure 5 turns the map into a ranking. Every stretch of road in the study area sits on the line,
# MAGIC from the most reachable passes on the left to the fewest on the right. Each site is marked at
# MAGIC its own rank. The vertical axis uses a log scale, because a few main roads carry far more than
# MAGIC the many quiet side streets.

# COMMAND ----------

ranked = (directions[directions.roadside_potential > 0]
          .sort_values("roadside_potential", ascending=False).reset_index(drop=True))
ranked["rank_pct"] = 100 * (np.arange(len(ranked)) + 0.5) / len(ranked)
# Thin the line to about 2,000 points; it looks the same and the page stays light.
line = ranked.iloc[np.unique(np.linspace(0, len(ranked) - 1, 2000).astype(int))]
fig = go.Figure(go.Scatter(
    x=line.rank_pct, y=line.roadside_potential, mode="lines",
    line=dict(color="#b8bfc8", width=2),
    customdata=line.street_name.fillna("unnamed road"), name="Every stretch of road",
    hovertemplate="%{customdata}<br>%{y:,.0f} reachable passes a day<br>"
                  "top %{x:.1f}% of the study area<extra></extra>"))
beats = {}
for s in sites:
    v = summary.reachable[s["site"]]
    beats[s["site"]] = (ranked.roadside_potential < v).mean()
    x = 100 * (1 - beats[s["site"]])
    fig.add_trace(go.Scatter(
        x=[x], y=[v], mode="markers", name=s["site"],
        marker=dict(size=14, color=s["color"], line=dict(color="#ffffff", width=2)),
        hovertemplate=f"{s['site']}<br>{v:,.0f} reachable passes a day<br>"
                      f"more than {beats[s['site']]:.0%} of road stretches<extra></extra>"))
    fig.add_annotation(x=x, y=np.log10(v), showarrow=True, arrowhead=0, ax=60, ay=-28,
                       arrowcolor=s["color"], font=dict(size=12),
                       text=f"<b>{s['site'].split(' · ')[0]}</b> · top {x:.1f}%")
top_site = max(beats, key=beats.get)
quiet = ranked.iloc[int(0.85 * (len(ranked) - 1))]
fig.add_annotation(x=quiet.rank_pct, y=np.log10(quiet.roadside_potential), ax=-10, ay=-60,
                   arrowhead=0, arrowcolor=MUTED, font=dict(size=12, color=MUTED),
                   text="most stretches are quiet side streets")
fig.update_layout(**LAYOUT, height=480,
                  title=figure_title(
                      5, f"{label(top_site)} beats {beats[top_site]:.0%} of the {len(ranked):,} stretches "
                         "of road in the study area",
                      "Every stretch of road, ranked by the reachable passes a station beside it "
                      "would get"),
                  xaxis=dict(title="Stretches of road, from the most reachable passes to the "
                                   "fewest", range=[0, 100], ticksuffix="%"),
                  yaxis=dict(title="Reachable passes per day (log scale)", type="log",
                             tickvals=[10, 30, 100, 300, 1000, 3000, 10000],
                             ticktext=["10", "30", "100", "300", "1,000", "3,000", "10,000"]))
show(fig)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. When the reachable passes come
# MAGIC
# MAGIC Traffic Volumes estimates the traffic for each of the 168 hours of an average week, so the
# MAGIC notebook can split reachable passes by hour too. Figure 6 shows an average weekday. A site
# MAGIC with a strong morning peak needs staff and stock at different times from one with an evening
# MAGIC peak.

# COMMAND ----------

# Each hour's share of the day's traffic. A road without an hourly profile gets a flat one.
front["profile"] = [np.asarray(p, dtype=float) / max(a, 1) if p is not None
                    else np.full(168, 1 / 24) for p, a in zip(front.aadt_by_day_hour, front.aadt)]
week = {name: np.sum([r.reachable * r.profile for _, r in front[front.site == name].iterrows()],
                     axis=0) for name in NAMES}
weekday = {n: w.reshape(7, 24)[:5].mean(axis=0) for n, w in week.items()}
weekend = {n: w.reshape(7, 24)[5:].mean(axis=0) for n, w in week.items()}
star = max(weekday, key=lambda n: weekday[n].max())
peak = int(np.argmax(weekday[star]))

fig = go.Figure()
for name in NAMES:
    y = weekday[name]
    fig.add_trace(go.Scatter(
        x=list(range(24)), y=y, mode="lines", line=dict(color=COLOR[name], width=3),
        hovertemplate=f"{name}<br>%{{x}}:00 · %{{y:,.0f}} reachable passes<extra></extra>"))
    fig.add_annotation(x=23.3, y=y[23], xanchor="left", showarrow=False,
                       text=f"<b>{name.split(' · ')[0]}</b>", font=dict(color=COLOR[name]))
fig.add_trace(go.Scatter(x=[peak], y=[weekday[star][peak]], mode="markers",
                         marker=dict(size=11, color=COLOR[star], line=dict(color="#fff", width=2)),
                         hoverinfo="skip"))
fig.add_annotation(x=peak, y=weekday[star][peak], ax=0, ay=-34, arrowhead=0,
                   text=f"{weekday[star][peak]:,.0f} an hour at {peak:02d}:00")
ratio = sum(weekend[n].sum() for n in NAMES) / sum(weekday[n].sum() for n in NAMES)
fig.update_layout(**{**LAYOUT, "margin": dict(l=50, r=80, t=30, b=170)}, height=470,
                  title=figure_title(
                      6, f"{label(star)} peaks at {peak:02d}:00 on weekdays",
                      "Reachable passes per hour on an average weekday. A weekend day brings "
                      f"{ratio:.0%} of a weekday's reachable passes."),
                  xaxis=dict(title="Hour of day, local time", tickvals=[0, 6, 9, 12, 15, 18, 21],
                             ticktext=["00:00", "06:00", "09:00", "12:00", "15:00", "18:00",
                                       "21:00"], range=[-0.5, 25.5]),
                  yaxis=dict(title="Reachable passes per hour", rangemode="tozero"))
show(fig)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 8. How sure is the ranking?
# MAGIC
# MAGIC The model uses four weights that nobody has fitted: the direction split, the weight for
# MAGIC turning across traffic and the two turn-in parameters. The notebook draws 10,000 plausible sets
# MAGIC of these weights and works out every site again with each set.
# MAGIC
# MAGIC Figure 7 shows each site's result with the default weights, and the range it falls in for 80%
# MAGIC of the draws. The label says how often each site comes out first. That is the number a site
# MAGIC analyst cares about: how often the order holds, whatever the exact weights. Table 2 gives
# MAGIC the same numbers for each site.

# COMMAND ----------

DRAWS = 10_000
rng = np.random.default_rng(7)
split = rng.uniform(0.4, 0.6, DRAWS)          # two-way direction split
across = rng.uniform(0.1, 0.5, DRAWS)         # across-traffic weight
base = rng.uniform(0.03, 0.07, DRAWS)         # turn-in rate on a freeway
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

leader = first.idxmax()
fig = go.Figure()
for name in NAMES:
    lo, hi = np.percentile(draws[name], [10, 90])
    v = summary.reachable[name]
    fig.add_trace(go.Scatter(x=[lo, hi], y=[name, name], mode="lines", hoverinfo="skip",
                             line=dict(color=rgba(COLOR[name], 0.45), width=12)))
    fig.add_trace(go.Scatter(
        x=[v], y=[name], mode="markers",
        marker=dict(size=14, color=COLOR[name], line=dict(color="#ffffff", width=2)),
        hovertemplate=f"{name}<br>{v:,.0f} with the default weights<br>"
                      f"{lo:,.0f} to {hi:,.0f} in 80% of draws<extra></extra>"))
    fig.add_annotation(x=hi, y=name, xanchor="left", showarrow=False, font=dict(size=13),
                       text=f"   first in <b>{first[name]:.0%}</b> of draws")
fig.update_layout(**{**LAYOUT, "margin": dict(l=40, r=200, t=30, b=160)}, height=400,
                  title=figure_title(
                      7, f"{label(leader)} comes out first in {first[leader]:.0%} of 10,000 model "
                         "variations",
                      "Dot: reachable passes per day with the default weights. Bar: the range "
                      "that covers 80% of the draws."),
                  xaxis=dict(title="Reachable passes per day", rangemode="tozero"),
                  yaxis=dict(autorange="reversed"))
show(fig)

table_caption(2, "Reachable passes per site with the default weights and over 10,000 draws")
display(pd.DataFrame({
    "Road": summary.street,
    "Vehicles passing a day": summary.passing.round(0),
    "Reachable passes a day": summary.reachable.round(0),
    "Share that can turn in": (100 * summary.share).round(1).astype(str) + "%",
    "Low end, 10th percentile": [round(np.percentile(draws[n], 10)) for n in NAMES],
    "High end, 90th percentile": [round(np.percentile(draws[n], 90)) for n in NAMES],
    "Comes out first": [f"{p:.0%}" for p in first]}, index=pd.Index(NAMES, name="Site")))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Where to take it next
# MAGIC
# MAGIC - **Rank your own candidates.** Enter them in the `sites` widget as
# MAGIC   `name,lat,lon; name,lat,lon` and run the notebook again.
# MAGIC - **Tune the model.** The side weights and turn-in rates are constants at the top of section 2.
# MAGIC   With your own station sales, you can fit them instead of choosing them.
# MAGIC - **Weight the hours.** Give more weight to the hours when your customers refuel, so a site
# MAGIC   whose traffic comes at the right time moves up the ranking.
# MAGIC - **Add more signals.** Competitors that drivers pass first, congestion, the share of trucks
# MAGIC   and the trend over the years all come from the same TomTom data.
# MAGIC - **Try another city.** Set `region` to `austin` or `losangeles`. Drivers keep right there, so
# MAGIC   the near side switches over.
# MAGIC
# MAGIC Want this for whole countries, with more history, or as a ready ranking of your own candidate
# MAGIC list? Talk with our experts at
# MAGIC [TomTom.com/talk-with-an-expert](https://www.tomtom.com/talk-with-an-expert).

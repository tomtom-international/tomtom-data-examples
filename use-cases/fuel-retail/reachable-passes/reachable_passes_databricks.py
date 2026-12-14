# Databricks notebook source
# MAGIC %md
# MAGIC # Reachable passes: How much passing traffic can turn in?
# MAGIC
# MAGIC > **An illustrative example, not a business case.** This notebook runs on free sample data, and
# MAGIC > the model is not calibrated: its weights are reasoned guesses, not fitted to station sales. The
# MAGIC > numbers show how the method works. They say nothing about how any real station or brand
# MAGIC > performs. The access points come straight from the TomTom Search API. We check three of them to
# MAGIC > show why that matters, and leave the rest unvalidated on purpose: this is an academic example.
# MAGIC
# MAGIC A road with 60,000 vehicles a day looks like a great place for a fuel station. But not every
# MAGIC driver on it can get to you. On a divided road, drivers heading the other way would need a
# MAGIC U-turn. Where a central island blocks the turn, drivers on the far side have to loop around the
# MAGIC block. A raw traffic count includes all of them.
# MAGIC
# MAGIC **Reachable passes** counts only the drivers who can turn in. It takes the vehicles passing on
# MAGIC the side of the road the station is on, adds a smaller share from the far side where a turn
# MAGIC across traffic is possible, and weights the result by how often drivers turn in on that kind of
# MAGIC road. It answers the first question in any site search: is this site worth a closer look?
# MAGIC
# MAGIC This notebook works out reachable passes for real fuel stations in central London. It starts
# MAGIC with three of them, compares them with every other stretch of road in the city and hour by
# MAGIC hour. Then it ranks every fuel station within 5 km of Charing Cross, compares that ranking
# MAGIC with a simple count of the traffic within 250 m, and ends with how the drivers split between
# MAGIC the 9 fuel brands there, hour by hour and across four areas of the city. Every step is a few lines of code that you can read and change.
# MAGIC
# MAGIC | Question | Source |
# MAGIC |---|---|
# MAGIC | Which roads pass the station, in which direction? | TomTom Traffic Stats, which stores each driving direction of a road as its own segment |
# MAGIC | How many vehicles pass, in each hour of the week? | TomTom Traffic Volumes |
# MAGIC | Where do drivers turn in? | The station's access point from the TomTom Search API, checked with the TomTom Routing API. The results are written into this notebook, so you need no API key. |
# MAGIC | What does the area look like? | OpenStreetMap data on CARTO's free map tiles, as the map background |
# MAGIC
# MAGIC **What you need.** Two free samples on Databricks Marketplace: TomTom Traffic Stats and TomTom
# MAGIC Traffic Volumes. The insurance use cases use the same samples. The stations are in London, so
# MAGIC for another region, enter your own sites in the `sites` widget.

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
    axes = [fig.layout[k] for k in fig.layout if k.startswith("xaxis")]
    below_axis = 72 if any(a.title.text and a.visible is not False for a in axes) else 14
    fig.update_layout(title_y=1 - (fig.layout.height - fig.layout.margin.b + below_axis)
                      / fig.layout.height)
    fig.show()


def table_caption(number, text):
    """The caption above a table."""
    displayHTML(f'<div style="font-family:{FONT["family"]};font-size:16px;color:#191919;'
                f'margin:6px 2px;"><b>Table {number}.</b> {html.escape(text)}</div>')


def label(site):
    """'Esso Park Lane · divided road' as 'Esso Park Lane (divided road)', for headlines."""
    name, _, kind = site.partition(" · ")
    return f"{name} ({kind})" if kind else name


def spread(values, gap):
    """Positions for direct labels at the end of lines: as close to `values` as they can be, at
    least `gap` apart, so labels of lines that end close together don't overlap."""
    out = np.array(values, dtype=float)
    order = np.argsort(out)
    for a, b in zip(order[:-1], order[1:]):
        out[b] = max(out[b], out[a] + gap)
    return out


def swatch(color, label):
    return f"<span style='color:{color}'>■</span> {label}"


def rgba(hex_color, opacity):
    """A hex color with an opacity from 0 to 1, as CSS, the form Plotly takes."""
    r, g, b, _ = rgb(hex_color)
    return f"rgba({r},{g},{b},{opacity})"

# COMMAND ----------

dbutils.widgets.text("stats_catalog", "TomTom_Traffic_Stats", "Traffic Stats catalog")
dbutils.widgets.text("volumes_catalog", "TomTom_Traffic_Volumes", "Traffic Volumes catalog")
dbutils.widgets.text("region", "london", "Region: london, austin, losangeles or melbourne")
dbutils.widgets.text("vintage_year", "2025", "Traffic Volumes vintage")
dbutils.widgets.text("first_date", "2025-09-01", "First Traffic Stats date, UTC")
dbutils.widgets.text("last_date", "2025-09-07", "Last Traffic Stats date, UTC")
dbutils.widgets.text("radius_km", "5", "Study area radius around the center, km")
dbutils.widgets.text("sites", "", "Your own sites: name,lat,lon; name,lat,lon (empty: three London stations)")

stats = dbutils.widgets.get("stats_catalog") + ".traffic_stats_batch"
volumes = dbutils.widgets.get("volumes_catalog") + ".traffic_volumes"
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

for schema in (stats, volumes):
    try:
        spark.sql(f"DESCRIBE SCHEMA {schema}")
    except Exception as error:
        raise ValueError(
            f"Cannot read {schema}. The error was: {error}. Set the catalog widgets at the top "
            f"of this notebook to the catalogs you accepted when you installed the two "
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
# MAGIC Traffic Volumes gives the vehicles per day in each driving direction, and how they spread over
# MAGIC the 168 hours of an average week. Both datasets use the same TomTom segment IDs, so each
# MAGIC direction takes its own count by ID. The two directions of a road often differ: on Grosvenor
# MAGIC Road, for example, more vehicles head east than west. The notebook measures everything in
# MAGIC meters around the center of the study area.

# COMMAND ----------

# The study area as H3 cells of resolution 9 (about 0.1 km² each), the cell both datasets carry.
center_cell = h3.latlng_to_cell(center_lat, center_lon, 9)
# A disk of k rings reaches at least 1.5 edge lengths per ring in every direction, so this many
# rings covers the whole circle.
rings = int(radius_km * 1000 / (1.5 * h3.average_hexagon_edge_length(9, unit="m"))) + 1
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

# Traffic Volumes counts each driving direction on its own, under the same ID as the Traffic Stats
# direction, so each direction takes its own count by ID. Matching by location instead could give
# a direction the count of the opposite direction, which runs along the same line.
directions["segment_id"] = directions.dseg_id.astype(str)
directions = directions.merge(
    traffic[["segment_id", "aadt", "aadt_by_day_hour"]].astype({"segment_id": str}), on="segment_id")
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
# MAGIC For each driving direction that passes a station, the notebook multiplies three numbers:
# MAGIC
# MAGIC 1. **Vehicles.** The daily traffic in that direction, from Traffic Volumes.
# MAGIC 2. **Side weight.** The *near side* is the side of the road the station is on. Drivers there can
# MAGIC    pull straight in, so they count in full (weight 1). On a two-way road, drivers on the far
# MAGIC    side have to turn across oncoming traffic, so they count for 0.3. On a one-way street,
# MAGIC    drivers can turn in from either side (weight 1). On a divided road, drivers on the other
# MAGIC    side need a U-turn, so they count for nothing (weight 0). These are textbook rules. Where
# MAGIC    a routing check shows how drivers really reach the station (section 3), the check wins:
# MAGIC    drivers who can turn straight in count 1, and drivers who need a detour count 0.
# MAGIC 3. **Turn-in rate.** The share of those drivers who turn in. It is higher on slower, local
# MAGIC    roads: `0.05 + 0.05 × frc / 7`, where the road class `frc` runs from 0 (freeway) to 7
# MAGIC    (local street).
# MAGIC
# MAGIC **Reachable passes = vehicles × side weight × turn-in rate**, added up over
# MAGIC the directions passing the station. The result is a daily count of turn-in opportunities. It is
# MAGIC not a sales forecast. The weights are reasoned guesses, not fitted values, so section 8 tests
# MAGIC how much the ranking depends on them.

# COMMAND ----------

ACROSS_WEIGHT = 0.3      # far side of a two-way road: a turn across oncoming traffic
TURN_BASE, TURN_SLOPE = 0.05, 0.05
SNAP_M = 60              # how far from the access point a passing road may be
NEAR = "near side"  # the side of the road the station is on
SIDE_WEIGHTS = {NEAR: 1.0, "far side, one-way street": 1.0, "far side, across traffic": ACROSS_WEIGHT,
                "opposite roadway, needs a U-turn": 0.0}
NO_TURN_IN = "far side, no direct turn-in"  # what a routing check found instead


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


def frontage(access_xy, lot_xy=None, turn_in_from=None, roads=directions):
    """The road directions passing one station, with the side of the road each one is on and its
    reachable passes. One row per side: the nearest direction on each side.

    `access_xy` is where drivers turn in. `turn_in_from` lists the compass headings of the traffic
    that a routing check found can turn straight in: those directions count in full and the rest
    count for nothing. Without a check, the side of the road comes from `lot_xy`, a point on the
    station's lot, and the textbook side weights apply."""
    site = shapely.Point(access_xy)
    lot = shapely.Point(access_xy if lot_xy is None else lot_xy)
    # A service road next to the access point is usually the station's own forecourt lane, not
    # the road its customers drive past, so service roads never count as the frontage.
    roads = roads[roads.form_of_way.fillna("").str.upper() != "SERVICE_ROAD"]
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
    on_near, headings = [], []
    for line, bearing in zip(near.line, near.bearing_deg):
        at = line.project(site)
        p = line.interpolate(at)
        d = travel_direction(line, at, bearing)
        heading = np.degrees(np.arctan2(d[0], d[1])) % 360
        headings.append(heading)
        if turn_in_from:
            on_near.append(min(abs((heading - h + 180) % 360 - 180) for h in turn_in_from) < 60)
        else:
            left = d[0] * (lot.y - p.y) - d[1] * (lot.x - p.x) > 0
            on_near.append(left == DRIVE_ON_LEFT)
    near["on_near_side"] = on_near
    near["heading"] = headings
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
    near["vehicles"] = near.aadt
    near["rule_weight"] = near.side.map(SIDE_WEIGHTS)
    near["side_weight"] = near.rule_weight
    if turn_in_from:
        near["side_weight"] = near.on_near_side.astype(float)
        near.loc[~near.on_near_side & (near.rule_weight > 0), "side"] = NO_TURN_IN
    near["turn_rate"] = TURN_BASE + TURN_SLOPE * near.frc / 7
    near["reachable"] = near.vehicles * near.side_weight * near.turn_rate
    near["rule_reachable"] = near.vehicles * near.rule_weight * near.turn_rate
    return near

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Get the access point right
# MAGIC
# MAGIC Reachable passes is only as good as the point you start from: garbage in, garbage out. On a
# MAGIC map, a fuel station is usually one pin, often in the middle of the forecourt or on the shop.
# MAGIC Drivers don't turn in at the pin. They turn in at the **access point**, the driveway where the
# MAGIC forecourt meets the road.
# MAGIC
# MAGIC Snap the pin to the nearest road and you can pick the wrong one. Picture a station a few meters
# MAGIC from a busy road, with a wall in between and the driveway round the corner on a side street.
# MAGIC The busy road is closer, but its drivers can't pull in. To reach the driveway they need a long
# MAGIC loop, and few of them will make it. Count that road's traffic and the station looks far better
# MAGIC than it is. A divided road has the same trap: the far roadway can be 50 m from the pumps, but
# MAGIC its drivers need a U-turn. Even the right point can snap to the wrong road. At Shell
# MAGIC Embankment, the nearest line to the access point is the station's own service road, 4 m away,
# MAGIC with a few hundred vehicles a day. Grosvenor Road itself, with about 25,000, is 12 m away. So
# MAGIC the notebook never counts a service road as the road a station faces. Missing data is a risk
# MAGIC too. One of the 35 fuel stations the TomTom Search API lists within 5 km of Charing Cross
# MAGIC comes back with no access point at all.
# MAGIC
# MAGIC To show what a check looks like, we checked the access points of the three stations this
# MAGIC notebook looks at first. The TomTom Search API gives each station's name, address and access
# MAGIC point. With the TomTom Routing API, we then drove to the access point from about 300 m up the
# MAGIC road in each direction. A short route means drivers can turn straight in. A route of about 1 km
# MAGIC means they have to go around the block. Table 1 shows the result:
# MAGIC
# MAGIC - **Esso Park Lane, divided road.** On the southbound side of Park Lane (A4202), Mayfair.
# MAGIC - **Shell Embankment, two-way road.** On Grosvenor Road (A3212) by the Thames, Pimlico.
# MAGIC - **BP Vauxhall Bridge, two-way road.** On Vauxhall Bridge Road (A202), 800 m north of Shell
# MAGIC   Embankment. The two Pimlico stations sit on main roads of the same class, so they compete for
# MAGIC   the same drivers.
# MAGIC
# MAGIC The check changed the model. The textbook rule says drivers on the far side of a two-way road
# MAGIC can turn across traffic, and counts them for 0.3. On Grosvenor Road and Vauxhall Bridge Road the
# MAGIC routes say otherwise: drivers coming the other way need a detour of about 1 km. So at these two
# MAGIC stations the far side counts for nothing. Table 2 lists the road directions that pass each
# MAGIC station, with the textbook weight next to the checked one.

# COMMAND ----------

# The three stations, from the TomTom Search API in December 2026: the pin on the map, and the
# access point where drivers turn in.
STATIONS = pd.DataFrame([
    ("Esso", "Park Lane", "80 Park Lane, Mayfair, W1K 7HB", 51.508844, -0.154480, 51.50877, -0.15465),
    ("Shell", "Embankment", "132-135 Grosvenor Road, Pimlico, SW1V 3JY", 51.485272, -0.136322, 51.48528, -0.13633),
    ("BP", "Vauxhall Bridge", "Vauxhall Bridge Road, Pimlico, SW1V 2RE", 51.492423, -0.137105, 51.49238, -0.13716),
], columns=["brand", "name", "address", "pin_lat", "pin_lon", "lat", "lon"])
BRAND_COLORS = {"Esso": SITE_COLORS[0], "Shell": SITE_COLORS[1], "BP": SITE_COLORS[2]}

# The routing check, from the TomTom Routing API: the route to the access point from about 300 m
# up the road, for traffic heading each way (compass heading at the station).
ACCESS_CHECKS = pd.DataFrame([
    ("Park Lane", "from the north, heading south", 145, 424),
    ("Park Lane", "from the south, heading north", 325, 1126),
    ("Embankment", "from the west, heading east", 75, 333),
    ("Embankment", "from the east, heading west", 255, 1019),
    ("Vauxhall Bridge", "from the southeast, heading northwest", 305, 302),
    ("Vauxhall Bridge", "from the northwest, heading southeast", 125, 951),
], columns=["name", "approach", "heading", "route_m"])
ACCESS_CHECKS["direct"] = ACCESS_CHECKS.route_m < 600
TURN_IN_FROM = ACCESS_CHECKS[ACCESS_CHECKS.direct].groupby("name").heading.apply(list).to_dict()
EXAMPLES = [("Park Lane", "Esso Park Lane", "divided road"),
            ("Embankment", "Shell Embankment", "two-way road"),
            ("Vauxhall Bridge", "BP Vauxhall Bridge", "two-way road")]


def station_site(st, label, color):
    """A station as a site: where drivers turn in, the pin on its lot and its routing check."""
    return {"site": label, "xy": to_meters([st.lon], [st.lat])[0],
            "lot_xy": to_meters([st.pin_lon], [st.pin_lat])[0], "address": st.address,
            "turn_in_from": TURN_IN_FROM.get(st["name"]), "color": color}


if own_sites:
    sites = []
    for i, part in enumerate(own_sites.split(";")[:3]):
        name, lat, lon = [x.strip() for x in part.split(",")]
        sites.append({"site": name, "xy": to_meters([float(lon)], [float(lat)])[0], "lot_xy": None,
                      "address": f"{float(lat):.5f}, {float(lon):.5f}", "turn_in_from": None,
                      "color": SITE_COLORS[i]})
elif region == "london":
    by_name = STATIONS.set_index("name", drop=False)
    sites = [station_site(by_name.loc[n], f"{short} · {kind}", BRAND_COLORS[by_name.loc[n].brand])
             for n, short, kind in EXAMPLES]
else:
    raise ValueError("The example stations are in London. For another region, enter your own "
                     "sites in the `sites` widget as name,lat,lon; name,lat,lon.")

fronts = []
for s in sites:
    f = frontage(s["xy"], s["lot_xy"], s["turn_in_from"])
    if f.empty:
        print(f"{s['site']}: no road with a traffic estimate within {SNAP_M} m, so it is skipped.")
        continue
    s["lon"], s["lat"] = to_lonlat(s["xy"])[0]
    s["street"] = f.sort_values("distance_m").street_name.iloc[0] or "unnamed road"
    fronts.append(f.assign(site=s["site"]))
sites = [s for s in sites if "street" in s]
front = pd.concat(fronts, ignore_index=True)
COLOR = {s["site"]: s["color"] for s in sites}
NAMES = [s["site"] for s in sites]

summary = (front.groupby("site", sort=False)
           .agg(passing=("vehicles", "sum"), reachable=("reachable", "sum"),
                rule=("rule_reachable", "sum"))
           .reindex(NAMES))
summary["share"] = summary.reachable / summary.passing
summary["street"] = [s["street"] for s in sites]
summary["address"] = [s["address"] for s in sites]

if not own_sites:
    table_caption(1, "The access-point check: the route to each station's access point from about "
                     "300 m up the road, for traffic heading each way")
    display(ACCESS_CHECKS.merge(STATIONS[["name", "brand", "address"]], on="name")
            [["brand", "name", "address", "approach", "route_m", "direct"]]
            .rename(columns={"brand": "Brand", "name": "Station", "address": "Address",
                             "approach": "Traffic", "route_m": "Route to the access point (m)",
                             "direct": "Can turn straight in"})
            .set_index("Brand"))

# COMMAND ----------

table_caption(2, "The road directions passing each station, and the reachable passes each one adds")
display(front[["site", "street_name", "side", "two_way", "frc", "vehicles",
               "rule_weight", "side_weight", "turn_rate", "reachable", "distance_m"]]
        .rename(columns={"site": "Station", "street_name": "Road", "side": "Side of the road",
                         "two_way": "Two-way road", "frc": "Road class (frc)",
                         "vehicles": "Vehicles a day in this direction",
                         "rule_weight": "Side weight, textbook rule",
                         "side_weight": "Side weight, after the check", "turn_rate": "Turn-in rate",
                         "reachable": "Reachable passes a day",
                         "distance_m": "Distance to the access point (m)"})
        .round(3))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. The stations at a glance
# MAGIC
# MAGIC Figure 1 puts the three stations side by side. The big number is the reachable passes per day.
# MAGIC The line under it compares that with all the vehicles that pass the station. The gray line at
# MAGIC the bottom shows what the textbook rule would have given without the access-point check.

# COMMAND ----------

tiles = "".join(f"""
  <div style="flex:1;min-width:220px;border-radius:14px;padding:18px 20px;background:#ffffff;
              border:1px solid #e6e6e6;border-top:6px solid {COLOR[name]};">
    <div style="font-size:15px;font-weight:600;color:#191919;">{html.escape(name)}</div>
    <div style="font-size:12px;color:#666;margin-bottom:12px;">{html.escape(str(row.address))}</div>
    <div style="font-size:34px;font-weight:700;color:#191919;line-height:1;">{row.reachable:,.0f}</div>
    <div style="font-size:12px;color:#666;margin-bottom:10px;">reachable passes per day</div>
    <div style="font-size:13px;color:#191919;">{row.passing:,.0f} vehicles pass ·
         <b>{row.share:.1%}</b> can turn in</div>
    <div style="font-size:12px;color:#666;margin-top:6px;">{row.rule:,.0f} with the textbook rule</div>
  </div>""" for name, row in summary.iterrows())
best, busiest = summary.reachable.idxmax(), summary.passing.idxmax()
headline = (f"{label(best)} gets the most reachable passes: {summary.reachable[best]:,.0f} a day"
            if best == busiest else
            f"{label(busiest)} has the most traffic, but {label(best)} gets the most reachable passes")
displayHTML(f"""<div style="display:flex;gap:16px;flex-wrap:wrap;font-family:{FONT['family']};
                padding:4px;">{tiles}</div>
<div style="font-family:{FONT['family']};font-size:16px;color:#191919;margin:12px 4px 4px;">
  <b>Figure 1.</b> {html.escape(headline)}<br>
  <span style="font-size:13px;color:{MUTED}">Reachable passes per day for each station, and the
  share of its passing traffic they make up.</span></div>""")


# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Why most passing traffic never turns in
# MAGIC
# MAGIC A busy road is not the same as a good site. Figure 2 takes 100 vehicles that pass each station
# MAGIC and shows what happens to them. Most drive past: some could have turned in easily, and some
# MAGIC could only get there with a U-turn or a detour around the block. Only the colored squares become
# MAGIC reachable passes. Hover over a square to see its group.

# COMMAND ----------

# Where the passing traffic of each site goes, as a share of all the vehicles that pass it.
GROUPS = [("turn in", None),
          ("could turn in easily, but drive past", "#d5d9df"),
          ("would have to turn across traffic", "#a3abb6"),
          ("would need a U-turn or a detour", "#5f6b7a")]


def per_hundred(f):
    """Split the site's passing vehicles into the four groups, as whole squares out of 100."""
    easy = f.side_weight == 1
    across = (f.side_weight > 0) & (f.side_weight < 1)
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
# The key lists only the groups that appear in the chart.
used = {g for name in NAMES for (g, _), k in zip(GROUPS, per_hundred(front[front.site == name])[0]) if k}
key = " · ".join([swatch(COLOR[NAMES[0]], "turn in (station color)")]
                 + [swatch(c, g) for g, c in GROUPS[1:] if g in used])
fig.update_layout(**{**LAYOUT, "margin": dict(l=20, r=20, t=80, b=150)}, height=480,
                  title=figure_title(
                      2, f"{top.split(' · ')[0]} turns {share[top]:.1f} of every 100 passing "
                         f"vehicles into reachable passes, {low.split(' · ')[0]} only "
                         f"{share[low]:.1f}",
                      f"Each square is one of every 100 vehicles that pass the station.<br>{key}"))
show(fig)

# COMMAND ----------

# MAGIC %md
# MAGIC Figure 3 shows why the stations differ. It zooms in on each one, on an OpenStreetMap
# MAGIC background. The big dot is the access point. Each colored line is one driving direction of the
# MAGIC road, and the small dot at its end shows where that traffic is heading. Traffic on a line in
# MAGIC the station's color can pull straight in. Traffic on a gray line can only get there with a
# MAGIC U-turn or a detour. Hover over a line to see its numbers.

# COMMAND ----------

# OpenStreetMap data on CARTO tiles: free, no API key. The tiles of openstreetmap.org itself
# refuse requests without a website referrer, which notebook outputs often send.
OSM = "carto-positron"
VIEW_M = 180


def map_view(center_lat, center_lon, zoom):
    return dict(style=OSM, center=dict(lat=center_lat, lon=center_lon), zoom=zoom)


fig = make_subplots(rows=1, cols=len(NAMES), subplot_titles=NAMES, horizontal_spacing=0.02,
                    specs=[[{"type": "map"}] * len(NAMES)])
for i, s in enumerate(sites, start=1):
    box = shapely.box(*(s["xy"] - VIEW_M), *(s["xy"] + VIEW_M))
    for _, r in front[front.site == s["site"]].iterrows():
        part = shapely.intersection(r.line, box)
        if part.is_empty:
            continue
        part = max(shapely.get_parts(part), key=lambda g: g.length)
        xy = np.asarray(part.coords)
        # Order the points in the direction of travel, so the end dot shows where traffic goes.
        if (xy[-1] - xy[0]) @ travel_direction(part, part.length / 2, r.bearing_deg) < 0:
            xy = xy[::-1]
        if r.two_way:
            # The two directions of a two-way road share one line; draw each on its own side.
            xy = np.asarray(shapely.offset_curve(shapely.LineString(xy),
                                                 5 if DRIVE_ON_LEFT else -5).coords)
        lonlat = to_lonlat(xy)
        color = (s["color"] if r.side_weight == 1 else
                 rgba(s["color"], 0.5) if r.side_weight > 0 else GRAY)
        hover = (f"{html.escape(str(r.street_name))}<br>{r.side}<br>{r.vehicles:,.0f} vehicles a "
                 f"day<br>{r.reachable:,.0f} reachable passes<extra></extra>")
        fig.add_trace(go.Scattermap(lon=lonlat[:, 0], lat=lonlat[:, 1], mode="lines",
                                    line=dict(color=color, width=6), hovertemplate=hover),
                      row=1, col=i)
        fig.add_trace(go.Scattermap(lon=lonlat[-1:, 0], lat=lonlat[-1:, 1], mode="markers",
                                    marker=dict(size=13, color=color), hovertemplate=hover),
                      row=1, col=i)
    for size, color in ((24, "#ffffff"), (17, s["color"])):
        fig.add_trace(go.Scattermap(lon=[s["lon"]], lat=[s["lat"]], mode="markers",
                                    marker=dict(size=size, color=color),
                                    hovertemplate=f"{s['site']}<br>access point<extra></extra>"),
                      row=1, col=i)
    fig.update_layout({f"map{'' if i == 1 else i}": map_view(s["lat"], s["lon"], 15.7)})
fig.update_layout(**{**LAYOUT, "margin": dict(l=10, r=10, t=60, b=110)}, height=480,
                  title=figure_title(
                      3, "The road layout decides who can turn in",
                      f"The roads passing each station, about {2 * VIEW_M} m across. Big dot: the "
                      "access point · colored line: can pull straight in · gray line: needs a U-turn "
                      "or a detour · small dot: where the traffic is heading."))
show(fig)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. How the stations compare with the rest of the city
# MAGIC
# MAGIC To judge a site you also need to know what else is out there. The notebook runs the same model
# MAGIC for a station beside every road direction in the study area: the drivers on that direction,
# MAGIC plus, on a two-way road, the drivers going the other way who could turn across.
# MAGIC
# MAGIC Figure 4 maps the result. The study area is cut into hexagons of about 0.1 km², and each
# MAGIC hexagon takes the color of the best spot for a station inside it. To keep the map readable,
# MAGIC only the top fifth of hexagons are colored: the darker the purple, the more reachable passes.
# MAGIC The dots are the three stations. Hover over a hexagon to see its number.

# COMMAND ----------

turn = TURN_BASE + TURN_SLOPE * directions.frc / 7
directions["roadside_potential"] = np.where(
    directions.two_way,
    directions.aadt * turn * (1 + ACROSS_WEIGHT),  # the opposite direction: about as busy
    directions.aadt * turn)

# The best spot in each H3 hexagon. The map colors only the top fifth, so the story stays clear.
hexes = directions.groupby("h3_r9").roadside_potential.max().rename("potential").reset_index()
hexes["hex"] = [c if not c.isdigit() else h3.int_to_str(int(c)) for c in hexes.h3_r9]
hexes = hexes[hexes.potential >= hexes.potential.quantile(0.8)].copy()
BANDS = ["#dcd3f0", "#b3a2e0", "#8a72d0", "#5f45b4", "#3b2384"]  # one hue, light to dark
edges = np.quantile(hexes.potential, np.linspace(0, 1, len(BANDS) + 1))
hexes["band"] = np.clip(np.searchsorted(edges, hexes.potential, side="right") - 1, 0, len(BANDS) - 1)


def with_gaps(parts):
    """Many lines or rings as one x, y pair with None between them: one trace, fast to draw."""
    xs, ys = [], []
    for xy in parts:
        xs += list(xy[:, 0]) + [None]
        ys += list(xy[:, 1]) + [None]
    return xs, ys


fig = go.Figure()
for band, color in enumerate(BANDS):
    rings = (np.array(h3.cell_to_boundary(c))[:, ::-1] for c in hexes[hexes.band == band].hex)
    lon, lat = with_gaps(np.vstack([r, r[:1]]) for r in rings)
    fig.add_trace(go.Scattermap(lon=lon, lat=lat, mode="lines", fill="toself",
                                fillcolor=rgba(color, 0.75), line=dict(color=color, width=0.5),
                                hoverinfo="skip", showlegend=False))
centers = np.array([h3.cell_to_latlng(c) for c in hexes.hex])
fig.add_trace(go.Scattermap(lat=centers[:, 0], lon=centers[:, 1], mode="markers",
                            marker=dict(size=10, opacity=0), customdata=hexes.potential,
                            showlegend=False,
                            hovertemplate="best spot: %{customdata:,.0f} reachable passes a day"
                                          "<extra></extra>"))
for s in sites:
    for size, color, legend in ((20, "#ffffff", False), (14, s["color"], True)):
        fig.add_trace(go.Scattermap(
            lon=[s["lon"]], lat=[s["lat"]], mode="markers", marker=dict(size=size, color=color),
            name=s["site"].split(" · ")[0], showlegend=legend,
            hovertemplate=f"{s['site']}<br>{summary.reachable[s['site']]:,.0f} reachable passes "
                          "a day<extra></extra>"))

# How concentrated is the opportunity? The share of all reachable passes on the top 10% of roads.
pot = directions.roadside_potential.sort_values(ascending=False)
top_share = pot.head(max(len(pot) // 10, 1)).sum() / pot.sum()
key = " ".join(f"<span style='color:{c}'>■</span>" for c in BANDS)
fig.update_layout(**{**LAYOUT, "margin": dict(l=10, r=10, t=10, b=120), "showlegend": True},
                  height=760, legend=dict(x=0.01, y=0.99, bgcolor="rgba(255,255,255,0.85)"),
                  map=map_view(center_lat, center_lon, 11.6),
                  title=figure_title(
                      4, f"The best spots cluster along a few main roads: the top 10% of roads "
                         f"hold {top_share:.0%} of the reachable passes in the study area",
                      f"Hexagons of about 0.1 km², colored by the best spot for a station inside "
                      f"them. Only the top fifth is colored, from {key} fewer to more reachable "
                      f"passes. Dots: the three stations."))
show(fig)

# COMMAND ----------

# MAGIC %md
# MAGIC Figure 5 turns the map into a ranking. Every stretch of road in the study area sits on the line,
# MAGIC from the most reachable passes on the left to the fewest on the right. Each station is marked at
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

def hour_shares(by_day_hour, aadt):
    """Each hour's share of the day's traffic. A road without an hourly profile gets a flat one."""
    return np.asarray(by_day_hour, dtype=float) / max(aadt, 1) if by_day_hour is not None \
        else np.full(168, 1 / 24)


front["profile"] = [hour_shares(p, a) for p, a in zip(front.aadt_by_day_hour, front.aadt)]
week = {name: np.sum([r.reachable * r.profile for _, r in front[front.site == name].iterrows()],
                     axis=0) for name in NAMES}
weekday = {n: w.reshape(7, 24)[:5].mean(axis=0) for n, w in week.items()}
weekend = {n: w.reshape(7, 24)[5:].mean(axis=0) for n, w in week.items()}
star = max(weekday, key=lambda n: weekday[n].max())
peak = int(np.argmax(weekday[star]))

fig = go.Figure()
ends = spread([weekday[n][23] for n in NAMES], 0.07 * max(w.max() for w in weekday.values()))
for name, end in zip(NAMES, ends):
    y = weekday[name]
    fig.add_trace(go.Scatter(
        x=list(range(24)), y=y, mode="lines", line=dict(color=COLOR[name], width=3),
        hovertemplate=f"{name}<br>%{{x}}:00 · %{{y:,.0f}} reachable passes<extra></extra>"))
    fig.add_annotation(x=23.3, y=end, xanchor="left", showarrow=False,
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
# MAGIC The model uses three weights that nobody has fitted: the weight for turning across traffic
# MAGIC and the two turn-in parameters. The notebook draws 10,000 plausible sets
# MAGIC of these weights and works out every station again with each set.
# MAGIC
# MAGIC Figure 7 shows each station's result with the default weights, and the range it falls in for 80%
# MAGIC of the draws. The label says how often each station comes out first. That is the number a site
# MAGIC analyst cares about: how often the order holds, whatever the exact weights. Table 3 gives
# MAGIC the same numbers for each station.

# COMMAND ----------

DRAWS = 10_000
rng = np.random.default_rng(7)
across = rng.uniform(0.1, 0.5, DRAWS)         # across-traffic weight
base = rng.uniform(0.03, 0.07, DRAWS)         # turn-in rate on a freeway
slope = rng.uniform(0.0, 0.10, DRAWS)         # extra turn-in rate on a local road

draws = {}
for name in NAMES:
    f = front[front.site == name]
    w = f.side_weight.to_numpy()[:, None]
    weight = np.select([(w > 0) & (w < 1), w == 0], [across, 0.0], 1.0)
    rate = base + slope * f.frc.to_numpy()[:, None] / 7
    draws[name] = (f.aadt.to_numpy()[:, None] * weight * rate).sum(axis=0)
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

table_caption(3, "Reachable passes per station with the default weights and over 10,000 draws")
display(pd.DataFrame({
    "Road": summary.street,
    "Vehicles passing a day": summary.passing.round(0),
    "Reachable passes a day": summary.reachable.round(0),
    "Share that can turn in": (100 * summary.share).round(1).astype(str) + "%",
    "Low end, 10th percentile": [round(np.percentile(draws[n], 10)) for n in NAMES],
    "High end, 90th percentile": [round(np.percentile(draws[n], 90)) for n in NAMES],
    "Comes out first": [f"{p:.0%}" for p in first]}, index=pd.Index(NAMES, name="Station")))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 9. Why not just count the traffic within 250 m?
# MAGIC
# MAGIC A common first try at this question is simple: draw a 250 m circle around each station and add
# MAGIC up the daily traffic on every road inside it. It takes five lines of code, and it is wrong in
# MAGIC ways that matter. It counts drivers who can't turn in: the far roadway of a divided road, the
# MAGIC busy road behind a wall, the side streets and the road 200 m away. It counts both directions of
# MAGIC every road in full. And it counts a road many times when the road is stored as many short
# MAGIC pieces, so a station near a junction scores higher than one on a long, plain stretch of road.
# MAGIC
# MAGIC To see how much this changes the answer, the notebook ranks every fuel station within 5 km of
# MAGIC Charing Cross both ways: 34 stations of 9 brands. They come from a TomTom Search API search for
# MAGIC every fuel station within 5 km. A 35th station has no access point, so
# MAGIC it is left out. So is any station with no road with a traffic estimate within 60 m of its
# MAGIC access point: the model knows nothing about it, and a zero would be wrong. The notebook prints
# MAGIC their names. Only the three stations of section 3 have a routing check. The others use the
# MAGIC textbook side rule.
# MAGIC
# MAGIC Linking each station to the right brand takes care. Many London stations carry the name of the
# MAGIC company that runs them, or of the shop on the forecourt, not the name of the fuel brand. One
# MAGIC operator can run stations of several brands, and a station can change brand. We checked every
# MAGIC station against public fuel-price listings and fixed 9 of the 35 brands that the Search API
# MAGIC gives: 8 stations were listed under the brand of the shop on the forecourt, not the brand of the
# MAGIC fuel, and one under another brand. This is a comparison between competitors, so from here on
# MAGIC the notebook names the brands Brand A to Brand I and the stations by their location only.
# MAGIC
# MAGIC Figure 8 compares the two rankings, and Table 4 lists every station.

# COMMAND ----------

if region != "london":
    dbutils.notebook.exit("Sections 9 and 10 use London stations; set region to london.")

# Every fuel station within 5 km of Charing Cross, from a TomTom Search API search in December
# 2026: brand (checked against public fuel-price listings and named by letter), the station's
# location, the pin on the map and the access point.
BRAND_STATIONS = pd.DataFrame([
    ("Brand B", "Park Lane", 51.508844, -0.154480, 51.50877, -0.15465),
    ("Brand A", "Embankment", 51.485272, -0.136322, 51.48528, -0.13633),
    ("Brand D", "Vauxhall Bridge", 51.492423, -0.137105, 51.49238, -0.13716),
    ("Brand B", "Marylebone", 51.521993, -0.159528, 51.52185, -0.15947),
    ("Brand B", "Newington", 51.494411, -0.090823, 51.49422, -0.09082),
    ("Brand B", "Edgware Road", 51.522813, -0.174446, 51.52291, -0.17428),
    ("Brand B", "Caledonian Road", 51.537904, -0.116708, 51.53792, -0.11651),
    ("Brand B", "Camden Road", 51.545593, -0.133332, 51.54568, -0.13355),
    ("Brand B", "Maida Vale", 51.528273, -0.182149, 51.52812, -0.18193),
    ("Brand B", "Fulham Road", 51.482816, -0.185811, 51.48294, -0.18603),
    ("Brand A", "Battersea", 51.478411, -0.148357, 51.47840, -0.14861),
    ("Brand A", "Old Brompton", 51.491714, -0.179417, 51.49160, -0.17928),
    ("Brand A", "Southwark Park", 51.492555, -0.059811, 51.49242, -0.05976),
    ("Brand A", "Victoria", 51.492581, -0.150610, 51.49272, -0.15094),
    ("Brand A", "Southwark Bridge", 51.503389, -0.095570, 51.50339, -0.09579),
    ("Brand A", "Bayswater", 51.510677, -0.183955, 51.51048, -0.18392),
    ("Brand A", "Whitechapel", 51.517999, -0.065436, 51.51780, -0.06528),
    ("Brand A", "Westbourne", 51.520322, -0.191397, 51.52041, -0.19125),
    ("Brand A", "Old Street", 51.525343, -0.088958, 51.52550, -0.08900),
    ("Brand A", "Upper Street", 51.540713, -0.102411, 51.54069, -0.10271),
    ("Brand A", "York Way", 51.546378, -0.127016, 51.54642, -0.12671),
    ("Brand A", "Holloway", 51.550272, -0.108772, 51.55017, -0.10899),
    ("Brand A", "Chelsea", 51.480353, -0.182364, 51.48030, -0.18253),
    ("Brand D", "St John's Wood", 51.532344, -0.172200, 51.53247, -0.17193),
    ("Brand C", "Kennington Road", 51.490779, -0.111368, 51.49077, -0.11109),
    ("Brand C", "City Road", 51.529331, -0.094891, 51.52910, -0.09504),
    ("Brand C", "Clapham", 51.468919, -0.142841, 51.46880, -0.14273),
    ("Brand C", "The Highway", 51.509503, -0.063774, 51.50932, -0.06377),
    ("Brand E", "Bethnal Green", 51.522288, -0.064108, 51.52230, -0.06434),
    ("Brand E", "Old Kent Road", 51.483406, -0.069283, 51.48341, -0.06949),
    ("Brand F", "Bermondsey", 51.489942, -0.076084, 51.49013, -0.07650),
    ("Brand G", "Sloane Avenue", 51.492426, -0.166495, 51.49254, -0.16638),
    ("Brand H", "Wapping", 51.509177, -0.061043, 51.50937, -0.06095),
    ("Brand I", "Camberwell", 51.481097, -0.094670, 51.48110, -0.09438),
], columns=["brand", "label", "pin_lat", "pin_lon", "lat", "lon"])

legs = []
for _, st in BRAND_STATIONS.iterrows():
    xy = to_meters([st.lon], [st.lat])[0]
    f = frontage(xy, to_meters([st.pin_lon], [st.pin_lat])[0], TURN_IN_FROM.get(st.label))
    if f.empty:
        print(f"{st.label}: no road with a traffic estimate within {SNAP_M} m, so it is left out.")
        continue
    legs.append(f.assign(brand=st.brand, station=st.label, station_x=xy[0], station_y=xy[1]))
legs = pd.concat(legs, ignore_index=True)
# A station with no traffic estimate is unknown, not zero, so it leaves the comparison.
BRAND_STATIONS = BRAND_STATIONS[BRAND_STATIONS.label.isin(legs.station)].reset_index(drop=True)

# The simple approach: the daily traffic on every road within 250 m of the station, added up.
NAIVE_M = 250
zones = shapely.buffer(shapely.points(to_meters(BRAND_STATIONS.lon, BRAND_STATIONS.lat)), NAIVE_M)
station_i, road_i = shapely.STRtree(traffic.line.to_numpy()).query(zones, predicate="intersects")
compare = BRAND_STATIONS[["label"]].copy()
compare["within_250m"] = (pd.Series(traffic.aadt.to_numpy()[road_i]).groupby(station_i).sum()
                          .reindex(range(len(compare)), fill_value=0).to_numpy())
compare["reachable"] = (legs.groupby("station").reachable.sum()
                        .reindex(compare.label, fill_value=0).to_numpy())
compare["rank_250m"] = compare.within_250m.rank(ascending=False, method="first").astype(int)
compare["rank_reachable"] = compare.reachable.rank(ascending=False, method="first").astype(int)
compare["move"] = compare.rank_250m - compare.rank_reachable  # > 0: moves up
rho = compare.within_250m.corr(compare.reachable, method="spearman")
top10 = len(set(compare.nsmallest(10, "rank_250m").label)
            & set(compare.nsmallest(10, "rank_reachable").label))
faller = compare.loc[compare.move.idxmin()]
movers = pd.concat([compare.nsmallest(2, "move"), compare.nlargest(2, "move")])

fig = go.Figure()
for _, r in compare.iterrows():
    hot = r.label in set(movers.label)
    fig.add_trace(go.Scatter(
        x=[0, 1], y=[r.rank_250m, r.rank_reachable], mode="lines+markers",
        line=dict(color="#191919" if hot else "#d0d0d0", width=2.5 if hot else 1),
        marker=dict(size=8 if hot else 5, color="#191919" if hot else "#d0d0d0",
                    line=dict(color="#ffffff", width=1)),
        hovertemplate=f"{html.escape(r.label)}<br>Rank by traffic within 250 m: {r.rank_250m}"
                      f"<br>Rank by reachable passes: {r.rank_reachable}<extra></extra>"))
for side, col in ((0, "rank_250m"), (1, "rank_reachable")):
    for y, (_, r) in zip(spread(movers[col], 1.3), movers.iterrows()):
        fig.add_annotation(x=side, y=y, xanchor="right" if side == 0 else "left",
                           xshift=-10 if side == 0 else 10, showarrow=False, font=dict(size=12),
                           text=f"{html.escape(r.label)} · {r[col]}")
n = len(compare)
fig.update_layout(**{**LAYOUT, "margin": dict(l=230, r=230, t=40, b=170)}, height=760,
                  title=figure_title(
                      8, f"{faller.label} ranks {faller.rank_250m} by the traffic within 250 m, "
                         f"but {faller.rank_reachable} by reachable passes",
                      f"The rank of each of the {n} fuel stations within 5 km of Charing Cross. "
                      f"Left: by the daily traffic on every road within {NAIVE_M} m.<br>Right: by "
                      f"reachable passes. The two rankings share {top10} of their top 10 stations; "
                      f"rank correlation {rho:.2f}."),
                  xaxis=dict(tickvals=[0, 1], range=[-0.05, 1.05], showline=False, ticks="",
                             ticktext=[f"<b>Traffic within {NAIVE_M} m</b>",
                                       "<b>Reachable passes</b>"], side="top"),
                  yaxis=dict(autorange="reversed", visible=False))
show(fig)

table_caption(4, f"Every fuel station within 5 km of Charing Cross, ranked by reachable passes "
                 f"and by the traffic within {NAIVE_M} m")
display(compare.sort_values("rank_reachable").assign(
            within_250m=lambda d: d.within_250m.map("{:,.0f}".format),
            reachable=lambda d: d.reachable.map("{:,.0f}".format))
        [["label", "reachable", "rank_reachable", "within_250m", "rank_250m"]]
        .rename(columns={"label": "Station",
                         "reachable": "Reachable passes a day",
                         "rank_reachable": "Rank, reachable passes",
                         "within_250m": f"Vehicles a day on roads within {NAIVE_M} m",
                         "rank_250m": f"Rank, traffic within {NAIVE_M} m"})
        .set_index("Station"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 10. Who gets the drivers, hour by hour
# MAGIC
# MAGIC The same stations answer a second question: how do the drivers who can turn in split between
# MAGIC the brands, and how does that split move through the day? A brand's share of reachable passes
# MAGIC can be larger than its share of stations, when its stations sit on busier roads, or on roads
# MAGIC that are busy at different hours.
# MAGIC
# MAGIC Counting a brand's reachable passes takes care. Adding up its stations counts some drivers
# MAGIC twice: a driver who passes two Brand A stations on the way to work is one chance to sell fuel,
# MAGIC not two. So the notebook treats each brand's stations as one set and counts each stream of
# MAGIC traffic once: when two stations of the same brand sit on the same road, less than 2 km apart,
# MAGIC the drivers heading the same way are the same drivers, and only the larger count stays. That is
# MAGIC as far as road counts go. Traffic Volumes counts vehicles per road, not trips, so it can't see a
# MAGIC driver who passes one station on one road and another station on a different road. To count
# MAGIC those drivers once too, you need trip data, such as TomTom O/D Analysis.
# MAGIC
# MAGIC Figure 9 shows each brand's share of all reachable passes, hour by hour on an average weekday.
# MAGIC To keep the colors readable, the four brands with one station each share one gray band. Table 5
# MAGIC lists every brand on its own.

# COMMAND ----------

STREAM_KM = 2.0  # same road, same direction, stations closer than this: the same drivers


def one_count_per_stream(legs):
    """Each brand's road directions with every stream of traffic counted once. Two directions
    are one stream when they have the same brand and road name, head the same way (within 30°)
    and pass stations less than STREAM_KM apart. The larger count stays."""
    # ponytail: road counts can't link trips, so a driver who passes two stations on different
    # roads still counts twice; trip (origin-destination) data would remove that too.
    kept = []
    for _, group in legs.sort_values("reachable", ascending=False).groupby(
            ["brand", "street_name"], sort=False, dropna=False):
        stream = []
        for _, r in group.iterrows():
            if not any(abs((r.heading - k.heading + 180) % 360 - 180) < 30
                       and np.hypot(r.station_x - k.station_x, r.station_y - k.station_y)
                       < STREAM_KM * 1000 for k in stream):
                stream.append(r)
        kept += stream
    return pd.DataFrame(kept)


network = one_count_per_stream(legs)
stations = BRAND_STATIONS.brand.value_counts()
BRANDS = list(stations.index)
naive = legs.groupby("brand").reachable.sum().reindex(BRANDS, fill_value=0)
unique = network.groupby("brand").reachable.sum().reindex(BRANDS, fill_value=0)

# Each brand's reachable passes per hour on an average weekday.
hourly = pd.DataFrame({
    b: np.sum([r.reachable * hour_shares(r.aadt_by_day_hour, r.aadt)
               for _, r in network[network.brand == b].iterrows()], axis=0)
    .reshape(7, 24)[:5].mean(axis=0) for b in BRANDS if unique[b] > 0})

# Brands with one station share a band, so the figure needs no more than six colors.
single = [b for b in hourly if stations[b] == 1]
OTHER = ", ".join(single[:-1]) + " and " + single[-1] if len(single) > 1 else "".join(single)
groups = {b: OTHER if b in single else b for b in hourly}
share = hourly.T.groupby(groups, sort=False).sum().T
share = share.div(share.sum(axis=1), axis=0)
# Brand colors for the comparison, apart from the real brand colors used for the three stations.
BAND_COLORS = {"Brand A": "#6a4ce2", "Brand B": "#f2a600", "Brand C": "#0097a7",
               "Brand D": "#c2185b", "Brand E": "#ee7fac", OTHER: GRAY}  # checked as a set

# The story: the named brand whose share moves most through the day.
named = share.drop(columns=OTHER, errors="ignore")
swing = (named.max() - named.min()).idxmax()
lo_h, hi_h = int(share[swing].idxmin()), int(share[swing].idxmax())

fig = go.Figure()
order = [b for b in share.mean().sort_values(ascending=False).index if b != OTHER]
order += [OTHER] if OTHER in share else []  # biggest brand at the bottom, the gray band on top
for brand in order:
    fig.add_trace(go.Scatter(
        x=list(range(24)), y=100 * share[brand], mode="lines", stackgroup="share",
        line=dict(color="#ffffff", width=1.5), fillcolor=BAND_COLORS.get(brand, GRAY), name=brand,
        hovertemplate=f"{brand}<br>%{{x}}:00 · %{{y:.0f}}% of reachable passes<extra></extra>"))
# Name the wide bands inside, at midday; the legend names them all.
base = 0
for brand in order:
    if share[brand][12] >= 0.06 and brand != OTHER:
        fig.add_annotation(x=12, y=base + 50 * share[brand][12], showarrow=False,
                           font=dict(size=14, color="#191919" if BAND_COLORS.get(brand) in
                                     ("#f2a600", "#ee7fac") else "#ffffff"),
                           text=f"<b>{brand}</b> {share[brand][12]:.0%}")
    base += 100 * share[brand][12]
for h in (lo_h, hi_h):
    level = 100 * share[order[:order.index(swing) + 1]].iloc[h].sum()
    fig.add_annotation(x=h, y=level, ax=0, ay=-30, arrowhead=0, arrowcolor="#191919",
                       font=dict(size=12), text=f"{swing} {share[swing][h]:.0%} at {h:02d}:00")
fig.update_layout(**{**LAYOUT, "margin": dict(l=60, r=290, t=40, b=190), "showlegend": True},
                  height=600, legend=dict(traceorder="reversed", x=1.01, y=1),
                  title=figure_title(
                      9, f"{swing}'s share of the drivers who can turn in moves from "
                         f"{share[swing][lo_h]:.0%} at {lo_h:02d}:00 to {share[swing][hi_h]:.0%} at "
                         f"{hi_h:02d}:00",
                      f"Each brand's share of all reachable passes at the {stations.sum()} fuel "
                      "stations within 5 km of Charing Cross, hour by hour on an average weekday,"
                      "<br>each stream of traffic counted once per brand. Table 5 compares the "
                      "shares with each brand's share of the stations."),
                  xaxis=dict(title="Hour of day, local time", tickvals=[0, 6, 9, 12, 15, 18, 21],
                             ticktext=["00:00", "06:00", "09:00", "12:00", "15:00", "18:00",
                                       "21:00"], range=[0, 23]),
                  yaxis=dict(title="Share of reachable passes", range=[0, 100], ticksuffix="%"))
show(fig)

table_caption(5, "Every fuel brand within 5 km of Charing Cross over an average weekday, each "
                 "stream of traffic counted once per brand")
day = hourly.sum().reindex(BRANDS, fill_value=0)
brand_table = pd.DataFrame({
    "Stations": stations,
    "Share of stations": (stations / stations.sum()).map("{:.0%}".format),
    "Reachable passes a weekday": day.map("{:,.0f}".format),
    "Share of reachable passes": (day / day.sum()).map("{:.0%}".format),
}, index=pd.Index(BRANDS, name="Brand"))
twice = (naive - unique).clip(lower=0).round()
if twice.sum() > 0:
    brand_table["Counted twice if you add up stations"] = twice.map("{:,.0f}".format)
else:
    print(f"No two stations of the same brand share a stream of traffic within {STREAM_KM:g} km, "
          "so adding up stations counts no driver twice here.")
display(brand_table)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 11. How the brand ranking changes across London
# MAGIC
# MAGIC A brand that leads the city can trail in one part of it. To see where, the notebook splits the
# MAGIC stations into four areas around Charing Cross, one per compass quarter, and ranks the brands
# MAGIC inside each. Areas this size hold 6 to 10 stations each. A single neighborhood would hold one
# MAGIC or two, and its "ranking" would only say which station happens to be there. For a ranking per
# MAGIC neighborhood, widen the study area so that each neighborhood holds enough stations.
# MAGIC
# MAGIC Figure 10 shows each brand's share of the reachable passes in each area. Table 6 gives the
# MAGIC ranking in each area.

# COMMAND ----------

AREAS = {"NW": "North-west: Marylebone, Paddington", "NE": "North-east: Islington, the City, Whitechapel",
         "SW": "South-west: Pimlico, Chelsea, Battersea", "SE": "South-east: Southwark, Kennington"}
station_xy = to_meters(BRAND_STATIONS.lon, BRAND_STATIONS.lat)  # meters from Charing Cross
area_of = dict(zip(BRAND_STATIONS.label, [AREAS[("N" if y >= 0 else "S") + ("E" if x >= 0 else "W")]
                                          for x, y in station_xy]))
by_area = (network.assign(area=network.station.map(area_of))
           .groupby(["area", "brand"]).reachable.sum().unstack(fill_value=0)
           .reindex(index=list(AREAS.values()), columns=BRANDS, fill_value=0))
area_share = by_area.div(by_area.sum(axis=1), axis=0)
count = (BRAND_STATIONS.assign(area=BRAND_STATIONS.label.map(area_of))
         .groupby(["area", "brand"]).size().unstack(fill_value=0)
         .reindex(index=by_area.index, columns=BRANDS, fill_value=0))
leaders = area_share.idxmax(axis=1)
city_leader = unique.idxmax()

cells = [[f"{area_share.iat[i, j]:.0%}<br><span style='font-size:11px'>{count.iat[i, j]} "
          f"station{'s' if count.iat[i, j] > 1 else ''}</span>" if count.iat[i, j] else ""
          for j in range(len(BRANDS))] for i in range(len(AREAS))]
fig = go.Figure(go.Heatmap(
    z=100 * area_share.where(count > 0).to_numpy(), x=BRANDS, y=list(AREAS.values()),
    text=cells, texttemplate="%{text}", textfont=dict(size=13, color="#191919"), xgap=2, ygap=2,
    colorscale=[[0, "#f1effc"], [1, "#8f80e3"]], zmin=0, showscale=False,  # dark text stays legible
    hovertemplate="%{y}<br>%{x}: %{z:.0f}% of the reachable passes<extra></extra>"))
others = leaders[leaders != city_leader]
headline = (f"{city_leader} leads in all four areas" if others.empty else
            f"{city_leader} leads {len(AREAS) - len(others)} of the four areas; " + "; ".join(
                f"{b} leads the {a.split(':')[0].lower()} with {area_share.loc[a, b]:.0%}"
                for a, b in others.items()))
fig.update_layout(**{**LAYOUT, "margin": dict(l=290, r=30, t=40, b=130)}, height=470,
                  title=figure_title(
                      10, headline,
                      "Each brand's share of the reachable passes in each quarter around Charing "
                      "Cross on an average day. Blank: the brand has no station there."),
                  xaxis=dict(side="top", showline=False, ticks=""),
                  yaxis=dict(autorange="reversed", showline=False, ticks=""))
show(fig)

table_caption(6, "The brand ranking in each area, by share of the area's reachable passes")
display(pd.DataFrame({
    "Stations": count.sum(axis=1),
    "Ranking": [" · ".join(f"{k + 1}. {b} {v:.0%}" for k, (b, v) in
                           enumerate(area_share.loc[a][count.loc[a] > 0]
                                     .sort_values(ascending=False).items()))
                for a in area_share.index],
}, index=pd.Index(area_share.index, name="Area")))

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
# MAGIC - **Count each driver once.** Road counts can't follow a driver from one station to the
# MAGIC   next. With trip data, such as TomTom O/D Analysis, a brand's reachable passes can count
# MAGIC   every driver once across all its stations.
# MAGIC - **Check every access point.** Run the routing check of section 3 for the other stations
# MAGIC   of section 9, so the ranking and the brand split rest on checked access points, not the
# MAGIC   textbook rule.
# MAGIC - **Add more signals.** Competitors that drivers pass first, congestion, the share of trucks
# MAGIC   and the trend over the years all come from the same TomTom data.
# MAGIC - **Try another city.** Set `region` to `austin` or `losangeles` and enter your own sites.
# MAGIC   Drivers keep right there, so the near side switches over.
# MAGIC
# MAGIC Want this for whole countries, with more history, or as a ready ranking of your own candidate
# MAGIC list? Talk with our experts at
# MAGIC [TomTom.com/talk-with-an-expert](https://www.tomtom.com/talk-with-an-expert).

# Databricks notebook source
# MAGIC %md
# MAGIC # Setup for the reachable passes notebooks
# MAGIC
# MAGIC The reachable passes notebook runs this notebook first with `%run ./reachable_passes_setup`,
# MAGIC and the competitor analysis with `%run ../reachable-passes/reachable_passes_setup`.
# MAGIC It loads TomTom Traffic Stats and Traffic Volumes, defines the reachable passes model, and
# MAGIC works it out for the three example stations and for every fuel station within 5 km of Charing
# MAGIC Cross. Read it to see every step; the notebooks explain them.

# COMMAND ----------

import base64
import html
import urllib.request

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
dbutils.widgets.text("radius_km", "5", "Study area radius around the center, km (the London station list assumes 5)")
dbutils.widgets.text("sites", "", "Your own sites: name,lat,lon; name,lat,lon (empty: three London stations)")
dbutils.widgets.text("tomtom_api_key", "", "TomTom API key for TomTom map tiles (free; empty: CARTO tiles)")

stats = dbutils.widgets.get("stats_catalog") + ".traffic_stats_batch"
volumes = dbutils.widgets.get("volumes_catalog") + ".traffic_volumes"
region = dbutils.widgets.get("region")
vintage_year = int(dbutils.widgets.get("vintage_year"))
first_date = dbutils.widgets.get("first_date")
last_date = dbutils.widgets.get("last_date")
radius_km = float(dbutils.widgets.get("radius_km"))
own_sites = dbutils.widgets.get("sites").strip()
TOMTOM_KEY = dbutils.widgets.get("tomtom_api_key").strip()
if not TOMTOM_KEY:  # or from a Databricks secret, so the key isn't typed into the notebook
    try:
        TOMTOM_KEY = dbutils.secrets.get("tomtom", "api_key")
    except Exception:
        TOMTOM_KEY = ""
if not TOMTOM_KEY:
    print("No TomTom API key, so the maps use CARTO tiles. For TomTom Orbis tiles, see "
          "'TomTom maps with your own key' at the top of the notebook.")

CENTERS = {"london": (51.5074, -0.1278), "austin": (30.2672, -97.7431),
           "losangeles": (34.0522, -118.2437), "melbourne": (-37.8136, 144.9631)}
if region not in CENTERS:
    raise ValueError(f"Unknown region '{region}'. Use one of {', '.join(CENTERS)}.")
center_lat, center_lon = CENTERS[region]
# Drivers keep left in the UK and Australia, so there the near side, where a driver can pull
# straight in, is to the driver's left.
CITY = {"losangeles": "Los Angeles"}.get(region, region.title())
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

ATTRIBUTION = "© TomTom, © OpenStreetMap contributors"


def tile_index(lat, lon, z):
    """Web-map tile coordinates (fractional) of a point at zoom level z."""
    n = 2 ** z
    return ((lon + 180) / 360 * n,
            (1 - np.log(np.tan(np.radians(lat)) + 1 / np.cos(np.radians(lat))) / np.pi) / 2 * n)


def tile_corner(x, y, z):
    """Longitude and latitude of the top-left corner of tile (x, y) at zoom level z."""
    n = 2 ** z
    return x / n * 360 - 180, float(np.degrees(np.arctan(np.sinh(np.pi * (1 - 2 * y / n)))))


def tomtom_tiles(center_lat, center_lon, zoom, width_px, height_px, dark=False):
    """Download the TomTom Orbis map tiles that cover a map view, and return them as Plotly map
    layers: one image per tile, placed at its corners. The notebook fetches the tiles with your
    key and embeds the pictures, so the key never appears in the figure outputs."""
    z = min(int(np.ceil(zoom)), 22)
    # Plotly maps count 512 px per tile at each zoom level, the size of the tiles fetched here.
    half_x, half_y = width_px / 2 / 512 * 2 ** (z - zoom), height_px / 2 / 512 * 2 ** (z - zoom)
    cx, cy = tile_index(center_lat, center_lon, z)
    style = "street-dark" if dark else "street-light"
    layers = []
    for x in range(int(cx - half_x), int(cx + half_x) + 1):
        for y in range(int(cy - half_y), int(cy + half_y) + 1):
            request = urllib.request.Request(
                f"https://api.tomtom.com/maps/orbis/display/raster/tile/{z}/{x}/{y}"
                f"?apiVersion=2&style={style}&tileSize=512",
                headers={"TomTom-Api-Key": TOMTOM_KEY})
            with urllib.request.urlopen(request, timeout=30) as response:
                png = base64.b64encode(response.read()).decode()
            (west, north), (east, south) = tile_corner(x, y, z), tile_corner(x + 1, y + 1, z)
            layers.append(dict(sourcetype="image", source=f"data:image/png;base64,{png}",
                               coordinates=[[west, north], [east, north], [east, south],
                                            [west, south]], below="traces"))
    return layers


def map_view(center_lat, center_lon, zoom, dark=False, size_px=(600, 600)):
    """A Plotly map view. With a TomTom API key, its background is TomTom Orbis tiles fetched
    by the notebook. Without one, it uses the free CARTO tiles of OpenStreetMap data."""
    global TOMTOM_KEY
    view = dict(center=dict(lat=center_lat, lon=center_lon), zoom=zoom)
    if TOMTOM_KEY:
        try:
            return {**view, "style": "white-bg",
                    "layers": tomtom_tiles(center_lat, center_lon, zoom, *size_px, dark=dark)}
        except OSError as error:  # HTTPError, URLError and timeouts are all OSErrors
            # A revoked key, or one without the Map Display API, falls back to CARTO for every map.
            print(f"Could not download TomTom map tiles ({error}), so the maps use CARTO tiles. "
                  "Check that your key has the Map Display API.")
            TOMTOM_KEY = ""
    return {**view, "style": "carto-darkmatter" if dark else "carto-positron"}


def credit(fig, dark=False):
    """The map credit line, bottom right, when the background is TomTom tiles."""
    if TOMTOM_KEY:
        fig.add_annotation(x=1, y=0, xref="paper", yref="paper", xanchor="right", yanchor="bottom",
                           showarrow=False, text=ATTRIBUTION, bgcolor="rgba(255,255,255,0.8)",
                           font=dict(size=10, color="#191919"))


# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. The roads and their traffic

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
    """Local equirectangular meters around the study center. Good to a few meters over 10 km,
    which is all a side-of-the-road question needs."""
    return np.c_[(np.asarray(lon) - center_lon) * 111_320 * np.cos(LAT0),
                 (np.asarray(lat) - center_lat) * 110_540]


def to_lonlat(xy):
    xy = np.atleast_2d(xy)
    return np.c_[center_lon + xy[:, 0] / (111_320 * np.cos(LAT0)), center_lat + xy[:, 1] / 110_540]


def project(wkt):
    return shapely.transform(shapely.from_wkt(wkt), lambda c: to_meters(c[:, 0], c[:, 1]))


directions["line"] = project(directions.geometry_wkt.to_numpy())
traffic["line"] = project(traffic.geometry_wkt.to_numpy())

# A road is two-way when another direction runs the same line backwards. This is settled before
# the traffic counts are joined: a reverse direction with no count still makes the road two-way.
ends = np.array([[l.coords[0], l.coords[-1]] for l in directions.line]).round(0)
keys = [tuple(e.ravel()) for e in ends]
reverse = {tuple(np.r_[e[1], e[0]]) for e in ends}
shared = directions.new_segment_id.map(directions.new_segment_id.value_counts()) > 1
directions["two_way"] = np.array([k in reverse for k in keys]) | shared.to_numpy()

# Traffic Volumes counts each driving direction on its own, under the same ID as the Traffic Stats
# direction, so each direction takes its own count by ID. Matching by location instead could give
# a direction the count of the opposite direction, which runs along the same line. Directions with
# no count stay, so the frontage can still find a station's own road; `frontage` drops them after.
directions["segment_id"] = directions.dseg_id.astype(str)
directions = directions.merge(
    traffic[["segment_id", "aadt", "aadt_by_day_hour"]].astype({"segment_id": str}),
    on="segment_id", how="left").reset_index(drop=True)
counted = directions.aadt > 0
print(f"{counted.sum():,} road directions with a traffic estimate within {radius_km:g} km "
      f"of the center of {CITY}, {directions.two_way[counted].mean():.0%} of them on two-way roads.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. The model
# MAGIC
# MAGIC Reachable passes = vehicles × side weight × turn-in rate, for the driving directions that pass
# MAGIC the station's access point. The constants below are the knobs to tune.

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
    # A direction with no traffic estimate is unknown, not zero, and no other road stands in for
    # it. With no estimate on either side, the station is left out.
    near = near[near.aadt > 0].copy()
    if near.empty:
        return near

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
# MAGIC ## 3. The three example stations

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
    parts = [p for p in own_sites.split(";") if p.strip()]
    if len(parts) > len(SITE_COLORS):
        print(f"The notebooks compare up to {len(SITE_COLORS)} sites, so only the first "
              f"{len(SITE_COLORS)} are used: {', '.join(parts[len(SITE_COLORS):])} left out.")
    sites = []
    for i, part in enumerate(parts[:len(SITE_COLORS)]):
        fields = [x.strip() for x in part.split(",")]
        if len(fields) != 3:
            raise ValueError(f"Cannot read the site '{part.strip()}'. Enter each site as "
                             "name,lat,lon and separate sites with ';'.")
        name, lat, lon = fields
        if name in [s["site"] for s in sites]:
            raise ValueError(f"Two sites are called '{name}'. Give each site its own name.")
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
        print(f"{s['site']}: no traffic estimate for the road within {SNAP_M} m of its access point, so it is skipped.")
        continue
    s["lon"], s["lat"] = to_lonlat(s["xy"])[0]
    s["street"] = f.sort_values("distance_m").street_name.iloc[0] or "unnamed road"
    fronts.append(f.assign(site=s["site"]))
sites = [s for s in sites if "street" in s]
if not fronts:
    raise ValueError(f"None of the sites is within {SNAP_M} m of a road with traffic. Move each "
                     "pin onto the site's access point.")
front = pd.concat(fronts, ignore_index=True)
COLOR = {s["site"]: s["color"] for s in sites}
NAMES = [s["site"] for s in sites]

summary = (front.groupby("site", sort=False)
           .agg(passing=("vehicles", "sum"), reachable=("reachable", "sum"))
           .reindex(NAMES))
# What the textbook rule gives without the routing check: the side of the road from the pin.
summary["rule"] = [frontage(s["xy"], s["lot_xy"]).reachable.sum() for s in sites]
summary["share"] = summary.reachable / summary.passing
summary["street"] = [s["street"] for s in sites]
summary["address"] = [s["address"] for s in sites]

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Every fuel station within 5 km of Charing Cross

# COMMAND ----------

# Every fuel station within 5 km of Charing Cross, from a TomTom Search API search in December
# 2026, from north to south: brand (checked against public fuel-price listings and named by
# letter), the pin on the map and the access point. The letters keep brand names out of the
# charts; they do not hide the brands, because the stations are real places, three of them the
# named example stations above.
BRAND_STATIONS = pd.DataFrame([
    ("Brand A", 51.550272, -0.108772, 51.55017, -0.10899),
    ("Brand A", 51.546378, -0.127016, 51.54642, -0.12671),
    ("Brand B", 51.545593, -0.133332, 51.54568, -0.13355),
    ("Brand A", 51.540713, -0.102411, 51.54069, -0.10271),
    ("Brand B", 51.537904, -0.116708, 51.53792, -0.11651),
    ("Brand D", 51.532344, -0.172200, 51.53247, -0.17193),
    ("Brand C", 51.529331, -0.094891, 51.52910, -0.09504),
    ("Brand B", 51.528273, -0.182149, 51.52812, -0.18193),
    ("Brand A", 51.525343, -0.088958, 51.52550, -0.08900),
    ("Brand B", 51.522813, -0.174446, 51.52291, -0.17428),
    ("Brand E", 51.522288, -0.064108, 51.52230, -0.06434),
    ("Brand B", 51.521993, -0.159528, 51.52185, -0.15947),
    ("Brand A", 51.520322, -0.191397, 51.52041, -0.19125),
    ("Brand A", 51.517999, -0.065436, 51.51780, -0.06528),
    ("Brand A", 51.510677, -0.183955, 51.51048, -0.18392),
    ("Brand C", 51.509503, -0.063774, 51.50932, -0.06377),
    ("Brand H", 51.509177, -0.061043, 51.50937, -0.06095),
    ("Brand B", 51.508844, -0.154480, 51.50877, -0.15465),
    ("Brand A", 51.503389, -0.095570, 51.50339, -0.09579),
    ("Brand B", 51.494411, -0.090823, 51.49422, -0.09082),
    ("Brand A", 51.492581, -0.150610, 51.49272, -0.15094),
    ("Brand A", 51.492555, -0.059811, 51.49242, -0.05976),
    ("Brand G", 51.492426, -0.166495, 51.49254, -0.16638),
    ("Brand D", 51.492423, -0.137105, 51.49238, -0.13716),
    ("Brand A", 51.491714, -0.179417, 51.49160, -0.17928),
    ("Brand C", 51.490779, -0.111368, 51.49077, -0.11109),
    ("Brand F", 51.489942, -0.076084, 51.49013, -0.07650),
    ("Brand A", 51.485272, -0.136322, 51.48528, -0.13633),
    ("Brand E", 51.483406, -0.069283, 51.48341, -0.06949),
    ("Brand B", 51.482816, -0.185811, 51.48294, -0.18603),
    ("Brand I", 51.481097, -0.094670, 51.48110, -0.09438),
    ("Brand A", 51.480353, -0.182364, 51.48030, -0.18253),
    ("Brand A", 51.478411, -0.148357, 51.47840, -0.14861),
    ("Brand C", 51.468919, -0.142841, 51.46880, -0.14273),
], columns=["brand", "pin_lat", "pin_lon", "lat", "lon"])
BRAND_STATIONS.insert(1, "label", [f"Station {i}" for i in range(1, len(BRAND_STATIONS) + 1)])


legs = pd.DataFrame(columns=["station", "brand", "reachable"])
if region == "london":  # the station list is for London
    legs = []
    for _, st in BRAND_STATIONS.iterrows():
        xy = to_meters([st.lon], [st.lat])[0]
        f = frontage(xy, to_meters([st.pin_lon], [st.pin_lat])[0], None)
        if f.empty:
            print(f"{st.label}: no traffic estimate for the road within {SNAP_M} m of its access point, so it is left out.")
            continue
        legs.append(f.assign(brand=st.brand, station=st.label, station_x=xy[0], station_y=xy[1]))
    legs = pd.concat(legs, ignore_index=True)
    # A station with no traffic estimate is unknown, not zero, so it leaves the comparison.
    BRAND_STATIONS = BRAND_STATIONS[BRAND_STATIONS.label.isin(legs.station)].reset_index(drop=True)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Hourly profiles

# COMMAND ----------

def hour_shares(by_day_hour, aadt):
    """Each hour's share of the day's traffic. A road without an hourly profile gets a flat one."""
    return np.asarray(by_day_hour, dtype=float) / max(aadt, 1) if by_day_hour is not None \
        else np.full(168, 1 / 24)

# Databricks notebook source
# MAGIC %md
# MAGIC # Site selection: Reachable passes
# MAGIC
# MAGIC *The feature you choose matters more than the chart you draw.*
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
# MAGIC Anyone can turn traffic data into numbers and charts that look convincing. The hard part is
# MAGIC choosing the feature that answers your question. This notebook builds that feature for fuel
# MAGIC retail: **reachable passes**, the drivers who can actually turn in. It works it out for three
# MAGIC real stations in central London, tests how sure the result is, and ends by ranking every fuel
# MAGIC station within 5 km of Charing Cross two ways: by reachable passes, and by the traffic within
# MAGIC 250 m, a common first try. The two rankings tell different stories. Every step is
# MAGIC a few lines of code that you can read and change.
# MAGIC
# MAGIC The [competitor analysis](../competitor-analysis/) use case uses the same feature to compare the
# MAGIC fuel brands of central London, hour by hour, on weekdays and weekends, and area by area.
# MAGIC
# MAGIC | Question | Source |
# MAGIC |---|---|
# MAGIC | Which roads pass the station, in which direction? | TomTom Traffic Stats, which stores each driving direction of a road as its own segment |
# MAGIC | How many vehicles pass, in each hour of the week? | TomTom Traffic Volumes |
# MAGIC | Where do drivers turn in? | The station's access point from the TomTom Search API, checked with the TomTom Routing API. The results are written into the notebook, so you need no API key for them. |
# MAGIC | What does the area look like? | TomTom Orbis map tiles, with your own free TomTom API key (see below). Without a key, OpenStreetMap data on CARTO's free tiles. |
# MAGIC
# MAGIC **What you need.** Two free samples on Databricks Marketplace: TomTom Traffic Stats and TomTom
# MAGIC Traffic Volumes. The insurance use cases use the same samples. The stations are in London, so
# MAGIC for another region, enter your own sites in the `sites` widget.
# MAGIC
# MAGIC **TomTom maps with your own key.** The maps can show TomTom Orbis map tiles. You need a free
# MAGIC TomTom API key:
# MAGIC
# MAGIC 1. Sign in at [developer.tomtom.com](https://developer.tomtom.com) and create a key with the
# MAGIC    **Map Display API**.
# MAGIC 2. Store it as a Databricks secret, so it never appears in the notebook. With the
# MAGIC    [Databricks CLI](https://docs.databricks.com/dev-tools/cli/):
# MAGIC    `databricks secrets create-scope tomtom`, then
# MAGIC    `databricks secrets put-secret tomtom api_key` and paste the key when asked. Or type the key
# MAGIC    into the `tomtom_api_key` widget at the top of the notebook.
# MAGIC 3. Run the notebook. It downloads the tiles it needs with your key and embeds them as pictures,
# MAGIC    so the key is not in the figure outputs and you can share a run safely.
# MAGIC
# MAGIC Without a key, the maps show OpenStreetMap data on CARTO's free tiles.

# COMMAND ----------

# MAGIC %pip install h3==4.5.0 shapely==2.1.2 plotly==5.24.1

# COMMAND ----------

# MAGIC %md
# MAGIC The setup notebook loads the data, defines the model and works it out for every station. The
# MAGIC competitor analysis use case shares it, so the numbers always match. Open
# MAGIC `reachable_passes_setup` to read the code of each step below.

# COMMAND ----------

# MAGIC %run ./reachable_passes_setup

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

# MAGIC %md
# MAGIC ## 2. The model
# MAGIC
# MAGIC **Which traffic counts.** Reachable passes uses no catchment: no radius, no drive time, no
# MAGIC isochrone. It counts only the vehicles that drive past the station's driveway, on the road the
# MAGIC station faces. In practice:
# MAGIC
# MAGIC - Start at the station's **access point**, where drivers turn in (section 3).
# MAGIC - Take the nearest road within **60 m** of it. Service roads don't count, because next to a
# MAGIC   station they are usually its own forecourt lane.
# MAGIC - Keep only that road: the same street name, or the same road class if it has no name. Side
# MAGIC   streets and parallel roads drop out, even when they are close.
# MAGIC - Keep at most two driving directions: the nearest one on each side of the road. These are the
# MAGIC   drivers who pass the driveway at that moment. A driver who would need to leave their route
# MAGIC   to get there is not a pass.
# MAGIC
# MAGIC A station with no road within 60 m has no estimate. It is left out, not counted as zero.
# MAGIC
# MAGIC For each of those driving directions, the notebook multiplies three numbers:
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
# MAGIC not a sales forecast. The weights are reasoned guesses, not fitted values, so section 7 tests
# MAGIC how much the ranking depends on them.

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
# MAGIC from a busy road, with a wall in between and the driveway around the corner on a side street.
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
# MAGIC
# MAGIC One caveat for the divided road. At Esso Park Lane, the 100 vehicles are only those on the
# MAGIC southbound roadway. The northbound roadway, the drivers who would need a U-turn, has no segment
# MAGIC in the sample data near the station. Counted in, it would roughly double the passing traffic
# MAGIC and halve the share that can turn in. The reachable passes stay the same.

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
# MAGIC Figure 3 shows why the stations differ. It zooms in on each one, on a map
# MAGIC background. The big dot is the access point. Each colored line is one driving direction of the
# MAGIC road, and the small dot at its end shows where that traffic is heading. Traffic on a line in
# MAGIC the station's color can pull straight in. Traffic on a gray line can only get there with a
# MAGIC U-turn or a detour. Hover over a line to see its numbers.

# COMMAND ----------

VIEW_M = 180  # half the width of each close-up, in meters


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
credit(fig)
show(fig)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Why not just count the traffic within 250 m?
# MAGIC
# MAGIC A common first try at this question is simple: draw a 250 m circle around each station and add
# MAGIC up the daily traffic on every road inside it. It takes five lines of code, and it is wrong in
# MAGIC ways that matter. It counts drivers who can't turn in: the far roadway of a divided road, the
# MAGIC busy road behind a wall, the side streets and the road 200 m away. It counts both directions of
# MAGIC every road in full. And it counts a road many times when the road is stored as many short
# MAGIC pieces, so a station near a junction scores higher than one on a long, plain stretch of road.
# MAGIC
# MAGIC To see how much this changes the answer, the notebook ranks every fuel station within 5 km of
# MAGIC Charing Cross both ways. A TomTom Search API search finds 35. One has no access point, and
# MAGIC three have no road with a traffic estimate within 60 m of theirs: the model knows nothing
# MAGIC about them, and a zero would be wrong. That leaves 31 stations, numbered from north to south.
# MAGIC The setup notebook prints the numbers of the stations it leaves out. Every station here uses
# MAGIC the textbook side rule, even the three of section 3, so all stations are measured the same
# MAGIC way.
# MAGIC
# MAGIC Figure 4 compares the two rankings, and Table 3 lists every station.

# COMMAND ----------

if region != "london":
    dbutils.notebook.exit("This section uses London stations; set region to london.")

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
                      4, f"{faller.label} ranks {faller.rank_250m} by the traffic within 250 m, "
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

table_caption(3, f"Every fuel station within 5 km of Charing Cross, ranked by reachable passes "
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
# MAGIC The two methods share most of their top 10, but a high rank in the circle count is no
# MAGIC guarantee, as the station in the headline of Figure 4 shows. A station beside a junction, or
# MAGIC next to a busy road it can't be reached from, scores well in the 250 m circle and falls once
# MAGIC only the drivers who can turn in count. Same data, same stations, a different answer: the
# MAGIC feature decides the ranking.
# MAGIC
# MAGIC Look at the bottom of the reachable passes column too. A station whose access point faces a
# MAGIC quiet side street drops far down, even with a main road a few meters away. That can be right,
# MAGIC when the driveway really is around the corner, or it can be a wrong access point. Only a check
# MAGIC like the one in section 3 can tell, which is why that check comes first.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. How sure is the ranking?
# MAGIC
# MAGIC A ranking is only worth acting on if you know how much it could move. The model has three
# MAGIC weights that nobody has fitted: the weight for turning across traffic and the two turn-in
# MAGIC parameters. And Traffic Volumes is itself an estimate for each road direction. So the
# MAGIC notebook draws 10,000 plausible versions of the model. Each draw picks new weights and moves
# MAGIC the traffic of every road direction up or down by about 20%. Then it ranks the 31 stations
# MAGIC again.
# MAGIC
# MAGIC This test needs stations that differ. For the three stations of section 3 it would prove
# MAGIC nothing: they all face main roads of the same class, so new weights scale all three by the
# MAGIC same factor and their order can't change. The 31 stations face many kinds of road.
# MAGIC
# MAGIC Figure 5 shows each station's rank with the default weights, and the ranks it takes in 80%
# MAGIC of the draws. The number on the right is how often the station makes the top 10. That is the
# MAGIC number a site analyst cares about: is this station clearly in, clearly out, or on the edge?
# MAGIC Table 4 gives the same numbers.

# COMMAND ----------

DRAWS = 10_000
rng = np.random.default_rng(7)
across = rng.uniform(0.1, 0.5, DRAWS)              # across-traffic weight
base = rng.uniform(0.03, 0.07, DRAWS)              # turn-in rate on a freeway
slope = rng.uniform(0.0, 0.10, DRAWS)              # extra turn-in rate on a local road
leg_ids, unique_ids = pd.factorize(legs.segment_id, sort=False)
noise = rng.lognormal(0, 0.2, (len(unique_ids), DRAWS))[leg_ids]  # shared error per road direction

w = legs.side_weight.to_numpy()[:, None]
weight = np.where(w == 0, 0.0, np.where(w < 1, across, 1.0))
rate = base + slope * legs.frc.to_numpy()[:, None] / 7
per_leg = legs.aadt.to_numpy()[:, None] * noise * weight * rate
order_ = compare.sort_values("rank_reachable").label.tolist()
matrix = np.zeros((len(order_), DRAWS))
np.add.at(matrix, legs.station.map({st: i for i, st in enumerate(order_)}).to_numpy(), per_leg)
ranks = (-matrix).argsort(axis=0).argsort(axis=0) + 1  # rank of each station in each draw
in_top10 = (ranks <= 10).mean(axis=1)
lo, hi = np.percentile(ranks, [10, 90], axis=1)
default_rank = compare.set_index("label").rank_reachable.reindex(order_).to_numpy()

EDGE = "#6a4ce2"
on_edge = (in_top10 > 0.1) & (in_top10 < 0.9)
fig = go.Figure()
for k, st in enumerate(order_):
    color = EDGE if on_edge[k] else "#191919" if in_top10[k] >= 0.9 else "#8a8a8a"
    fig.add_trace(go.Scatter(x=[lo[k], hi[k]], y=[st, st], mode="lines", hoverinfo="skip",
                             line=dict(color=rgba(color, 0.3), width=8)))
    fig.add_trace(go.Scatter(
        x=[default_rank[k]], y=[st], mode="markers",
        marker=dict(size=9, color=color, line=dict(color="#ffffff", width=1)),
        hovertemplate=f"{st}<br>Rank {default_rank[k]} with the default weights<br>Ranks "
                      f"{lo[k]:.0f} to {hi[k]:.0f} in 80% of draws<br>In the top 10 in "
                      f"{in_top10[k]:.0%} of draws<extra></extra>"))
    fig.add_annotation(x=1.0, xref="paper", y=st, xanchor="left", showarrow=False,
                       font=dict(size=11, color=color),
                       text=f"  {in_top10[k]:.0%}")
fig.add_vline(x=10.5, line=dict(color=MUTED, width=1, dash="dot"))
fig.add_annotation(x=10.5, y=0, yref="paper", yanchor="top", xanchor="right", showarrow=False,
                   font=dict(size=12, color=MUTED), text="← top 10 ")
sure, edge = int((in_top10 >= 0.9).sum()), int(on_edge.sum())
fig.update_layout(**{**LAYOUT, "margin": dict(l=110, r=70, t=40, b=170)}, height=820,
                  title=figure_title(
                      5, f"{sure} {'station makes' if sure == 1 else 'stations make'} the top 10 in "
                         f"at least 90% of 10,000 model variations; {edge} "
                         f"{'is' if edge == 1 else 'are'} on the edge",
                      "Dot: rank by reachable passes with the default weights. Bar: the ranks "
                      "that cover 80% of the draws. Right: how often the station makes the top "
                      "10.<br>Each draw picks new weights and moves every road direction's "
                      "traffic by about 20%."),
                  xaxis=dict(title="Rank by reachable passes", range=[0.5, len(order_) + 0.5],
                             tickvals=[1, 5, 10, 15, 20, 25, 30], side="top"),
                  yaxis=dict(autorange="reversed", tickfont=dict(size=11)))
show(fig)

table_caption(4, "How sure the ranking is: each station's rank over 10,000 model variations")
display(pd.DataFrame({
    "Rank, default weights": default_rank,
    "Rank range in 80% of draws": [f"{a:.0f} to {b:.0f}" for a, b in zip(lo, hi)],
    "In the top 10": [f"{p:.0%}" for p in in_top10]}, index=pd.Index(order_, name="Station")))

# COMMAND ----------

# MAGIC %md
# MAGIC ## What we found
# MAGIC
# MAGIC - **Passing traffic is not reachable traffic.** At the three stations, only a few of every
# MAGIC   100 passing vehicles are a real chance to sell fuel. The road layout decides most of the
# MAGIC   gap.
# MAGIC - **The access point comes first.** The wrong road, or a service road, changes the answer more
# MAGIC   than any weight in the model. The routing check took about a fifth off the textbook result at
# MAGIC   two of the three stations.
# MAGIC - **The feature decides the ranking.** A circle count finds most of the busiest stations, but
# MAGIC   it puts one station 21 places too high. Same data, same stations, a different answer.
# MAGIC - **A number is not an answer until you know how sure it is.** Over 10,000 plausible versions
# MAGIC   of the model, some stations stay in the top 10 almost every time and others are on the
# MAGIC   edge. That tells you which results to act on and which to check first.
# MAGIC
# MAGIC All of this comes from a model with reasoned weights and unchecked access points, so read it
# MAGIC as a demonstration of the method, not a verdict on any station.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Where to take it next
# MAGIC
# MAGIC - **Compare the competitors.** The [competitor analysis](../competitor-analysis/) use case uses
# MAGIC   reachable passes to compare the fuel brands of central London by hour, by day type and by area.
# MAGIC - **Compare your own candidates.** Enter up to three in the `sites` widget as
# MAGIC   `name,lat,lon; name,lat,lon` and run the notebook again. Sections 4 and 5 then show your
# MAGIC   sites in place of the three stations; sections 6 and 7 still rank the London stations.
# MAGIC - **Tune the model.** The side weights and turn-in rates are constants in section 2 of the
# MAGIC   setup notebook. With your own station sales, you can fit them instead of choosing them.
# MAGIC - **Check every access point.** Run the routing check of section 3 for every station of
# MAGIC   section 6, so the ranking rests on checked access points, not the textbook rule.
# MAGIC - **Add more signals.** Competitors that drivers pass first, congestion, the share of trucks
# MAGIC   and the trend over the years all come from the same TomTom data.
# MAGIC - **Try another city.** Set `region` to `austin`, `losangeles` or `melbourne` and enter your
# MAGIC   own sites. In Austin and Los Angeles, drivers keep right, so the near side switches over.
# MAGIC
# MAGIC Want this for whole countries, with more history, or as a ready ranking of your own candidate
# MAGIC list? Talk with our experts at
# MAGIC [TomTom.com/talk-with-an-expert](https://www.tomtom.com/talk-with-an-expert).

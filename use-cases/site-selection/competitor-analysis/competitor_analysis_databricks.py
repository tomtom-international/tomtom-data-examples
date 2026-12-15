# Databricks notebook source
# MAGIC %md
# MAGIC # Site selection: Competitor analysis
# MAGIC
# MAGIC *Who gets the drivers who can turn in: by hour, by day type and by area.*
# MAGIC
# MAGIC > **An illustrative example, not a business case.** This notebook runs on free sample data, and
# MAGIC > the model is not calibrated: its weights are reasoned guesses, not fitted to station sales. The
# MAGIC > numbers show how the method works. They say nothing about how any real station or brand
# MAGIC > performs. The access points come straight from the TomTom Search API and are not validated, on
# MAGIC > purpose: this is an academic example.
# MAGIC
# MAGIC The [reachable passes](../reachable-passes/) use case builds **reachable passes**: the drivers who pass a
# MAGIC fuel station's driveway and can turn in, a better feature for site selection than the traffic
# MAGIC nearby. This notebook puts that feature to work on the question every retailer asks next: how do
# MAGIC we compare with the competition?
# MAGIC
# MAGIC It looks at every fuel station within 5 km of Charing Cross: 9 brands, named Brand A to Brand I
# MAGIC to keep brand names out of a comparison between competitors. The letters don't hide the
# MAGIC brands: the stations are real places, and Figure 1 names three of them. It shows when the drivers come, how they split
# MAGIC between the brands on weekdays and on weekends, how that changes across four areas of central
# MAGIC London, and, on an animated map, which stations light up hour by hour.
# MAGIC
# MAGIC **What you need.** The same two free samples on Databricks Marketplace: TomTom Traffic Stats and
# MAGIC TomTom Traffic Volumes.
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
# MAGIC The setup notebook of the reachable passes use case loads the data, defines the model and works
# MAGIC it out for every station. Both use cases share it, so the numbers always match. Import the
# MAGIC `reachable-passes` folder next to this one, then open `reachable_passes_setup` to read the code
# MAGIC of each step below.

# COMMAND ----------

# MAGIC %run ../reachable-passes/reachable_passes_setup

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. When the drivers come
# MAGIC
# MAGIC Traffic Volumes estimates the traffic for each of the 168 hours of an average week, so
# MAGIC reachable passes can be split by hour too. Figure 1 starts with the three example stations of
# MAGIC the reachable passes notebook, on an average weekday. A site with a strong morning peak needs staff and
# MAGIC stock at different times from one with an evening peak. The rest of this notebook does the
# MAGIC same for every station and brand.

# COMMAND ----------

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
                      1, f"{label(star)} peaks at {peak:02d}:00 on weekdays",
                      "Reachable passes per hour on an average weekday. A weekend day brings "
                      f"{ratio:.0%} of a weekday's reachable passes."),
                  xaxis=dict(title="Hour of day, local time", tickvals=[0, 6, 9, 12, 15, 18, 21],
                             ticktext=["00:00", "06:00", "09:00", "12:00", "15:00", "18:00",
                                       "21:00"], range=[-0.5, 25.5]),
                  yaxis=dict(title="Reachable passes per hour", rangemode="tozero"))
show(fig)

# COMMAND ----------

if region != "london":
    dbutils.notebook.exit("This notebook uses London stations; set region to london.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Who gets the drivers, on weekdays and on weekends
# MAGIC
# MAGIC Now every fuel station within 5 km of Charing Cross: 31 stations of 9 brands, the same
# MAGIC stations the reachable passes notebook ranks. How do the drivers who can turn in split between the
# MAGIC brands, and how does that split move through the day? A brand's share of reachable passes can
# MAGIC be larger than its share of stations, when its stations sit on busier roads, or on roads that
# MAGIC are busy at different hours.
# MAGIC
# MAGIC Linking each station to the right brand takes care. Many London stations carry the name of the
# MAGIC company that runs them, or of the shop on the forecourt, not the name of the fuel brand. One
# MAGIC operator can run stations of several brands, and a station can change brand. We checked every
# MAGIC station against public fuel-price listings and fixed 9 of the 35 brands that the Search API
# MAGIC gives: 8 stations were listed under the brand of the shop on the forecourt, not the brand of the
# MAGIC fuel, and one under another brand.
# MAGIC
# MAGIC A brand's total should count each driver once: a driver who passes two Brand A stations on the
# MAGIC way to work is one chance to sell fuel, not two. Where two stations of the same brand sit on
# MAGIC the same road less than 2 km apart, the notebook counts the drivers heading the same way only
# MAGIC once. Road counts can't see a driver who passes stations on two different roads; for that you
# MAGIC need trip data, such as TomTom O/D Analysis.
# MAGIC
# MAGIC Weekdays and weekends may differ. On a weekday, commuting sets the pattern. On weekends,
# MAGIC shopping and leisure trips take over, at other hours and on other roads. A brand whose
# MAGIC stations sit on commuter routes could win the weekday and lose the weekend. Figure 2 tests
# MAGIC this. Traffic Volumes gives an average week of 168 hours, estimated over the whole period of
# MAGIC the data, so an average weekday is the mean of Monday to Friday over that period, and an
# MAGIC average weekend day the mean of Saturday and Sunday.
# MAGIC
# MAGIC Figure 2 shows the reachable passes per hour on an average weekday and on an average weekend
# MAGIC day, stacked by brand, on the same scale. The height of the stack shows when the drivers come;
# MAGIC the bands show how they split between the brands. To keep the colors readable, the brands with
# MAGIC one station each share one gray band. Table 1 gives each brand's share on both.

# COMMAND ----------

STREAM_KM = 2.0  # same road, same direction, stations closer than this: the same drivers


def one_count_per_stream(legs):
    """Each brand's road directions with every stream of traffic counted once. Two directions
    are one stream when they have the same brand and road name, head the same way (within 30°)
    and pass stations less than STREAM_KM apart. The larger count stays. An unnamed road can't be
    told apart from another unnamed road, so its directions are never merged."""
    # ponytail: road counts can't link trips, so a driver who passes two stations on different
    # roads still counts twice; trip (origin-destination) data would remove that too.
    kept = []
    road = legs.street_name.fillna("unnamed " + legs.segment_id.astype(str))
    for _, group in legs.assign(road=road).sort_values("reachable", ascending=False).groupby(
            ["brand", "road"], sort=False):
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

# Each brand's reachable passes per hour of the average week, then averaged over the weekdays
# (Monday to Friday) and over the weekend days (Saturday and Sunday).
DAYS = {"weekday": slice(0, 5), "weekend day": slice(5, 7)}
week_by_brand = {
    b: np.sum([r.reachable * hour_shares(r.aadt_by_day_hour, r.aadt)
               for _, r in network[network.brand == b].iterrows()], axis=0).reshape(7, 24)
    for b in BRANDS if unique[b] > 0}
hourly = {k: pd.DataFrame({b: w[d].mean(axis=0) for b, w in week_by_brand.items()})
          for k, d in DAYS.items()}

# Brands with one station share a band, so the figure needs no more than six colors.
single = [b for b in week_by_brand if stations[b] == 1]
OTHER = ", ".join(single[:-1]) + " and " + single[-1] if len(single) > 1 else "".join(single)
groups = {b: OTHER if b in single else b for b in week_by_brand}
banded = {k: h.T.groupby(groups, sort=False).sum().T for k, h in hourly.items()}
# Brand colors for the comparison, apart from the real brand colors used for the three stations.
BAND_COLORS = {"Brand A": "#6a4ce2", "Brand B": "#f2a600", "Brand C": "#0097a7",
               "Brand D": "#c2185b", "Brand E": "#ee7fac", OTHER: GRAY}  # checked as a set

# The story: the named brand whose share of the day changes most on weekends, and the brand
# whose share of the drivers most exceeds its share of the stations.
day_share = {k: h.sum() / h.sum().sum() for k, h in hourly.items()}
named = [b for b in banded["weekday"] if b != OTHER]
shift = (day_share["weekend day"] - day_share["weekday"])[named]
mover = shift.abs().idxmax()
station_share = stations / stations.sum()
over = (day_share["weekday"] - station_share)[[b for b in named if stations[b] > 1]].idxmax()
a, b_ = day_share["weekday"][mover], day_share["weekend day"][mover]
total = {k: h.sum(axis=1) for k, h in hourly.items()}
peak = {k: int(t.idxmax()) for k, t in total.items()}
weekend_ratio = total["weekend day"].sum() / total["weekday"].sum()
headline = (f"Drivers who can turn in peak at {peak['weekday']:02d}:00 on a weekday and "
            f"{peak['weekend day']:02d}:00 on a weekend day, " +
            ("but the brand split hardly moves" if abs(b_ - a) < 0.02 else
             f"and {mover}'s share {'rises' if b_ > a else 'falls'} from {a:.0%} to {b_:.0%}"))

order = [b for b in banded["weekday"].sum().sort_values(ascending=False).index if b != OTHER]
order += [OTHER] if OTHER in banded["weekday"] else []  # biggest brand at the bottom, gray on top
fig = make_subplots(rows=1, cols=2, shared_yaxes=True, horizontal_spacing=0.04,
                    subplot_titles=["<b>Average weekday</b>", "<b>Average weekend day</b>"])
for col, k in enumerate(DAYS, 1):
    for brand in order:
        fig.add_trace(go.Scatter(
            x=list(range(24)), y=banded[k][brand], mode="lines", stackgroup=k,
            line=dict(color="#ffffff", width=1.5), fillcolor=BAND_COLORS.get(brand, GRAY),
            name=brand, legendgroup=brand, showlegend=col == 1,
            hovertemplate=f"{brand}<br>%{{x}}:00 · %{{y:,.0f}} reachable passes on an "
                          f"average {k}<extra></extra>"), row=1, col=col)
    # Mark the busiest hour of the day; the legend names the brands.
    fig.add_annotation(x=peak[k], y=total[k][peak[k]], ax=0, ay=-24, arrowhead=0, row=1, col=col,
                       arrowcolor="#191919", font=dict(size=12),
                       text=f"peak {peak[k]:02d}:00 · {total[k][peak[k]]:,.0f}")
fig.update_layout(**{**LAYOUT, "margin": dict(l=60, r=290, t=60, b=190), "showlegend": True},
                  height=600, legend=dict(traceorder="reversed", x=1.01, y=1),
                  title=figure_title(
                      2, headline,
                      f"Reachable passes per hour at the {stations.sum()} fuel stations within 5 km "
                      "of Charing Cross, by brand, each stream of traffic counted once per brand. "
                      f"A weekend day brings {weekend_ratio:.0%} of a weekday's.<br>{'On both' if abs(b_ - a) < 0.02 else 'On a weekday'}, "
                      f"{over} gets about {day_share['weekday'][over]:.0%} of the drivers who can "
                      f"turn in, with {station_share[over]:.0%} of the stations. Table 1 lists "
                      "every brand."))
fig.update_xaxes(tickvals=[0, 6, 12, 18], ticktext=["00:00", "06:00", "12:00", "18:00"],
                 range=[0, 23], title="Hour of day, local time")
fig.update_yaxes(rangemode="tozero")
fig.update_yaxes(title="Reachable passes per hour", row=1, col=1)
show(fig)

table_caption(1, "Every fuel brand within 5 km of Charing Cross on an average weekday and an "
                 "average weekend day, each stream of traffic counted once per brand")
brand_table = pd.DataFrame({"Stations": stations,
                            "Share of stations": station_share.map("{:.0%}".format)},
                           index=pd.Index(BRANDS, name="Brand"))
for k, h in hourly.items():
    day = h.sum().reindex(BRANDS, fill_value=0)
    brand_table[f"Reachable passes, {k}"] = day.map("{:,.0f}".format)
    brand_table[f"Share, {k}"] = (day / day.sum()).map("{:.0%}".format)
twice = (naive - unique).clip(lower=0).round()
if twice.sum() > 0:
    brand_table["Counted twice if you add up stations"] = twice.map("{:,.0f}".format)
else:
    print(f"No two stations of the same brand share a stream of traffic within {STREAM_KM:g} km, "
          "so counting each stream once changes nothing here. Drivers who pass two stations on "
          "different roads can still count twice.")
display(brand_table)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Area by area
# MAGIC
# MAGIC The city total hides local patterns. Next, the notebook splits the stations into four areas
# MAGIC around Charing Cross, one per compass quarter. Areas this size hold 6 to 10 stations each. A
# MAGIC single neighborhood would hold one or two, and its "ranking" would only say which station
# MAGIC happens to be there. For a ranking per neighborhood, widen the study area so that each
# MAGIC neighborhood holds enough stations.
# MAGIC
# MAGIC Figure 3 repeats Figure 2 for each area: one row per area, the weekday on the left and the
# MAGIC weekend day on the right. The two charts of a row share a scale, so you can compare a
# MAGIC weekday with a weekend day in the same area. Each row has its own scale, so read the shape and
# MAGIC the split, not the height, across rows.

# COMMAND ----------

AREAS = {"NW": "North-west: Marylebone, Paddington", "NE": "North-east: Islington, the City, Whitechapel",
         "SW": "South-west: Pimlico, Chelsea, Battersea", "SE": "South-east: Southwark, Kennington"}
station_xy = to_meters(BRAND_STATIONS.lon, BRAND_STATIONS.lat)  # meters from Charing Cross
area_of = dict(zip(BRAND_STATIONS.label, [AREAS[("N" if y >= 0 else "S") + ("E" if x >= 0 else "W")]
                                          for x, y in station_xy]))

# Each stream of traffic counts once per brand within each area. A stream that passes stations of
# one brand in two areas counts in both, so no area loses it to the other.
area_network = pd.concat([one_count_per_stream(legs[legs.station.map(area_of) == a])
                          for a in AREAS.values()], ignore_index=True)

# Each area's reachable passes per hour, by brand band, on an average weekday and weekend day.
area_hourly = {}
for area in AREAS.values():
    rows = area_network[area_network.station.map(area_of) == area]
    for k, d in DAYS.items():
        area_hourly[area, k] = pd.DataFrame({
            b: np.sum([r.reachable * hour_shares(r.aadt_by_day_hour, r.aadt)
                       for _, r in rows[rows.brand == b].iterrows()], axis=0)
            .reshape(7, 24)[d].mean(axis=0)
            for b in rows.brand.unique()}).T.groupby(lambda b: groups.get(b, b)).sum().T

# The story: which area keeps most of its weekday drivers on weekends, and which keeps fewest.
keep = pd.Series({a: area_hourly[a, "weekend day"].to_numpy().sum()
                  / area_hourly[a, "weekday"].to_numpy().sum() for a in AREAS.values()})
short = {a: a.split(":")[0].lower() for a in AREAS.values()}
hi_a, lo_a = keep.idxmax(), keep.idxmin()

fig = make_subplots(rows=len(AREAS), cols=2,
                    horizontal_spacing=0.04, vertical_spacing=0.05,
                    column_titles=["<b>Average weekday</b>", "<b>Average weekend day</b>"],
                    row_titles=[a.split(":")[0] for a in AREAS.values()])
in_legend = set()
for i, area in enumerate(AREAS.values(), 1):
    for col, k in enumerate(DAYS, 1):
        h = area_hourly[area, k]
        for brand in [b for b in order if b in h]:
            fig.add_trace(go.Scatter(
                x=list(range(24)), y=h[brand], mode="lines", stackgroup=f"{i}{k}",
                line=dict(color="#ffffff", width=1), fillcolor=BAND_COLORS.get(brand, GRAY),
                name=brand, legendgroup=brand, showlegend=brand not in in_legend,
                hovertemplate=f"{short[area].capitalize()} · {brand}<br>%{{x}}:00 · "
                              f"%{{y:,.0f}} reachable passes on an average {k}<extra></extra>"),
                row=i, col=col)
            in_legend.add(brand)
    # The two days of an area share a scale, set by hand: linked axes break stacked areas.
    top = max(area_hourly[area, k].sum(axis=1).max() for k in DAYS) * 1.05
    fig.update_yaxes(range=[0, top], row=i, col=1)
    fig.update_yaxes(range=[0, top], showticklabels=False, row=i, col=2)
fig.update_layout(**{**LAYOUT, "margin": dict(l=60, r=290, t=60, b=150), "showlegend": True},
                  height=1100, legend=dict(traceorder="reversed", x=1.04, y=1),
                  title=figure_title(
                      3, f"A weekend day brings the {short[hi_a]} {keep[hi_a]:.0%} of a weekday's "
                          f"reachable passes, the {short[lo_a]} only {keep[lo_a]:.0%}",
                      "Reachable passes per hour in each quarter around Charing Cross, by brand, "
                      "on an average weekday and an average weekend day.<br>The two charts of a "
                      "row share a scale; each row has its own."))
fig.update_xaxes(tickvals=[0, 6, 12, 18], ticktext=["00:00", "06:00", "12:00", "18:00"],
                 range=[0, 23])
fig.update_xaxes(title="Hour of day, local time", row=len(AREAS))
show(fig)

# COMMAND ----------

# MAGIC %md
# MAGIC A brand that leads the city can trail in one part of it. Figure 4 shows each brand's share of
# MAGIC the reachable passes in each of the four areas. Table 2 gives the ranking in each area.

# COMMAND ----------

by_area = (area_network.assign(area=area_network.station.map(area_of))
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
            f"{city_leader} leads {['none', 'one', 'two', 'three'][len(AREAS) - len(others)]} of "
            "the four areas; " + "; ".join(
                f"{b} leads the {a.split(':')[0].lower()} with {area_share.loc[a, b]:.0%}"
                for a, b in others.items()))
fig.update_layout(**{**LAYOUT, "margin": dict(l=290, r=30, t=40, b=130)}, height=470,
                  title=figure_title(
                      4, headline,
                      "Each brand's share of the reachable passes in each quarter around Charing "
                      "Cross on an average day. Blank: the brand has no station there."),
                  xaxis=dict(side="top", showline=False, ticks=""),
                  yaxis=dict(autorange="reversed", showline=False, ticks=""))
show(fig)

table_caption(2, "The brand ranking in each area, by share of the area's reachable passes")
display(pd.DataFrame({
    "Stations": count.sum(axis=1),
    "Ranking": [" · ".join(f"{k + 1}. {b} {v:.0%}" for k, (b, v) in
                           enumerate(area_share.loc[a][count.loc[a] > 0]
                                     .sort_values(ascending=False).items()))
                for a in area_share.index],
}, index=pd.Index(area_share.index, name="Area")))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. The busiest stations, hour by hour
# MAGIC
# MAGIC Shares over a whole day hide when each station is busy. Figure 5 zooms in on the area with
# MAGIC the most stations and plays the day hour by hour, first an average weekday, then an average
# MAGIC weekend day. Each dot is a station, sized by its reachable passes in that hour. The three
# MAGIC busiest stations of the hour light up. Press play, or drag the slider to an hour. Hover over
# MAGIC a station to see its brand and its number for that hour.

# COMMAND ----------

LIT_AREA = count.sum(axis=1).idxmax()
lit_stations = BRAND_STATIONS[BRAND_STATIONS.label.map(area_of) == LIT_AREA].reset_index(drop=True)
station_week = {
    st: np.sum([r.reachable * hour_shares(r.aadt_by_day_hour, r.aadt)
                for _, r in legs[legs.station == st].iterrows()], axis=0).reshape(7, 24)
    for st in lit_stations.label}
# One frame per hour: 24 for an average weekday, then 24 for an average weekend day.
frames = [(f"{k.capitalize()} {h:02d}:00",
           pd.Series({st: w[d].mean(axis=0)[h] for st, w in station_week.items()})
           .reindex(lit_stations.label).to_numpy())
          for k, d in DAYS.items() for h in range(24)]
peak_value = max(v.max() for _, v in frames)
BULB = "#ffd400"


def fit_zoom(lat, lon, width_px, height_px, pad=1.4):
    """The web-map zoom level that fits every point in a map of this size, with a margin."""
    span_x = (lon.max() - lon.min()) * pad
    span_y = (lat.max() - lat.min()) * pad / np.cos(np.radians(lat.mean()))  # Mercator stretch
    return float(np.log2(min(width_px / span_x, height_px / span_y) * 360 / 512))


def bulbs(values):
    """Two map layers for one hour: a soft glow behind the three busiest stations, and a dot per
    station, sized by its reachable passes in that hour."""
    lit = values >= np.sort(values)[-3]
    size = 8 + 24 * np.sqrt(values / peak_value)
    hover = [f"{st} · {b}<br>{v:,.0f} reachable passes this hour"
             for st, b, v in zip(lit_stations.label, lit_stations.brand, values)]
    return [go.Scattermap(lon=lit_stations.lon, lat=lit_stations.lat, mode="markers",
                          marker=dict(size=size * 2.4, color=np.where(lit, rgba(BULB, 0.3),
                                                                      "rgba(0,0,0,0)")),
                          hoverinfo="skip", showlegend=False),
            go.Scattermap(lon=lit_stations.lon, lat=lit_stations.lat, mode="markers+text",
                          marker=dict(size=size, color=np.where(lit, BULB, "#8a8a8a")),
                          text=np.where(lit, lit_stations.label, ""), textposition="top right",
                          textfont=dict(color="#ffffff", size=13), hovertext=hover,
                          hoverinfo="text", showlegend=False)]


# The story: how many stations take a turn among the three busiest over the week.
tops = [set(lit_stations.label[v >= np.sort(v)[-3]]) for _, v in frames]
ever_lit = set().union(*tops)
always_lit = sorted(set.intersection(*tops), key=lambda st: int(st.split()[-1]))
area_name = LIT_AREA.split(":")[0].lower()
headline = (f"In the {area_name}, the same three stations stay the busiest at every hour"
            if len(ever_lit) == 3 else
            f"In the {area_name}, {len(ever_lit)} of the {len(lit_stations)} stations take a turn "
            "among the three busiest over the week")
steady = (f" {' and '.join(always_lit)} {'stays' if len(always_lit) == 1 else 'stay'} in the top "
          "three at every hour." if always_lit and len(ever_lit) > 3 else "")

fig = go.Figure(data=bulbs(frames[0][1]),
                frames=[go.Frame(name=name, data=bulbs(v)) for name, v in frames])
fig.update_layout(
    **{**LAYOUT, "margin": dict(l=10, r=10, t=70, b=130)}, height=760,
    map=map_view((lit_stations.lat.min() + lit_stations.lat.max()) / 2,
                 (lit_stations.lon.min() + lit_stations.lon.max()) / 2,
                 fit_zoom(lit_stations.lat, lit_stations.lon, 1260, 520), dark=True,
                 size_px=(1400, 640)),
    updatemenus=[dict(type="buttons", direction="left", x=0.01, y=1.02, xanchor="left",
                      yanchor="bottom", pad=dict(r=10), buttons=[
                          dict(label="▶ Play", method="animate",
                               args=[None, dict(frame=dict(duration=600, redraw=True),
                                                transition=dict(duration=0), fromcurrent=True)]),
                          dict(label="❚❚ Pause", method="animate",
                               args=[[None], dict(frame=dict(duration=0, redraw=False),
                                                  mode="immediate")])])],
    sliders=[dict(x=0.17, y=1.02, len=0.82, xanchor="left", yanchor="bottom", pad=dict(t=0),
                  currentvalue=dict(prefix="", font=dict(size=14)),
                  steps=[dict(label=name, method="animate",
                              args=[[name], dict(frame=dict(duration=0, redraw=True),
                                                 mode="immediate")]) for name, _ in frames])],
    title=figure_title(
                      5, headline,
        f"The {len(lit_stations)} fuel stations of the {area_name}, hour by hour on an average "
        f"weekday, then an average weekend day. Dot size: reachable passes in that hour.<br>"
        f"<span style='color:{BULB}'>●</span> lit: the three busiest stations of the hour."
        + steady))
credit(fig)
show(fig)

# COMMAND ----------

# MAGIC %md
# MAGIC ## What we found
# MAGIC
# MAGIC - **A brand's share of the stations is not its share of the drivers.** Where its stations sit,
# MAGIC   and which way they face, matters as much as how many it has.
# MAGIC - **Weekend days look much like weekdays.** A weekend day brings nearly as many drivers who
# MAGIC   can turn in, the peak comes about two hours earlier, and the brand split barely moves. The
# MAGIC   areas differ by only a few points.
# MAGIC - **The leader changes from one part of the city to the next.** A brand that leads central
# MAGIC   London as a whole can trail in one quarter of it.
# MAGIC - **The busiest station depends on the hour.** In the area with the most stations, the top
# MAGIC   three changes through the day.
# MAGIC
# MAGIC All of this comes from a model with reasoned weights and unchecked access points, so read it
# MAGIC as a demonstration of the method, not a verdict on any station or brand.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Where to take it next
# MAGIC
# MAGIC - **Weight the hours.** Give more weight to the hours when your customers refuel, so a site
# MAGIC   whose traffic comes at the right time moves up the ranking.
# MAGIC - **Count each driver once.** Road counts can't follow a driver from one station to the next.
# MAGIC   With trip data, such as TomTom O/D Analysis, a brand's reachable passes can count every
# MAGIC   driver once across all its stations.
# MAGIC - **Check every access point.** Run the routing check of the reachable passes notebook for every station
# MAGIC   here, so the brand split rests on checked access points, not the textbook rule.
# MAGIC - **Widen the area.** A larger study area holds enough stations to rank the brands
# MAGIC   neighborhood by neighborhood.
# MAGIC
# MAGIC Want this for whole countries, with more history, or as a ready ranking of your own candidate
# MAGIC list? Talk with our experts at
# MAGIC [TomTom.com/talk-with-an-expert](https://www.tomtom.com/talk-with-an-expert).

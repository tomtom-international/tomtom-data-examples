# Site selection: Reachable passes

How much of the traffic passing a fuel station can turn in.

> An illustrative example, not a business case. It runs on free sample data with an uncalibrated
> model. The access points are not validated, on purpose, apart from three that show why they
> matter.

## The question

Fuel retailers judge sites by the traffic that passes them. But a driver on the far roadway of
a divided road needs a U-turn to reach the site, and where a central island blocks the turn, a
driver on the far side has to loop around the block. Raw traffic counts all of them. Before
anyone studies a site in depth, the first question is how much of its traffic can turn in at
all.

## What the notebooks do

Two notebooks tell two stories with the same feature. They share a setup notebook,
`reachable_passes_setup`, that loads the data, defines the model and works it out for every
station, so the numbers always match.

Both work on real fuel stations in central London. For each one, the setup finds the road
directions passing the station's access point, the side of the road each one is on, and the
vehicles on it. Then it computes **reachable passes**: vehicles × side weight × turn-in rate,
with the vehicles counted per driving direction.

There is no catchment radius or drive time. Only the drivers who pass the driveway count: the
nearest road within 60 m of the access point (service roads and side streets left out), at
most one driving direction on each side of it.

### 1. Reachable passes (`reachable_passes_databricks`)

The feature you choose matters more than the chart you draw. This notebook builds reachable
passes step by step, shows why the access point decides the answer (garbage in, garbage out),
tests how sure the result is, and ends by comparing it with the usual first try: the traffic
within 250 m. Five figures:

1. Three stations side by side: passing traffic, reachable passes, the share that can turn in,
   and what the textbook rule would have said.
2. Out of every 100 vehicles that pass each station, how many turn in, and why the rest don't.
3. A close-up of the roads passing each station, which shows why the road layout matters.
4. A Monte Carlo test of the model weights: how often each station comes out first.
5. Every fuel station within 5 km of Charing Cross, ranked two ways: by reachable passes, and
   by adding up the traffic on every road within 250 m. The chart shows which stations the
   simple count gets most wrong.

Station names, addresses and access points come from the TomTom Search API. For three stations,
a check with the TomTom Routing API shows which drivers can turn straight in. On two of them, it
turned the textbook rule (far-side drivers count for 0.3) into zero. The results are written
into the notebook, so you need no key for them.

### 2. Competitor analysis (`competitor_analysis_databricks`)

Who gets the drivers who can turn in, among the 9 fuel brands of central London, named Brand A
to Brand I. Five figures:

1. Reachable passes per hour at the three example stations on an average weekday.
2. How the drivers split between the brands, hour by hour, on an average weekday and an average
   weekend day. Each stream of traffic counts once per brand, so a driver who passes two
   stations of the same brand isn't counted twice.
3. The same split for each of four areas of central London, weekday and weekend side by side.
4. How the brand ranking changes between those four areas.
5. An animated map of the area with the most stations: hour by hour, the three busiest stations
   light up.

## Why it is built this way

- **A proxy, in the open.** The side weights and turn-in rates are judgment, not fitted, and
  each is one constant you can change. The first notebook tests how much the ranking depends
  on them.
- **Directions, not roads.** Traffic Stats stores each driving direction as its own row, which
  is what tells the near side from the far side. Drivers keep left in London and Melbourne and
  right in Austin and Los Angeles, and the notebook follows the region.
- **Checked access points.** A routing check beats a rule of thumb. Where one exists, it sets
  the side weights.
- **The right brand.** Many stations carry the name of the operator or the shop, not the fuel
  brand. Every station was checked against public fuel-price listings, and 9 of the 35 brands
  in the search data were fixed. The brand comparison names them Brand A to Brand I.
- **TomTom maps with a free key.** With your own free TomTom API key (Map Display API), stored
  as the Databricks secret `tomtom/api_key` or typed into the `tomtom_api_key` widget, the maps
  show TomTom Orbis map tiles. The notebook downloads the tiles and embeds them as pictures, so
  the key never appears in the outputs. Without a key, the maps show OpenStreetMap data on
  CARTO's free tiles. The Search and Routing results are stored in the notebooks, so they need no
  key. Each notebook explains the steps.

## Before you use it

Reachable passes is an index of turn-in opportunities, not a sales forecast. The side
weights and turn-in rates are assumptions. Only three stations have a routing
check; the other stations use the textbook rule, so a check could move them. The station
list, brands and access points are a December 2026 snapshot. Roads with no traffic estimate are
left out.

## What you need

The TomTom Traffic Stats and Traffic Volumes samples, the same ones the insurance use cases use.
The stations are in London; for another region, enter your own sites in the `sites` widget.

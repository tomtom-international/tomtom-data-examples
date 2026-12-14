# Reachable passes

How much of the traffic passing a candidate fuel site can turn in.

## The question

Fuel retailers judge candidate sites by the traffic that passes them. But a driver on the far
carriageway of a dual carriageway needs a U-turn to reach the site, and a driver on the far
side of a busy two-way road has to turn across oncoming traffic. Raw traffic counts all of
them. Before anyone studies a site in depth, the first question is how much of its traffic
can turn in at all.

## What the notebook does

It picks three candidate sites in the study area, one of each common layout: a dual
carriageway, a one-way street and a two-way road. You can give your own instead. For each site
it finds the road directions passing it, the side of the road each one is on, and the
vehicles on it. Then it computes **reachable passes**: vehicles × direction split × side
weight × turn-in rate.

It then shows the result several ways:

- one tile per site with passing traffic, reachable passes and the share that can turn in
- a 3D map of the best kerb in every hexagon of the study area, with the three sites as columns
- where each site sits among all the kerbs in the city
- a flow diagram from passing traffic to reachable passes, by side of the road
- reachable passes in each hour of the week, and as a 24-hour clock for weekdays and weekends
- the speed of the traffic on the kerb side by hour, from Traffic Stats
- a close-up of the roads passing each site, with their direction of travel
- a Monte Carlo test of the model weights, with each site's chance of ranking first

## Why it is built this way

- **A proxy, in the open.** The side weights and turn-in rates are judgement, not fitted, and
  each is one constant you can change. Section 8 tests how much the ranking depends on them.
- **Directions, not roads.** Traffic Stats stores each driving direction as its own row, which
  is what tells the kerb side from the far side. Drivers keep left in London and Melbourne and
  right in Austin and Los Angeles, and the notebook follows the region.
- **No tile service.** The maps are drawn on the TomTom Orbis Maps roads.

## Before you use it

Reachable passes is an index of turn-in opportunities, not a sales forecast. The direction
split, side weights and turn-in rates are assumptions. A site's frontage is the nearest road
within 40 m, so a site on a corner counts only one of its roads. Roads with no traffic
estimate are left out.

## What you need

The TomTom Traffic Stats, Traffic Volumes and Orbis Maps samples, the same ones the insurance
use cases use. Orbis Maps has no Melbourne extract, so there the maps have no roads.

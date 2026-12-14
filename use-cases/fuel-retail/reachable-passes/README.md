# Reachable passes

How much of the traffic passing a candidate fuel site can turn in.

## The question

Fuel retailers judge candidate sites by the traffic that passes them. But a driver on the far
roadway of a divided road needs a U-turn to reach the site, and a driver on the far
side of a busy two-way road has to turn across oncoming traffic. Raw traffic counts all of
them. Before anyone studies a site in depth, the first question is how much of its traffic
can turn in at all.

## What the notebook does

It picks three candidate sites in the study area, one of each common layout: a dual
roadway, a one-way street and a two-way road. You can give your own instead. For each site
it finds the road directions passing it, the side of the road each one is on, and the
vehicles on it. Then it computes **reachable passes**: vehicles × direction split × side
weight × turn-in rate.

It tells the story in seven figures, each with a headline written from the numbers of the run:

1. The three sites side by side: passing traffic, reachable passes and the share that can turn in.
2. Out of every 100 vehicles that pass each site, how many turn in, and why the rest don't.
3. A close-up of the roads passing each site, which shows why the road layout matters.
4. A flat map of the study area: the hexagons with the most reachable passes, on top of the main roads.
5. Every stretch of road in the study area ranked by reachable passes, with the three sites
   marked.
6. Reachable passes per hour on an average weekday, with the peak called out.
7. A Monte Carlo test of the model weights: how often each site comes out first.

## Why it is built this way

- **A proxy, in the open.** The side weights and turn-in rates are judgment, not fitted, and
  each is one constant you can change. Section 8 tests how much the ranking depends on them.
- **Directions, not roads.** Traffic Stats stores each driving direction as its own row, which
  is what tells the near side from the far side. Drivers keep left in London and Melbourne and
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

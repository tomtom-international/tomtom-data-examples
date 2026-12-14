# Reachable passes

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

## What the notebook does

It works on real fuel stations in central London. For each one it finds the road directions
passing the station's access point, the side of the road each one is on, and the vehicles on
it. Then it computes **reachable passes**: vehicles × side weight × turn-in rate,
with the vehicles counted per driving direction.

The access point is where the answer starts, so the notebook spends a section on it: garbage
in, garbage out. Station names, addresses and access points come from the TomTom Search API.
For three stations, a check with the TomTom Routing API shows which drivers can turn straight
in. On two of them, it turned the textbook rule (far-side drivers count for 0.3) into zero. The
results are written into the notebook, so you need no API key.

It tells the story in ten figures, each with a headline written from the numbers of the run:

1. Three stations side by side: passing traffic, reachable passes, the share that can turn in,
   and what the textbook rule would have said.
2. Out of every 100 vehicles that pass each station, how many turn in, and why the rest don't.
3. A close-up of the roads passing each station on an OpenStreetMap background, which shows why
   the road layout matters.
4. A map of the study area: the hexagons with the most reachable passes.
5. Every stretch of road in the study area ranked by reachable passes, with the three stations
   marked.
6. Reachable passes per hour on an average weekday, with the peak called out.
7. A Monte Carlo test of the model weights: how often each station comes out first.
8. Every fuel station within 5 km of Charing Cross, ranked two ways: by reachable passes,
   and by the simple first try of adding up the traffic on every road within 250 m. The chart
   shows which stations the simple count gets most wrong.
9. How the drivers who can turn in split between the 9 fuel brands there, hour by hour. Each
   stream of traffic counts once per brand, so a driver who passes two stations of the same
   brand isn't counted twice.
10. How the brand ranking changes between four areas of central London.

## Why it is built this way

- **A proxy, in the open.** The side weights and turn-in rates are judgment, not fitted, and
  each is one constant you can change. Section 8 tests how much the ranking depends on them.
- **Directions, not roads.** Traffic Stats stores each driving direction as its own row, which
  is what tells the near side from the far side. Drivers keep left in London and Melbourne and
  right in Austin and Los Angeles, and the notebook follows the region.
- **Checked access points.** A routing check beats a rule of thumb. Where one exists, it sets
  the side weights.
- **The right brand.** Many stations carry the name of the operator or the shop, not the fuel
  brand. Every station was checked against public fuel-price listings, and 9 of the 35 brands
  in the search data were fixed. The brand comparison names them Brand A to Brand I.
- **No API key.** The maps show OpenStreetMap data on CARTO's free tiles, and the Search and
  Routing results are stored in the notebook.

## Before you use it

Reachable passes is an index of turn-in opportunities, not a sales forecast. The side
weights and turn-in rates are assumptions. Only three stations have a routing
check; the other stations use the textbook rule, so a check could move them. The station
list, brands and access points are a December 2026 snapshot. Roads with no traffic estimate are
left out.

## What you need

The TomTom Traffic Stats and Traffic Volumes samples, the same ones the insurance use cases use.
The stations are in London; for another region, enter your own sites in the `sites` widget.

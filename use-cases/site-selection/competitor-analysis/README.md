# Site selection: Competitor analysis

Who gets the drivers who can turn in, among the 9 fuel brands of central London.

> An illustrative example, not a business case. It runs on free sample data with an uncalibrated
> model, and the access points are not validated.

## The question

A fuel retailer that knows how many drivers can turn in at each site asks next: how do we
compare with the competition, at which hours, on which days and in which part of the city?

## What the notebook does

`competitor_analysis_databricks` builds on the [reachable passes](../reachable-passes/) use case:
it runs that use case's setup notebook, `reachable_passes_setup`, so the numbers match. Import
both folders side by side. It looks at every fuel station within 5 km of Charing Cross, of 9
brands named Brand A to Brand I. Five figures:

1. Reachable passes per hour at the three example stations on an average weekday.
2. How the drivers split between the brands, hour by hour, on an average weekday and an average
   weekend day. Each stream of traffic counts once per brand, so a driver who passes two
   stations of the same brand isn't counted twice.
3. The same split for each of four areas of central London, weekday and weekend side by side.
4. How the brand ranking changes between those four areas.
5. An animated map of the area with the most stations: hour by hour, the three busiest stations
   light up.

## Why it is built this way

- **The right brand.** Many stations carry the name of the operator or the shop, not the fuel
  brand. Every station was checked against public fuel-price listings, and 9 of the 35 brands
  in the search data were fixed.
- **Letters, not brand names.** The letters keep brand names out of a comparison between
  competitors. They don't make the brands anonymous: the stations are real places, and the
  reachable passes use case names three of them.
- **One count per stream.** Two stations of the same brand on the same named road, less than
  2 km apart, share the drivers heading the same way, so those count once. Road counts can't see
  a driver who passes stations on two different roads; that needs trip data.

## Before you use it

Reachable passes is an index of turn-in opportunities, not a sales forecast. The side weights
and turn-in rates are assumptions, and the access points use the textbook side rule. The
station list, brands and access points are a December 2026 snapshot.

## What you need

The TomTom Traffic Stats and Traffic Volumes samples, and the `reachable-passes` folder imported
next to this one. The stations are in London, so the notebook needs `region` set to `london`.

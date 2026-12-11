# Test the traffic samples before you buy

SQL checks on the free TomTom samples on Databricks Marketplace that show whether the traffic
data can carry road risk features for your area, before a free trial or a purchase.

## The question

Before a new data source goes into a territory rating project or a pricing model, someone has
to show that it covers the roads and the driving that matter, often enough to build features
from. The free samples on Databricks Marketplace hold Traffic Stats and Traffic Volumes for
four metropolitan areas (London, Austin, Los Angeles and Melbourne), and Orbis Maps for the
first three. That is enough to answer the question for one of them.

## What the notebook does

It runs the checks that work on the samples, for one area set as a bounding box. The numbering
follows the six checks in TomTom's newsroom article
[How to evaluate traffic data for an insurance risk model before you buy it](https://www.tomtom.com/newsroom/product-focus/how-to-evaluate-traffic-data-for-an-insurance-risk-model-before-you-buy-it/):

- **Check 0, what the samples hold:** every region in the three listings, with its extent and
  its dates.
- **Check 1, coverage per road class:** road miles in the Traffic Stats road table, road
  miles with a traffic count estimate, the vehicle-miles a day they carry, and how complete
  the speed limits are.
- **Check 2, hours with full speed readings:** for one day, the share of road-mile hours with
  a row and with all 19 speed percentiles.
- **Check 4, a key to your own tables:** which ids join the samples to your policies and
  claims; both traffic samples carry an H3 cell id.

Checks 3 (definitions you can explain), 5 (validation on held-out data) and 6 (license and
history) need the feature notebooks, your own claims or a contract. The last cell links the
two notebooks that build the risk features, and the one that tests them against collisions.

## Why it is built this way

- **Weighted by driving.** Road miles alone hide where the traffic is. The checks weight each
  road class by the vehicle-miles it carries, which is the exposure a risk model uses.
- **An explicit box.** The sample regions reach far past their names: the `losangeles` region
  runs well beyond the city.
- **Empty hours count as missing.** A quiet hour without percentiles shows up as missing, so
  it cannot pass as a safe hour later.

## Before you use it

The checks show whether the data is usable. Whether it improves a model is a separate test
that needs claims, and the samples hold none. To run that test, join the cells to your own
claims and validate on held-out months and held-out map blocks, as the
[territory risk modeling](https://github.com/tomtom-international/tomtom-data-examples/tree/main/databricks/use-cases/insurance/territory-risk-modeling)
notebook does.

The samples cover two months of hourly speeds in four metropolitan areas. For your own
footprint and a longer history, ask TomTom about the 30-day Traffic Stats free trials and the
60-day Batch evaluation. The `has_verified_speed` flag is read as TomTom's column comment
describes it, so ask how unverified limits are set before you build speeding features on side
streets.

## What you need

The TomTom Traffic Stats, Traffic Volumes and Orbis Maps samples, and a SQL warehouse or
serverless compute that supports SQL session variables. The defaults use the City of Los
Angeles bounding box, and the queries take about two minutes in total on a Small serverless
SQL warehouse. The notebook only reads; it writes no tables.

## Learn more

About the data and its free trials:
[TomTom Traffic Stats](https://www.tomtom.com/products/traffic-stats/).

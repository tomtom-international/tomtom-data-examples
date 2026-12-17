# Insurance

Road data for motor insurance pricing.

The use cases start from the same problem. A postcode can hold a motorway and a cul-de-sac,
so one rating has to cover roads that behave nothing alike.

| Use case | What it answers |
|---|---|
| [`territory-risk-assessment/`](territory-risk-assessment/) | Where and when are the risky kilometres driven, and how does a driver compare with the road? No claims needed, any of the four regions. |
| [`territory-risk-modeling/`](territory-risk-modeling/) | How far does road data get a postcode with no claims history, and which parts of it help? |
| [`territory-risk-sql/`](territory-risk-sql/) | How do you build the same three road risk measures in Databricks SQL alone, per H3 cell and hour of the week? |

All need the TomTom Traffic Stats and Traffic Volumes samples. The first two draw their maps
on the roads of the TomTom Orbis Maps sample.

## Terms

The notebooks use these words the same way.

| Term | Meaning |
|---|---|
| Map cell | An [H3](https://h3geo.org/) cell at resolution 9, about a tenth of a square kilometre. Both datasets carry it, so they join on it. |
| Vehicle-km per day | Traffic times road length, summed over the roads in an area. It says how much driving happens there. |
| Speed spread | How far apart vehicles on the same road drive in the same hour: the standard deviation of their speeds over the mean. It is not how speed changes through the day. |
| Share over the limit | The share of vehicles above the posted limit in an hour, read from that hour's 19 speed percentiles. |
| Wide speed spread | A speed spread above 0.4: vehicles' speeds differ by more than 40% of their average. About a quarter of measured hours. |
| Jam | Average speed below 60% of the limit. In towns this includes stop-start traffic at junctions. |
| Risky kilometres | Vehicle-km per day driven in one condition: above the limit, with a wide speed spread, or in a jam. Each hour counts for the traffic it carries. |
| Speed percentiles | For each directional road segment (one driving direction) and hour in Traffic Stats, the speeds below which 5%, 10% and so on up to 95% of vehicles drove: 19 values. They are empty when the hour rests on a single vehicle. |
| How the share over the limit is read | Count the percentiles above the posted limit and multiply by 5%. If 4 of the 19 are above the limit, about 20% of that hour's traffic on that road was over it. |
| Average speed | The hour's harmonic mean speed, used in the spread and jam tests. On a road with a 65 mph limit, an hour below 39 mph is a jam. |
| Measured share | The share of driving in hours that have speed percentiles. The rest is unmeasured, not safe. |
| Hour of the week | Speeds are stored by UTC date and hour. The notebooks convert them to the road's local time, so Monday 8am is 8am where the road is. |
| Risky index | Risky kilometres in all three conditions, divided by the driving. The conditions overlap (a jammed hour often has a wide spread too), so the index can pass 100%. It ranks places; it is not a distance. |
| Vehicle-miles | Vehicle-km divided by 1.609344, for US regions. The thresholds stay the same in miles. |

## Reading the three conditions together

The three conditions are tested for every road and hour:

- **Over the limit:** the share of the traffic driving above the posted speed limit, read from
  the speed percentiles (see "How the share over the limit is read").
- **Wide speed spread:** fast and slow vehicles share the road. The test: the standard
  deviation of speeds is above 0.4 times the average speed.
- **Jam:** the traffic is stop-and-go. The test: the average speed is below 60% of the speed
  limit.

All three conditions come from the same
[Traffic Stats](https://www.tomtom.com/products/traffic-stats/) historical traffic data, per
road and hour, and each answers its own question. Over the limit asks how much of the traffic
speeds. A wide speed spread asks whether fast and slow vehicles share the road, with the
braking and lane changes that brings. A jam asks whether the road is stop-and-go.

They peak at different times. In a city, jams and wide spreads rise with the morning and
evening rush, while the share over the limit is highest at night, when the roads are empty. An
area with little congestion can still drive a large share of its miles over the limit. That is
why the notebooks report the three conditions separately and leave any weighting to the
[territory risk modeling](https://github.com/tomtom-international/tomtom-data-examples/tree/main/databricks/use-cases/insurance/territory-risk-modeling) notebook, which measures it against collisions.

The thresholds, 0.4 for the spread and 60% of the limit for a jam, are choices. Keep them
fixed when you compare areas or periods.

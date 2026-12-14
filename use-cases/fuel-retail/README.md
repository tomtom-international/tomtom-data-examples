# Fuel retail

Road data for choosing where to put a fuel station.

A site with a lot of passing traffic is not always a good site. What counts is the traffic that
can turn in.

| Use case | What it answers |
|---|---|
| [`reachable-passes/`](reachable-passes/) | How much of the traffic passing a candidate site can turn in, hour by hour, and how sure is the ranking of three sites? |

It needs the TomTom Traffic Stats and Traffic Volumes samples, and draws its maps on the roads
of the TomTom Orbis Maps sample.

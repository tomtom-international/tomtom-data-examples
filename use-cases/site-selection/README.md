# Site selection

Road data for choosing where to put a site, such as a fuel station.

A site with a lot of passing traffic is not always a good site. What counts is the traffic that
can turn in.

| Use case | What it answers |
|---|---|
| [`reachable-passes/`](reachable-passes/) | How much of the traffic passing a fuel station can turn in, and why that beats a count of the traffic within 250 m. |
| [`competitor-analysis/`](competitor-analysis/) | How the drivers who can turn in split between the fuel brands of central London, by hour, on weekdays and weekends, and by area. Builds on reachable passes: import both folders side by side. |

It needs the TomTom Traffic Stats and Traffic Volumes samples.

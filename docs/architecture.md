# Architecture

## The path of one flight

1. The **producer** asks OpenSky for all the aircraft (`/states/all`). It sends one message per aircraft to
   `flights.raw`, then one "end of snapshot" marker on each partition.
2. The **filter** checks each message. Broken messages go to `flights.dead-letter` with the reason. Positions older than
   60 seconds are ignored. Good messages go to `flights.filtered`, and a very small version (time, aircraft id, on the
   ground or not) goes to the topic of its region.
3. **Statistics**, **alerts** and **storage** read `flights.filtered`, each with its own consumer group.
4. Each **federated client** reads only the topic of its region, builds 10-minute windows and saves them on its own disk.

## Topics

| Topic | Partitions | Kept | Content |
|---|---|---|---|
| `flights.raw` | 3 | 6 hours | Everything from OpenSky |
| `flights.filtered` | 3 | 6 hours | Valid flights with a recent position |
| `flights.region.<name>` | 1 | 6 hours | Minimum data for one federated client |
| `flights.dead-letter` | 1 | 7 days | Broken messages, with the reason in a header |
| `flights.analytics` | 1 | 7 days | One line of statistics per snapshot |
| `flights.alerts` | 1 | 7 days | Emergency codes, very fast descents, low and fast |
| `fl.local.models` | 1 | 7 days | Weights sent by the clients |
| `fl.global.model` | 1 | last one | The global model (compacted topic) |
| `fl.predictions` | 1 | 7 days | One prediction per region and window |

## Decisions

**Why the aircraft id is the key.** Kafka guarantees the order only inside one partition. With this key, all the
messages of one aircraft are in the same partition, so its positions stay in order.

**Why end-of-snapshot markers.** A consumer reads three partitions at different speeds. Without markers, a slow
partition looks like a drop in traffic. A snapshot is counted only when the markers of all the partitions have arrived.

**What happens after a crash.** Each program commits its offset after the work, not before. So a message can be
processed twice, but never lost ("at least once"). Every step accepts duplicates: flights are grouped by aircraft id,
Neo4j uses `MERGE`, windows are saved by start time. A program that keeps an open window in memory commits only up to
the beginning of that window. A crashed program is replaced after 10 seconds.

**Why the traffic is an average.** The first version counted messages, so asking OpenSky twice as often doubled the
traffic. The average number of aircraft in the air per snapshot does not depend on that.

## Neo4j

```mermaid
flowchart LR
    A[Aircraft: last known state] -- ORIGIN_FROM --> C[Country]
    A -- HAS_EVENT --> E[FlightEvent: one position, kept 2 hours]
    T[TrafficSnapshot: statistics of one moment]
```

`FlightEvent` is stored only over Morocco, Spain, France, Germany and the United Kingdom, to keep the database small.

## Federated learning

```mermaid
sequenceDiagram
    participant S as Aggregator
    participant E as Europe
    participant A as America
    participant M as Africa / Middle East
    S->>E: global model, id 7
    S->>A: global model, id 7
    S->>M: global model, id 7
    E->>S: weights made from 7
    A->>S: weights made from 7
    M->>S: weights made from 7
    Note over S: average, weighted by the number of samples
    S->>E: global model, id 8
```

- An update made from an old model, or a second update from the same client, is refused.
- If a client is slow, the round finishes after 2 minutes with at least 2 clients.
- After a restart, the aggregator continues from the last global model.

**Input** of the model: traffic now, trend, share of aircraft on the ground, and the local hour (as sine and cosine, so
that 23:00 is close to 00:00). **Output**: will the traffic be above the usual level of this region one hour later? The
usual level is the median of the region's own training data.

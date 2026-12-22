# Architecture

## The path of one flight

1. The **producer** asks OpenSky for all the aircraft (`/states/all`). It sends one message per aircraft to
   `flights.raw`, then one "end of snapshot" marker on each partition. If half of the aircraft disappear between two
   pictures, the antennas failed: the picture is refused, for one hour at most.
2. The **filter** checks every field of each message (`src/common/messages.py`). Broken messages go to
   `flights.dead-letter` with the reason, so the next programs never receive them. Positions older than
   60 seconds are ignored. Good messages go to `flights.filtered`, and a very small version (time, aircraft id, on the
   ground or not) goes to the topic of its region.
3. **Statistics**, **alerts** and **storage** read `flights.filtered`, each with its own consumer group. The **web server**
   reads Neo4j and the last messages of three small topics.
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
the beginning of that window. A crashed program is replaced after 10 seconds. A half-written line in the file of a client
is removed at the next start, and its window is read again from Kafka.

**The limit of this promise.** Kafka keeps the flights for 6 hours. A program that is stopped for longer loses the oldest
ones. The missing windows of a client stay unknown, they never become zero.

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

## The model

The answer is the **change** of traffic in the next hour, in per cent (as a logarithm). +10% means the same thing over
Morocco (30 aircraft) and over the United States (1,400), so all the regions can learn together.

| Input | Question |
|---|---|
| `usual_change` | What usually happens in the next hour? Average of the last 7 days |
| `change_yesterday`, `change_last_week` | And yesterday? And on the same day last week? |
| `level`, `level_yesterday`, `level_last_week` | Is there more traffic than usual now? |
| `trend` | Did it grow faster than usual in the last 30 minutes? |
| `noise` | Is this window different from the two before it? |

It is a linear regression with one addition: a **price** for going far from the weights that it received. The same
function does three jobs: one federated round (start from the shared model), a region that learns alone (start from zero),
and the adaptation of the shared model to one region. This is close to FedProx (Li et al., 2020), solved exactly.

**A new region** has a short memory: one, two or three days. In the study, the other regions train with the same short
memory, so their model knows how to work for a beginner. In the live system there is one shared model, trained with the
normal memory of 7 days. The study measures this way too (`adapted_live`): 8.9% instead of 8.8% after one day.

**The prices** were chosen on November (`python -m scripts.november_choices`). For a region alone, 10 is the best. For the
adaptation, 100 is the best when a region starts, and costs almost nothing later. The price of the rounds has little
effect: from 1 to 300, the error of the adapted model moves by less than 0.1 point.

**Why not a stronger model?** We tried gradient boosting, with the same eight inputs. On November it was as good as ours, on
December 0.3 points better, with all the data in one place. Its trees cannot be averaged. Federated trees exist, but the
regions must then exchange statistics for every branch of every tree, and we could not explain every line any more.

## The web page

`GET /api/live` gives the aircraft in the air, the last 24 hours and the forecasts. `GET /api/stream` sends a small event
(server-sent events) each time a new picture of the sky is complete, then the page asks for `/api/live` again. Without a
server the page plays the recorded day from `web/data`.

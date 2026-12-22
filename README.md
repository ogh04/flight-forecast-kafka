# One hour ahead: air traffic with Kafka and federated learning

How many planes will be in the sky in one hour? This platform follows every aircraft in real time with **Apache Kafka**,
and regions of the world train one **federated** model together without sharing their flights.

University project (Big Data module, 2025/2026) by **Omar Ghilan**.
Second version, December 2026. See [what changed](#what-changed-in-version-2).

## Results

The model learned on November 2026 and was tested **once**, on 20 days of December: 18 regions, 51,570 forecasts.

| Method | Average error |
|---|---|
| Guess: the same as now | 16.0% |
| Guess: the same as yesterday | 11.9% |
| Guess: the usual change at this hour (last 7 days) | 7.8% |
| Shared model (federated) | 7.4% |
| **Shared model, adapted to each region** | **7.2%** |
| Each region alone | 7.1% |

- The adapted model beats the best simple guess by 0.4 to 0.8 points (95% interval, drawn by whole days), in 14 of the 18
  regions. It loses in US East, in Britain and Ireland, and in the Gulf, where the traffic is hard to predict for every
  method. In US Central it is a tie.
- After a month of data, a region alone is just as good. Sharing does **not** help a region that already has enough data.

So when is the federation useful? **When a region starts.** We repeated this scene for each region and each test day:

| Days of data in the new region | 1 | 2 | 3 | 5 | 7 | 14 |
|---|---|---|---|---|---|---|
| Simple guess | 9.7% | 9.0% | 8.6% | 8.2% | 7.8% | 7.8% |
| Alone | 16.0% | 9.8% | 8.7% | 7.9% | 7.3% | 7.0% |
| **With the model of the 17 others** | **8.8%** | **8.3%** | **8.2%** | **7.8%** | **7.2%** | 7.1% |

One day with help is worth three days alone. For the nine smallest regions, like Morocco, the difference is larger.

**How we avoided fooling ourselves.** Every choice was made on November, and the method was committed before the first
December result (commit "freeze the method before the final test"). An earlier version of the model had already been
tested on the last week of December, for three large regions. Four days are excluded because the data source was
incomplete. The program refuses a day when the world loses half of its aircraft in 10 minutes.

Check it yourself in one minute: `python -m scripts.run_study`

## The web page

`web/` is a page without any framework: an animated map of 174,000 real flights with day, night and the local hours, the
forecasts, the results, and a small simulation where you crash a program and see what Kafka does. It works alone (any
static host), or live when the platform serves it. The colours come from cockpit screens, where the planned route is
magenta: here it is the forecast.

```bash
python -m http.server 8080 -d web     # the recorded day, no Docker needed
```

## Run the platform

You need Docker with about 4 GB of memory.

```bash
cp .env.example .env          # then write a password in .env
docker compose up -d --build
docker compose run --rm smoke-test
```

- Web page, live: http://localhost:8000 (API documentation: http://localhost:8000/docs)
- Neo4j: http://localhost:7474 (user `neo4j`, your password)
- Logs of one program: `docker compose logs -f client-europe`
- Look inside a topic: `docker compose run --rm filter python -m src.consumers.flight_consumer flights.alerts`
- Score of your own live clients, after five days or more: `docker compose run --rm evaluate`
- Stop: `docker compose down` (the data is kept)

A free [OpenSky account](https://opensky-network.org) is optional but useful: one picture of the sky every 90 seconds
instead of every 15 minutes. The first forecasts come after about a day and a half.

```mermaid
flowchart LR
    A[OpenSky API] --> B[Producer] --> R([flights.raw]) --> F[Filter]
    F --> V([flights.filtered]) --> S[Statistics] & L[Alerts] & N[Storage]
    N --> G[(Neo4j)] --> W[FastAPI and web page]
    F -. broken messages .-> X([dead letter])
    F --> P([one topic per region]) --> C[3 federated clients]
    C -- weights --> M[Aggregator] -- shared model --> C
    C -- forecasts --> W
```

More details: [docs/architecture.md](docs/architecture.md).

## Technologies

| Part | Choice | Why |
|---|---|---|
| Streaming | Apache Kafka 4 (KRaft), confluent-kafka | Many programs read the same data at their own speed, and can restart without losing it |
| Storage | Neo4j 5 | Graph of aircraft, countries and positions |
| Model | Linear regression in NumPy, federated averaging | Small enough to explain every line. The study shows that it is hard to beat |
| Web | FastAPI, server-sent events, plain JavaScript | The page is told when a new picture arrives. Nothing to compile |
| Quality | pytest, ruff, GitHub Actions, Docker Compose | One command to test, one command to start |

## Tests

```bash
pip install -r requirements-dev.txt
pytest
```

The main test starts the real programs, sends 200 snapshots, **kills** the filter, the statistics and one client at the
worst moment, and then checks that each region has exactly the right number of aircraft in every 10-minute window.
We also put 27 bugs in the code, one by one. The tests found all of them.

## What changed in version 2

| Problem in version 1 | Now |
|---|---|
| 20 to 50 random aircraft per request, so "traffic" was the size of a random sample | Every aircraft, and traffic is the average number in the air per snapshot |
| Invented flights when the API was down, mixed with the real ones | Nothing is published: a gap is honest |
| Three updates from one client counted as three clients | Rounds: one update per client, all from the same model, with a quorum and a time limit |
| Scores from 0% to 100%, measured on about 11 windows per area | The study above |
| An unknown altitude became 0 m and raised an alert | Unknown stays unknown |
| No key, automatic commit: a crash could lose messages | Key = aircraft, commit after the work, dead-letter topic, crash test |
| Password in the code, ZooKeeper, no tests | `.env` file, KRaft, automatic tests |

## Limits

- The federation is a **simulation**: all the flights pass through one Kafka server before they are split by region.
  In a real project each region would have its own server. There is no differential privacy or secure aggregation.
- One Kafka server and no encryption: fine for a demonstration on one computer, not for production.
- The data comes from volunteers' antennas. Oceans, part of Africa and China are under-counted.
- One month of test is short, and December is not July.
- OpenSky data is for research and non-commercial use. Read their terms before any other use.

## Sources

- Flights of the study: [adsb.lol history](https://www.adsb.lol/docs/open-data/historical/),
  [Open Database License](https://opendatacommons.org/licenses/odbl/1-0/). The counts in `datasets/` are shared under the
  same license. Coastlines: Natural Earth. Typeface: B612, SIL Open Font License.
- McMahan et al., [Communication-Efficient Learning of Deep Networks from Decentralized Data](https://arxiv.org/abs/1602.05629)
- Cheng, Chadha and Duchi, [Fine-tuning in Federated Learning](https://arxiv.org/abs/2108.07313): adapt the shared model
- Rodrigues, [On the importance of stationarity, strong baselines and benchmarks in transport prediction problems](https://arxiv.org/abs/2203.02954)

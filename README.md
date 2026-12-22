# Real-time flight traffic with Kafka and federated learning

This platform follows every aircraft in the sky in real time, stores the traffic in a graph database, raises alerts, and
trains a model that answers one question: **one hour from now, will this region be busier than usual?**
Three regional clients train it together, and they share only model weights, never their data.

University project (Big Data module, 2025/2026) by **Omar Ghilan**.
Second version, December 2026: reliability, honest evaluation, tests. See [what changed](#what-changed-in-version-2).

```mermaid
flowchart LR
    A[OpenSky API] --> B[Producer] --> R([flights.raw]) --> F[Filter]
    F --> V([flights.filtered]) --> S[Statistics] & L[Alerts] & N[Storage]
    N --> G[(Neo4j)] --> D[Dashboard]
    F -. broken messages .-> X([dead letter])
    F --> P([one topic per region]) --> C[3 federated clients]
    C -- weights --> M[Aggregator] -- global model --> C
    C -- predictions --> D
```

More details: [docs/architecture.md](docs/architecture.md).

## Run it

You need Docker with about 4 GB of memory.

```bash
cp .env.example .env          # then write a password in .env
docker compose up -d --build
docker compose run --rm smoke-test
```

- Dashboard: http://localhost:8501
- Neo4j: http://localhost:7474 (user `neo4j`, your password)
- Logs of one program: `docker compose logs -f client-europe`
- Look inside a topic: `docker compose run --rm filter python -m src.consumers.flight_consumer flights.alerts`
- Stop: `docker compose down` (the data is kept)

A free [OpenSky account](https://opensky-network.org) is optional but useful: one picture of the sky every 90 seconds
instead of every 15 minutes.

The clients start to learn after about 9 hours of data. After several days, measure the result:

```bash
docker compose run --rm evaluate
```

## Technologies

| Part | Choice | Why |
|---|---|---|
| Streaming | Apache Kafka 4 (KRaft) | Many programs read the same data at their own speed, and can restart without losing it |
| Client library | confluent-kafka | Maintained, fast, idempotent producer |
| Storage | Neo4j 5 | Graph of aircraft, countries and positions |
| Model | Logistic regression in NumPy, FedAvg | Small enough to explain every line |
| Dashboard | Streamlit | Python only |
| Quality | pytest, ruff, GitHub Actions, Docker Compose | One command to test, one command to start |

## How we know that it works

```bash
pip install -r requirements-dev.txt
pytest
```

The main test starts the real programs, sends 130 snapshots, **kills** the filter, the statistics and one client at the
worst moment, and then checks that each region has exactly the right number of aircraft in every 10-minute window.

The evaluation is built to be hard to fool:

- train on the past, test on the future, with a gap of one hour between them;
- balanced accuracy, because always answering "busy" must give 50%, not 90%;
- comparison with a centralized model and with two simple rules. If "same as now" does better, the model is useless;
- no score at all if there is too little data or only one class.

**No score is published yet.** It will be added after several days of real data.

## What changed in version 2

| Problem in version 1 | Now |
|---|---|
| 20 to 50 random aircraft per request, so "traffic" was the size of a random sample | Every aircraft, and traffic is the average number in the air per snapshot |
| Invented flights when the API was down, mixed with the real ones | Nothing is published: a gap is honest |
| Three updates from one client counted as three clients | Rounds: one update per client, all from the same model, with a quorum and a time limit |
| Scores from 0% to 100%, measured on about 11 windows per area | The evaluation described above |
| An unknown altitude became 0 m and raised an alert | Unknown stays unknown |
| No key, automatic commit: a crash could lose messages | Key = aircraft, commit after the work, dead-letter topic, crash test |
| Password in the code, ZooKeeper, no tests | `.env` file, KRaft, automatic tests |

## Limits

- The federation is a **simulation**: all the flights pass through one Kafka server before they are split by region.
  In a real project each region would have its own server. There is no differential privacy or secure aggregation.
- One Kafka server and no encryption: fine for a demonstration on one computer, not for production.
- OpenSky depends on volunteers' antennas. Areas with few antennas (oceans, part of Africa) are under-counted.
- OpenSky data is for research and non-commercial use. Read their terms before any other use.

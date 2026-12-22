# Flight Analytics Platform — Architecture Documentation

## 1. Global Architecture

```mermaid
flowchart TD
    A[OpenSky API<br/>Real-time Flight Data] --> B[Kafka Producer<br/>producer.py]

    B --> C[Kafka Topic<br/>flights.raw]

    C --> D1[Basic Consumer<br/>flight_consumer.py]
    C --> D2[Analytics Consumer<br/>analytics_consumer.py]
    C --> D3[Alert Consumer<br/>alert_consumer.py]
    C --> D4[Filter Consumer<br/>filter_consumer.py]

    D2 --> E1[Kafka Topic<br/>flights.analytics]
    D3 --> E2[Kafka Topic<br/>flights.alerts]
    D4 --> E3[Kafka Topic<br/>flights.filtered]

    E3 --> F[Neo4j Consumer<br/>neo4j_consumer.py]
    F --> G[Neo4j Graph Database]

    G --> H[Streamlit Dashboard<br/>dashboard.py]

    E3 --> I1[Federated Client 1<br/>Europe]
    E3 --> I2[Federated Client 2<br/>America]
    E3 --> I3[Federated Client 3<br/>Africa / Middle East]

    I1 --> J[Kafka Topic<br/>fl.local.models]
    I2 --> J
    I3 --> J

    J --> K[Federated Aggregator<br/>FedAvg]
    K --> L[Kafka Topic<br/>fl.global.model]

    L --> I1
    L --> I2
    L --> I3

    L --> M[Evaluation Module]
    G --> M
    M --> N[Evaluation Results<br/>fl_evaluation_results.json]
    N --> H
```

---

## 2. Kafka Topics Pipeline

```mermaid
flowchart LR
    A[producer.py] --> B[flights.raw]

    B --> C[flight_consumer.py]
    B --> D[analytics_consumer.py]
    B --> E[alert_consumer.py]
    B --> F[filter_consumer.py]

    D --> G[flights.analytics]
    E --> H[flights.alerts]
    F --> I[flights.filtered]

    I --> J[neo4j_consumer.py]
    I --> K[Federated Learning Clients]

    K --> L[fl.local.models]
    L --> M[model_aggregator.py]
    M --> N[fl.global.model]
```

---

## 3. Federated Learning Architecture

```mermaid
flowchart TD
    A[Kafka Topic<br/>flights.filtered] --> B1[Client 1<br/>Europe]
    A --> B2[Client 2<br/>America]
    A --> B3[Client 3<br/>Africa / Middle East]

    B1 --> C1[Local Traffic Windows]
    B2 --> C2[Local Traffic Windows]
    B3 --> C3[Local Traffic Windows]

    C1 --> D1[Local Model Training<br/>Logistic Regression]
    C2 --> D2[Local Model Training<br/>Logistic Regression]
    C3 --> D3[Local Model Training<br/>Logistic Regression]

    D1 --> E[Kafka Topic<br/>fl.local.models]
    D2 --> E
    D3 --> E

    E --> F[Global Aggregator<br/>FedAvg]

    F --> G[Kafka Topic<br/>fl.global.model]

    G --> B1
    G --> B2
    G --> B3

    G --> H[Evaluation<br/>Federated vs Centralized]
```

---

## 4. Architecture Explanation

L’architecture proposée repose sur Apache Kafka comme système de messagerie central. Les données de trafic aérien sont collectées en temps réel depuis l’API OpenSky par un producteur Kafka, puis publiées dans le topic `flights.raw`.

Plusieurs consommateurs Kafka traitent ensuite ces données selon des responsabilités distinctes :

- affichage en temps réel ;
- analyse statistique ;
- détection d’alertes ;
- filtrage et nettoyage des données ;
- stockage dans une base NoSQL Neo4j ;
- apprentissage fédéré.

Les données nettoyées sont publiées dans le topic `flights.filtered`, puis exploitées par deux composants principaux : un consommateur de stockage qui insère les événements dans Neo4j sous forme de graphe, et des clients d’apprentissage fédéré qui entraînent localement des modèles de prédiction de densité du trafic aérien.

Dans la partie Federated Learning, chaque client régional construit localement des fenêtres temporelles de trafic et entraîne un modèle de régression logistique. Les données brutes ne sont jamais envoyées au serveur central. Seuls les paramètres du modèle local sont publiés dans le topic `fl.local.models`.

L’agrégateur applique ensuite la méthode FedAvg afin de produire un modèle global, publié dans le topic `fl.global.model`.

---

## 5. Kafka Topics

| Topic | Rôle |
|---|---|
| `flights.raw` | Données brutes reçues depuis OpenSky API |
| `flights.filtered` | Données nettoyées et validées |
| `flights.analytics` | Résultats analytiques en temps réel |
| `flights.alerts` | Alertes générées à partir des règles métier |
| `fl.local.models` | Paramètres des modèles locaux envoyés par les clients fédérés |
| `fl.global.model` | Modèle global agrégé par FedAvg |

---

## 6. Neo4j Graph Model

```mermaid
flowchart LR
    A[Aircraft<br/>icao24] -->|ORIGIN_FROM| B[Country<br/>name]
    A -->|HAS_EVENT| C[FlightEvent<br/>position, altitude, speed, timestamp]
```

Neo4j est utilisé pour représenter les relations entre les avions, leurs pays d’origine et les événements de vol collectés en temps réel.

---

## 7. Federated Learning Workflow

1. Chaque client régional consomme les données nettoyées depuis `flights.filtered`.
2. Chaque client construit localement des fenêtres temporelles de trafic.
3. Chaque client entraîne localement un modèle de prédiction de densité du trafic aérien.
4. Les données restent locales.
5. Seuls les paramètres du modèle local sont envoyés dans `fl.local.models`.
6. L’agrégateur applique FedAvg.
7. Le modèle global est publié dans `fl.global.model`.
8. Les clients peuvent récupérer le modèle global pour améliorer les cycles suivants.

---

## 8. Evaluation

L’évaluation compare :

- le modèle global fédéré ;
- un modèle centralisé classique entraîné sur les données historiques stockées dans Neo4j.

Les résultats sont sauvegardés dans :

```text
results/fl_evaluation_results.json
```

Ces résultats sont ensuite affichés dans le tableau de bord Streamlit.
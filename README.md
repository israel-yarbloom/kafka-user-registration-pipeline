# Kafka User Registration Pipeline

An event-driven microservices system for user registration. A **FastAPI** service publishes registration events to **Apache Kafka**, and a separate consumer service stores them in **MongoDB**. Everything runs with **Docker Compose**.

![Python](https://img.shields.io/badge/Python-3776AB?logo=python&logoColor=white)
![FastAPI](https://img.shields.io/badge/FastAPI-009688?logo=fastapi&logoColor=white)
![Apache Kafka](https://img.shields.io/badge/Apache%20Kafka-231F20?logo=apachekafka&logoColor=white)
![MongoDB](https://img.shields.io/badge/MongoDB-47A248?logo=mongodb&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-2496ED?logo=docker&logoColor=white)

## Architecture

```
Client ── POST /register ──► API service (FastAPI)
                                  │  produce
                                  ▼
                     Kafka topic: users.registered  (KRaft mode, no ZooKeeper)
                                  │  consume
                                  ▼
                         Consumer service ──► MongoDB (users collection)
```

- **API service** validates the request with Pydantic, adds a UUID and a timestamp, and publishes the user as a JSON event.
- **Kafka** runs as a single broker in KRaft mode (broker and controller in one node).
- **Consumer service** subscribes to `users.registered` and writes each event to MongoDB. It retries the Kafka and MongoDB connections on startup.

The API never talks to the database directly. The two services are decoupled through Kafka, so each one can be scaled or restarted on its own.

## Project structure

```
.
├── app/                  # Producer: FastAPI service
│   ├── main.py           # POST /register endpoint
│   ├── models.py         # Pydantic user model
│   ├── producer.py       # Kafka producer
│   └── Dockerfile
├── kafka-consumer/       # Consumer: Kafka → MongoDB
│   ├── consumer.py
│   └── Dockerfile
├── docker-compose.yaml
└── .env.example
```

## Getting started

**Requirements:** Docker and Docker Compose.

```bash
cp .env.example .env          # then set your own values
docker compose up -d --build
```

The API is available at `http://localhost:8000`, with interactive docs at `http://localhost:8000/docs`.

### Register a user

```bash
curl -X POST http://localhost:8000/register \
  -H "Content-Type: application/json" \
  -d '{"full_name": "Dana Levi", "email": "dana@example.com", "age": 28, "phone": "0500000000", "city": "Haifa"}'
```

### See the event flow

```bash
docker compose logs -f consumer
```

## Configuration

| Variable | Used by | Description |
|---|---|---|
| `MONGO_USER` | MongoDB, consumer | Database root user |
| `MONGO_PASSWORD` | MongoDB, consumer | Database root password |
| `MONGO_DATABASE_NAME` | Consumer | Database to write users to |
| `KAFKA_HOST` / `KAFKA_PORT` | API, consumer | Kafka bootstrap server (set in Compose) |

## What I practiced

- Event-driven design with a producer and a consumer decoupled by a message broker
- Running Kafka in KRaft mode with Docker
- Request validation with Pydantic
- Service health checks and connection retries in a multi-container setup
- Keeping credentials out of the code with environment variables

## Possible next steps

- Add a dead-letter topic for events that fail to save
- Add a read endpoint that queries MongoDB
- Add tests and a CI pipeline

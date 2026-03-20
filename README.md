# NanoLink

![Go](https://img.shields.io/badge/Go-1.22-00ADD8?style=flat&logo=go)
![MongoDB](https://img.shields.io/badge/MongoDB-6-47A248?style=flat&logo=mongodb)
![Redis](https://img.shields.io/badge/Redis-7-DC382D?style=flat&logo=redis)
![Kafka](https://img.shields.io/badge/Kafka-Streaming-231F20?style=flat&logo=apachekafka)
![Terraform](https://img.shields.io/badge/Terraform-1.5+-7B42BC?style=flat&logo=terraform)
![Kubernetes](https://img.shields.io/badge/Kubernetes-K3s-326CE5?style=flat&logo=kubernetes)
![CI](https://img.shields.io/github/actions/workflow/status/CoderXAyush/NanoLink/ci.yml?label=CI&logo=github)

A production-grade distributed URL shortener built to handle high-throughput traffic. The system addresses real distributed systems challenges: **unique ID generation across replicas**, **cache-first reads for sub-10ms latency**, and **non-blocking analytics via message queues**.

---

## Architecture

```
                    ┌─────────────────────────────────────────────┐
                    │                 NanoLink                     │
                    └─────────────────────────────────────────────┘

    WRITE PATH                                       READ PATH
    ──────────                                       ─────────
    POST /api/v1/shorten                             GET /{shortCode}
         │                                                │
         ▼                                                ▼
    ┌──────────┐    Reserve ID Block    ┌───────┐    ┌──────────┐
    │   API    │ ◄────────────────────► │ Redis │ ◄──│   API    │
    │  Server  │     (INCRBY 1000)      │ Cache │    │  Server  │
    └──────────┘                        └───────┘    └──────────┘
         │                                                │
         │  Store mapping                                 │ Cache miss
         ▼                                                ▼
    ┌──────────┐                                    ┌──────────┐
    │ MongoDB  │ ◄──────────────────────────────────│ MongoDB  │
    │ (links)  │                                    │ (links)  │
    └──────────┘                                    └──────────┘
                                                         │
                                                         │ Async (goroutine)
                                                         ▼
                                                    ┌──────────┐
                                                    │  Kafka   │
                                                    │ (clicks) │
                                                    └──────────┘
                                                         │
                                                         ▼
                                                    ┌──────────┐
                                                    │ Analytics│
                                                    │  Worker  │
                                                    └──────────┘
                                                         │
                                                         ▼
                                                    ┌──────────┐
                                                    │ MongoDB  │
                                                    │(analytics│
                                                    └──────────┘
```

The system splits into three decoupled components:

| Component | Purpose |
| :--- | :--- |
| **API Server** | Handles URL shortening (write) and redirection (read). Uses Redis for caching and atomic ID block reservation. |
| **Analytics Worker** | Kafka consumer that processes click events in the background and writes aggregated stats to MongoDB. |
| **Infrastructure** | VPC, ElastiCache Redis, and K3s cluster on AWS, fully provisioned via Terraform modules. |

---

## Tech Stack

| Technology | Role |
| :--- | :--- |
| **Go 1.22** | Backend services. Goroutines handle concurrent requests with minimal memory overhead. |
| **Redis 7** | Two purposes: (1) URL cache for sub-10ms reads, (2) atomic counters (`INCRBY`) for distributed ID block reservation. |
| **MongoDB 6** | Persistent storage for URL mappings (`links` collection) and click analytics (`analytics` collection). |
| **Apache Kafka** | Decouples click tracking from the redirect path. Users get redirected instantly; analytics are processed asynchronously. |
| **Terraform** | Infrastructure as Code for AWS. Modular design with separate networking, database, and cluster modules. |
| **Kubernetes (K3s)** | Container orchestration with Kustomize for environment-specific configuration (dev/prod). |
| **Docker** | Multi-stage builds producing minimal container images with both API server and analytics worker binaries. |

---

## Repository Structure

```
NanoLink/
├── application/                    # Application source code
│   ├── cmd/
│   │   ├── api-server/             # HTTP server entrypoint
│   │   │   └── main.go
│   │   └── analytics-worker/       # Kafka consumer entrypoint
│   │       └── main.go
│   ├── internal/
│   │   ├── base62/                 # Base62 encoding/decoding
│   │   │   ├── base62.go
│   │   │   └── base62_test.go
│   │   └── store/                  # Distributed ID generator (Redis-backed)
│   │       └── generator.go
│   ├── Dockerfile                  # Multi-stage build
│   ├── go.mod
│   └── go.sum
├── infrastructure/                 # Terraform IaC
│   ├── modules/
│   │   ├── networking/             # VPC, subnets, route tables, IGW
│   │   ├── database/               # ElastiCache Redis cluster
│   │   └── cluster/                # K3s on EC2 with Helm
│   └── environments/
│       ├── dev/                    # Dev environment configuration
│       └── prod/                   # Prod environment configuration
├── k8s/                            # Kubernetes manifests
│   ├── base/                       # Base deployment + service
│   │   ├── deployment.yaml
│   │   ├── service.yaml
│   │   └── kustomization.yaml
│   └── overlays/
│       └── dev/                    # Dev-specific patches
│           └── kustomization.yaml
├── docker-compose.yml              # Local development stack
├── .github/workflows/ci.yml        # CI pipeline
├── .env.example                    # Environment variable reference
└── .gitignore
```

---

## How It Works

### URL Shortening (Write Path)

1. Client sends `POST /api/v1/shorten` with a long URL.
2. API server calls `IDGenerator.GetID()` which reserves blocks of 1,000 IDs from Redis via atomic `INCRBY`. This avoids a Redis round-trip for every single request.
3. The numeric ID is encoded to a Base62 string (alphabet: `a-zA-Z0-9`), producing short codes like `cAi4`.
4. The mapping is persisted to MongoDB and cached in Redis with a 24-hour TTL.
5. The short URL is returned to the client.

### Redirection (Read Path)

1. Client hits `GET /{shortCode}`.
2. API server checks Redis first. On a cache hit, it redirects immediately (< 10ms).
3. On a cache miss, it falls back to MongoDB, caches the result, then redirects.
4. A click event is fired asynchronously to Kafka via a goroutine so the user is never blocked.

### Analytics Processing (Background)

1. The analytics worker consumes the `clicks` Kafka topic.
2. Each click event increments a counter in MongoDB's `analytics` collection using `$inc` with upsert.
3. The worker runs independently and can be scaled separately from the API server.

---

## Getting Started

### Prerequisites

- [Go 1.22+](https://go.dev/dl/)
- [Docker](https://docs.docker.com/get-docker/) and Docker Compose
- [Terraform 1.5+](https://developer.hashicorp.com/terraform/downloads) (for infrastructure provisioning)
- [kubectl](https://kubernetes.io/docs/tasks/tools/) (for Kubernetes deployment)
- AWS CLI configured with credentials (for infrastructure provisioning)

### Local Development (Docker Compose)

The fastest way to run the full stack locally:

```bash
# Clone the repository
git clone https://github.com/CoderXAyush/NanoLink.git
cd NanoLink

# Start all services (API, Worker, Redis, MongoDB, Kafka, Zookeeper)
docker compose up --build
```

This starts the API server on `http://localhost:8080`.

### Running Without Docker

If you prefer running Go services directly, start the dependencies first:

```bash
# Start infrastructure services only
docker compose up redis mongo kafka zookeeper -d

# In one terminal: start the API server
cd application
go run cmd/api-server/main.go

# In another terminal: start the analytics worker
cd application
go run cmd/analytics-worker/main.go
```

### Environment Variables

Copy `.env.example` to `.env` and adjust as needed. All variables have sensible defaults for local development:

| Variable | Default | Description |
| :--- | :--- | :--- |
| `APP_PORT` | `8080` | Port the API server listens on |
| `REDIS_ADDR` | `localhost:6379` | Redis connection address |
| `MONGO_URI` | `mongodb://localhost:27017` | MongoDB connection string |
| `KAFKA_BROKERS` | `localhost:9092` | Kafka broker addresses (comma-separated) |

---

## API Reference

### Shorten a URL

```bash
curl -X POST http://localhost:8080/api/v1/shorten \
  -H "Content-Type: application/json" \
  -d '{"long_url": "https://example.com/very/long/path"}'
```

**Response:**

```json
{
  "short_code": "cAi4",
  "short_url": "http://localhost:8080/cAi4"
}
```

### Redirect

```bash
curl -L http://localhost:8080/cAi4
# → 302 redirect to https://example.com/very/long/path
```

### Health Check

```bash
curl http://localhost:8080/
```

**Response:**

```json
{"service": "NanoLink", "status": "ok"}
```

---

## Testing

### Unit Tests

```bash
cd application
go test ./... -v
```

### Benchmarks

```bash
cd application
go test ./internal/base62/ -bench=. -benchmem
```

---

## Infrastructure (Terraform)

Infrastructure is organized into reusable modules under `infrastructure/modules/` with environment-specific configurations under `infrastructure/environments/`.

| Module | Resources |
| :--- | :--- |
| `networking` | VPC, public/private subnets, Internet Gateway, route tables |
| `database` | ElastiCache Redis (cache.t3.micro, Redis 7) |
| `cluster` | EC2 instance with K3s and Helm installed via user_data |

### Provision Dev Environment

```bash
cd infrastructure/environments/dev

terraform init
terraform plan -out=tfplan
terraform apply tfplan
```

**Outputs:** `k3s_public_ip`, `redis_endpoint`

> **Important:** Never commit `.tfvars` or `.tfstate` files. These are excluded in `.gitignore`.

---

## Kubernetes Deployment

Manifests use [Kustomize](https://kustomize.io/) for environment-specific configuration.

### Preview Manifests

```bash
kubectl kustomize k8s/overlays/dev
```

### Deploy

```bash
kubectl apply -k k8s/overlays/dev
```

### Update Image

```bash
cd k8s/overlays/dev
kustomize edit set image nanolink-image=coderxayush/nanolink:v2.0.0
kubectl apply -k .
```

---

## CI Pipeline

The GitHub Actions workflow (`.github/workflows/ci.yml`) runs on every push and PR to `main`:

1. Checks out code and sets up Go 1.22
2. Downloads dependencies from `application/go.mod`
3. Runs unit tests with `-short` flag (skips integration tests requiring Kafka/Mongo)
4. Verifies both binaries compile successfully
5. Builds the Docker image

---

## License

This project is open source and available under the [MIT License](LICENSE).

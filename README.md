# Inventory replication lab (Go)

One Primary, one Secondary, and a Go client demonstrate asynchronous inventory replication. Both replicas start with `stock = 10`. Writes update the Primary immediately and enter an ordered queue for delivery to the Secondary.

## Architecture

```mermaid
flowchart TD
    C[Go client] -->|Read or write| P[Primary :8080]
    C -->|Read| S[Secondary :8081]
    P --> Q[Ordered in-memory queue]
    Q -->|Asynchronous HTTP replication| S
```

The replication worker checks the queue every 100 ms and retries failed deliveries in order. Versions prevent older updates from overwriting newer inventory. Pausing replication holds deliveries while the Primary continues accepting writes.

## Run the program

Prerequisite: Go 1.26 or later. No external dependencies are required. Run these commands from the repository root in three terminals.

Terminal 1 - Secondary:

```sh
go run ./cmd/replica -role secondary -addr 127.0.0.1:8081
```

Terminal 2 - Primary:

```sh
go run ./cmd/replica -role primary -addr 127.0.0.1:8080 -secondary http://127.0.0.1:8081
```

Terminal 3 - automated demo:

```sh
go run ./cmd/client -command demo
```

The demo checks successful replication, a stale read during a pause, and convergence after replication resumes. Alternatively, run the manual sequence below in Terminal 3 with both replicas running. Stop the servers with Ctrl+C when finished.

## Evidence

### 1. Successful replication

Write `10` to the Primary and read both replicas:

```sh
go run ./cmd/client -command write -stock 10
go run ./cmd/client -command read -url http://127.0.0.1:8080
go run ./cmd/client -command read -url http://127.0.0.1:8081
```

![Successful replication: both replicas return stock 10 with matching versions](docs/screenshots/01-replication.png)

*Figure 1. The Primary accepts the write, and both replicas return stock 10 with matching versions after replication.*

### 2. Stale read

Pause replication, update the Primary to `9`, and read both replicas:

```sh
go run ./cmd/client -command pause
go run ./cmd/client -command write -stock 9
go run ./cmd/client -command read -url http://127.0.0.1:8080
go run ./cmd/client -command read -url http://127.0.0.1:8081
```

![Stale read: Primary returns stock 9 while the paused Secondary returns stock 10](docs/screenshots/02-stale-read.png)

*Figure 2. The Primary returns stock 9 while the Secondary still returns stock 10, demonstrating a stale read.*

### 3. Recovery and convergence

Resume replication and read both replicas again:

```sh
go run ./cmd/client -command resume
go run ./cmd/client -command read -url http://127.0.0.1:8080
go run ./cmd/client -command read -url http://127.0.0.1:8081
```

![Recovery: both replicas return stock 9 with matching versions after replication resumes](docs/screenshots/03-convergence.png)

*Figure 3. After replication resumes, both replicas return stock 9 with matching versions.*

## Tests

```sh
go test ./...
go vet ./...
```

## Reflection

Reading from a nearby replica can reduce latency and spread read traffic across servers. Because replication is asynchronous, that replica may still contain an older value when a write has already reached the Primary. Guaranteeing the latest value requires coordinating with the authoritative replica or waiting for replication, which adds latency and may prevent a read from completing during a failure. This lab favors fast local reads and eventual convergence, so the client must accept temporary stale results.

Inventory and queued writes are held in memory. Recovery means resuming replication while both processes remain running.

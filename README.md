# Zomato — Event-Driven Microservices Demo (Kafka)

A small food-delivery backend that demonstrates the **publish/subscribe fan-out**
pattern with Apache Kafka. One service publishes an order event; three independent
services react to it — none of them call each other directly.

```
                                    ┌──────────────────────┐
   POST /orders                     │  order-created topic │
  ┌───────────────┐   publish       │      (Kafka)         │
  │ order-service │ ───────────────▶│                      │
  │  (FastAPI)    │                 └──────────┬───────────┘
  └───────────────┘                            │ fan-out (3 consumer groups)
                          ┌───────────────────┼───────────────────┐
                          ▼                   ▼                   ▼
                 ┌──────────────────┐ ┌─────────────────┐ ┌─────────────────┐
                 │ notification-svc │ │ restaurant-svc  │ │ delivery-svc    │
                 │  sends SMS/email │ │ confirms order  │ │ assigns agent   │
                 └──────────────────┘ └─────────────────┘ └─────────────────┘
```

Each consumer uses its **own Kafka consumer group**, so every service
independently receives **every** order event (fan-out). The `order_id` is used as
the Kafka message key, so all events for one order land on the same partition
(ordered delivery).

---

## Project layout

| Path | Role |
|------|------|
| `kafka-core/` | Shared `KafkaProducer` / `KafkaConsumer` wrapper classes |
| `order-service/` | FastAPI HTTP API. `POST /orders` publishes an `order-created` event |
| `notification-service/` | Kafka consumer → "sends" SMS/email |
| `restaurant-service/` | Kafka consumer → confirms the order |
| `delivery-service/` | Kafka consumer → assigns a delivery agent |
| `.venv/` | Project-local Python environment (isolated dependencies) |
| `reset-and-start-kafka.ps1` | Helper to (reset and) start the Kafka broker |

---

## Prerequisites

- **Java** (required by Kafka) — verify with `java -version`
- **Apache Kafka 4.2.0** installed at `C:\kafka_2.13-4.2.0`
  (Kafka 4.x runs in **KRaft mode** — no ZooKeeper needed)
- **Python 3.12** — used to create the project virtual environment

> All Python dependencies are installed into the project-local `.venv` so they
> stay isolated from any system / Anaconda Python.

### First-time Python setup (already done, but here for reproducibility)

```powershell
cd C:\Users\jainnayan\My-Projs\Zomato
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install fastapi "uvicorn[standard]" kafka-python pydantic
```

---

## How to start (5 terminals)

Run each block in its **own** PowerShell terminal. Keep them all open.

### Terminal 1 — Kafka broker

```powershell
cd C:\Users\jainnayan\My-Projs\Zomato
.\reset-and-start-kafka.ps1 -Reset     # first run / clean slate
# .\reset-and-start-kafka.ps1          # later runs (keeps existing data)
```

Wait until you see **`Kafka Server started`** before starting anything else.

> `-Reset` wipes the local Kafka data dir (`C:\tmp\kraft-combined-logs`) and
> reformats fresh storage. Use it the first time and whenever the broker won't
> start (see Troubleshooting).

### Terminal 2 — Order service (HTTP API on port 8000)

```powershell
cd C:\Users\jainnayan\My-Projs\Zomato\order-service
..\.venv\Scripts\uvicorn.exe main:app --reload --port 8000
```

### Terminals 3, 4, 5 — the three consumers

```powershell
cd C:\Users\jainnayan\My-Projs\Zomato\notification-service ; ..\.venv\Scripts\python.exe main.py
cd C:\Users\jainnayan\My-Projs\Zomato\restaurant-service   ; ..\.venv\Scripts\python.exe main.py
cd C:\Users\jainnayan\My-Projs\Zomato\delivery-service     ; ..\.venv\Scripts\python.exe main.py
```

> **Tip:** instead of the full `..\.venv\Scripts\...` path, you can activate the
> venv once per terminal with `C:\Users\jainnayan\My-Projs\Zomato\.venv\Scripts\Activate.ps1`
> and then just use `uvicorn` / `python` directly. If activation is blocked, run
> `Set-ExecutionPolicy -Scope Process RemoteSigned` first.

---

## Send a test order

### Easiest — Swagger UI
Open **http://localhost:8000/docs** → expand `POST /orders` → **Try it out** →
**Execute**.

### PowerShell (recommended over curl on Windows)

```powershell
$body = @{
    customer_name   = 'Nayan'
    restaurant_name = 'Biryani House'
    items           = @('Chicken Biryani', 'Coke')
    total_amount    = 450
} | ConvertTo-Json

Invoke-RestMethod -Uri http://localhost:8000/orders -Method Post -ContentType 'application/json' -Body $body
```

Expected response:

```json
{ "order_id": "<uuid>", "status": "CREATED", "message": "Order received and event published to Kafka" }
```

You should then see all three consumer terminals log their reaction to that order.

### Using curl on Windows PowerShell

Windows **PowerShell 5.1 strips quotes** when passing inline JSON to `curl.exe`,
so inline `-d '{...}'` fails with a JSON decode error. Feed the body from a file
instead:

```powershell
$body = '{"customer_name":"Nayan","restaurant_name":"Biryani House","items":["Chicken Biryani","Coke"],"total_amount":450}'
$body | Out-File -Encoding ascii order.json
curl.exe -X POST http://localhost:8000/orders -H "Content-Type: application/json" -d "@order.json"
```

---

## Stopping

Press **Ctrl+C** in each terminal. All services shut down gracefully.

---

## Configuration

| Variable | Default | Notes |
|----------|---------|-------|
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` | Set before launching any service to point at a different broker |
| Topic name | `order-created` | Shared by the producer and all consumers |

Example:

```powershell
$env:KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"
```

---

## Troubleshooting

### Broker shuts down: *"all log dirs ... have failed"* / *"being used by another process"*
This is the known **Kafka-on-Windows segment-rename bug** ([KAFKA-1194](https://issues.apache.org/jira/browse/KAFKA-1194)):
when Kafka's retention task tries to delete an old log segment, Windows refuses to
rename the memory-mapped file and the broker marks the dir failed.

Mitigations already applied to `config\server.properties`:
- `log.retention.hours=-1` and `log.retention.ms=-1` — disables time-based
  retention so the buggy cleanup task does not run.

To recover, reset the data dir:

```powershell
.\reset-and-start-kafka.ps1 -Reset
```

### `TypeError: Router.__init__() got an unexpected keyword argument 'on_startup'`
A FastAPI/Starlette version mismatch in a shared/Anaconda Python. Fixed by using
the project-local `.venv` (see setup above) — always launch the Python services
via `.\.venv\Scripts\...`, **not** system/Anaconda Python.

### Port 9092 already in use
A broker is still running. Stop it (Ctrl+C in its terminal) before starting a new
one. `reset-and-start-kafka.ps1` warns you if the port is busy.

### Consumers can't connect to Kafka
Always start **Terminal 1 (the broker) first** and wait for
`Kafka Server started`, then start the services.

---

## What to observe

Sending one order produces **three independent reactions** — that fan-out is the
whole point of the demo:

- **notification-service** → `Sending SMS/Email notification for order <id> ...`
- **restaurant-service** → `Restaurant confirmed order <id> ...`
- **delivery-service** → `Assigned delivery agent for order <id> ...`

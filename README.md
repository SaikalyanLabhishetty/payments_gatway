# Payment Processing System

This repository now includes a FastAPI-based payment processing assignment implementation in `payment.py`.

## Features

- Payment lifecycle with `Pending`, `Processing`, `Success`, and `Failed`
- Idempotent payment creation using the `Idempotency-Key` header
- Concurrency protection to block parallel processing of the same payment
- Retry handling with exponential backoff
- Simulated external gateway with success, failure, timeout, and webhook behavior
- Webhook handling for early, duplicate, and conflicting callbacks
- Lifecycle event logging for observability
- Automated unit tests for core flows and edge cases

## Project Files

- `payment.py`: FastAPI app, payment domain models, service, retry scheduler, and gateway simulator
- `tests/test_payment.py`: unit tests for payment flows and failure scenarios
- `pyproject.toml`: project metadata and dependencies

## Setup

Install dependencies with Poetry:

```bash
poetry install
```

## Run

Start the API with Poetry:

```bash
poetry run uvicorn payment:app --reload
```

Open:

- `http://127.0.0.1:8000/docs`

## Test

```bash
poetry run python -m unittest discover -s tests -v
```

## Main Endpoints

- `POST /payments`
- `GET /payments/{payment_id}`
- `POST /payments/{payment_id}/process`
- `POST /webhooks/gateway`

## Notes

This implementation uses in-memory storage for simplicity. In a production system, the next step would be replacing the repository and retry scheduler with a persistent database and a queue/worker setup.

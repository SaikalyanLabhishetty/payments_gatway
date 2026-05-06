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

## Implementation Overview

`payment.py` is a self-contained FastAPI payment system built for the assignment, not a real payment integration.

- The main FastAPI app is created in `payment.py`.
- The core processing logic is handled by the `PaymentService` class.
- The external payment provider is simulated through `SimulatedGateway`.

## Provider Used

This project does not use Stripe, Razorpay, PayPal, or any live provider.

Instead, it uses a custom `SimulatedGateway` that behaves like an external payment gateway. It can:

- return success
- return failure
- return timeout
- send early webhook callbacks
- send duplicate webhook callbacks
- send conflicting webhook callbacks

This was done intentionally because the assignment asked for external gateway simulation and real-world failure handling.

## What `payment.py` Uses

- `FastAPI` for the API endpoints
- `Pydantic` models for request and response validation
- `asyncio` for concurrency control, background processing, retries, and locking
- `InMemoryPaymentRepository` to store payments and idempotency mappings
- per-payment `asyncio.Lock` to prevent parallel processing of the same payment
- `Idempotency-Key` header handling plus a request fingerprint hash
- `AsyncRetryScheduler` for retry execution with exponential backoff
- logging through `logger` and `payment.add_event(...)`
- a payment state machine with:
  - `Pending`
  - `Processing`
  - `Success`
  - `Failed`

## API Routes

- `POST /payments`
  Creates a payment, validates idempotency, and starts background processing.

- `GET /payments/{payment_id}`
  Returns the latest status and details of a payment.

- `POST /payments/{payment_id}/process`
  Manually triggers processing for an existing payment while still enforcing concurrency protection.

- `POST /webhooks/gateway`
  Simulates asynchronous gateway callbacks and safely handles duplicate, early, or conflicting updates.

## Payment Flow

1. `POST /payments` creates a payment and checks idempotency.
2. The system starts background processing.
3. `PaymentService.process_payment()` moves the payment into `Processing`, calls the simulated gateway, and updates state safely.
4. If the gateway times out, the service schedules a retry using exponential backoff.
5. If a webhook arrives early, arrives twice, or conflicts with the synchronous response, `handle_gateway_webhook()` reconciles it safely.

## Summary

In short, this file uses:

- a mocked payment provider
- FastAPI
- Pydantic
- asyncio locks
- retry scheduling
- idempotency handling
- webhook reconciliation
- in-memory storage

The goal is to demonstrate backend design patterns for payment systems rather than integrate a live payment gateway.

## Assignment Coverage

This implementation is designed to cover the assignment requirements end to end.

- Payment lifecycle:
  supports `Pending`, `Processing`, `Success`, and `Failed`
- Failure handling and retry logic:
  includes limited retry attempts with exponential backoff
- Idempotency:
  prevents duplicate payment creation using the `Idempotency-Key` header and request fingerprinting
- Concurrency control:
  prevents parallel processing of the same payment using per-payment locks
- External gateway simulation:
  simulates success, failure, timeout, delayed callbacks, duplicate callbacks, and conflicting callbacks
- Webhook and callback handling:
  safely handles asynchronous, early, duplicate, and conflicting gateway updates
- Data consistency:
  keeps payment state transitions controlled through the service layer and reconciliation logic
- Error handling:
  covers invalid inputs, missing headers, failures, retries, timeouts, and race-condition scenarios
- Logging and observability:
  records payment lifecycle events through structured event logging
- Testing:
  includes tests for idempotency, retries, concurrency protection, webhook races, and conflicting callbacks

So the repository is not just a basic API example; it is intentionally built to address the full scope of the backend assignment.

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

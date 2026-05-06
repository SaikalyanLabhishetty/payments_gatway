from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import random
import uuid
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from enum import Enum
from typing import Awaitable, Callable, Protocol

from fastapi import FastAPI, Header, HTTPException, Response, status
from pydantic import BaseModel, ConfigDict, Field


logger = logging.getLogger("payment-service")
if not logger.handlers:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


class PaymentStatus(str, Enum):
    PENDING = "Pending"
    PROCESSING = "Processing"
    SUCCESS = "Success"
    FAILED = "Failed"


class GatewayResultType(str, Enum):
    SUCCESS = "success"
    FAILED = "failed"
    TIMEOUT = "timeout"


class TerminalSource(str, Enum):
    GATEWAY = "gateway"
    WEBHOOK = "webhook"
    LOCAL_TIMEOUT = "local-timeout"


class PaymentCreateRequest(BaseModel):
    amount: float = Field(gt=0)
    currency: str = Field(min_length=3, max_length=3)
    merchant_reference: str = Field(min_length=1, max_length=100)
    max_attempts: int = Field(default=3, ge=1, le=10)


class PaymentEventView(BaseModel):
    timestamp: datetime
    event: str
    detail: str


class PaymentView(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: str
    amount: float
    currency: str
    merchant_reference: str
    status: PaymentStatus
    attempts: int
    max_attempts: int
    idempotency_key: str
    failure_reason: str | None
    gateway_reference: str | None
    next_retry_at: datetime | None
    version: int
    created_at: datetime
    updated_at: datetime
    events: list[PaymentEventView]


class WebhookPayload(BaseModel):
    event_id: str
    payment_id: str
    gateway_reference: str | None = None
    status: GatewayResultType
    reason: str | None = None


@dataclass
class PaymentEvent:
    timestamp: datetime
    event: str
    detail: str


@dataclass
class PaymentRecord:
    id: str
    amount: float
    currency: str
    merchant_reference: str
    idempotency_key: str
    request_hash: str
    max_attempts: int
    status: PaymentStatus = PaymentStatus.PENDING
    attempts: int = 0
    failure_reason: str | None = None
    gateway_reference: str | None = None
    next_retry_at: datetime | None = None
    version: int = 0
    created_at: datetime = field(default_factory=utc_now)
    updated_at: datetime = field(default_factory=utc_now)
    active_operation_id: str | None = None
    terminal_source: TerminalSource | None = None
    processed_webhook_ids: set[str] = field(default_factory=set)
    events: list[PaymentEvent] = field(default_factory=list)

    def add_event(self, event: str, detail: str) -> None:
        self.version += 1
        self.updated_at = utc_now()
        self.events.append(PaymentEvent(timestamp=self.updated_at, event=event, detail=detail))
        logger.info(
            "payment_event payment_id=%s status=%s version=%s event=%s detail=%s",
            self.id,
            self.status.value,
            self.version,
            event,
            detail,
        )


class GatewayChargeRequest(BaseModel):
    payment_id: str
    external_idempotency_key: str
    amount: float
    currency: str
    merchant_reference: str
    attempt_number: int


class GatewayResult(BaseModel):
    result_type: GatewayResultType
    gateway_reference: str
    reason: str | None = None
    retryable: bool = False


class PaymentGateway(Protocol):
    async def charge(
        self,
        request: GatewayChargeRequest,
        webhook_handler: Callable[[WebhookPayload], Awaitable[None]],
    ) -> GatewayResult: ...


class RetryScheduler(Protocol):
    async def schedule(
        self,
        payment_id: str,
        delay_seconds: float,
        callback: Callable[[], Awaitable[None]],
    ) -> None: ...

    async def shutdown(self) -> None: ...


class AsyncRetryScheduler:
    def __init__(self, sleep_func: Callable[[float], Awaitable[None]] = asyncio.sleep) -> None:
        self._sleep = sleep_func
        self._tasks: dict[str, asyncio.Task[None]] = {}
        self._lock = asyncio.Lock()

    async def schedule(
        self,
        payment_id: str,
        delay_seconds: float,
        callback: Callable[[], Awaitable[None]],
    ) -> None:
        async with self._lock:
            existing = self._tasks.get(payment_id)
            if existing and not existing.done():
                return

            async def runner() -> None:
                try:
                    await self._sleep(delay_seconds)
                    await callback()
                except asyncio.CancelledError:
                    raise
                except Exception:
                    logger.exception("retry_scheduler_failed payment_id=%s", payment_id)
                finally:
                    async with self._lock:
                        self._tasks.pop(payment_id, None)

            self._tasks[payment_id] = asyncio.create_task(runner())

    async def shutdown(self) -> None:
        async with self._lock:
            tasks = list(self._tasks.values())
            self._tasks.clear()
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)


class InMemoryPaymentRepository:
    def __init__(self) -> None:
        self._payments: dict[str, PaymentRecord] = {}
        self._idempotency_index: dict[str, tuple[str, str]] = {}
        self._store_lock = asyncio.Lock()
        self._payment_locks: dict[str, asyncio.Lock] = {}

    @staticmethod
    def _fingerprint(request: PaymentCreateRequest) -> str:
        payload = json.dumps(request.model_dump(), sort_keys=True)
        return hashlib.sha256(payload.encode("utf-8")).hexdigest()

    async def create_or_get(
        self,
        request: PaymentCreateRequest,
        idempotency_key: str,
    ) -> tuple[PaymentRecord, bool]:
        fingerprint = self._fingerprint(request)
        async with self._store_lock:
            existing = self._idempotency_index.get(idempotency_key)
            if existing:
                previous_fingerprint, payment_id = existing
                if previous_fingerprint != fingerprint:
                    raise ValueError("Idempotency key reused with a different payload.")
                return self._payments[payment_id], False

            payment_id = str(uuid.uuid4())
            payment = PaymentRecord(
                id=payment_id,
                amount=request.amount,
                currency=request.currency.upper(),
                merchant_reference=request.merchant_reference,
                idempotency_key=idempotency_key,
                request_hash=fingerprint,
                max_attempts=request.max_attempts,
            )
            payment.add_event("payment_created", "Payment created and queued for processing.")
            self._payments[payment_id] = payment
            self._payment_locks[payment_id] = asyncio.Lock()
            self._idempotency_index[idempotency_key] = (fingerprint, payment_id)
            return payment, True

    async def get(self, payment_id: str) -> PaymentRecord | None:
        return self._payments.get(payment_id)

    async def get_lock(self, payment_id: str) -> asyncio.Lock:
        payment = self._payment_locks.get(payment_id)
        if payment is None:
            raise KeyError(payment_id)
        return payment


@dataclass
class GatewayLedgerEntry:
    result: GatewayResult


class SimulatedGateway:
    def __init__(
        self,
        *,
        seed: int | None = None,
        success_rate: float = 0.6,
        failure_rate: float = 0.2,
        timeout_rate: float = 0.2,
        min_delay_seconds: float = 0.05,
        max_delay_seconds: float = 0.3,
        early_webhook_rate: float = 0.2,
        duplicate_webhook_rate: float = 0.3,
        conflicting_webhook_rate: float = 0.1,
    ) -> None:
        self._random = random.Random(seed)
        self._success_rate = success_rate
        self._failure_rate = failure_rate
        self._timeout_rate = timeout_rate
        self._min_delay_seconds = min_delay_seconds
        self._max_delay_seconds = max_delay_seconds
        self._early_webhook_rate = early_webhook_rate
        self._duplicate_webhook_rate = duplicate_webhook_rate
        self._conflicting_webhook_rate = conflicting_webhook_rate
        self._ledger: dict[str, GatewayLedgerEntry] = {}

    async def charge(
        self,
        request: GatewayChargeRequest,
        webhook_handler: Callable[[WebhookPayload], Awaitable[None]],
    ) -> GatewayResult:
        existing = self._ledger.get(request.external_idempotency_key)
        if existing:
            await asyncio.sleep(self._random.uniform(0.0, 0.02))
            await self._maybe_duplicate_callback(request, existing.result, webhook_handler)
            return existing.result

        await asyncio.sleep(
            self._random.uniform(self._min_delay_seconds, self._max_delay_seconds)
        )
        gateway_reference = f"gw-{uuid.uuid4().hex[:12]}"
        outcome_roll = self._random.random()

        total = self._success_rate + self._failure_rate + self._timeout_rate
        success_threshold = self._success_rate / total
        failure_threshold = (self._success_rate + self._failure_rate) / total

        if outcome_roll < success_threshold:
            result = GatewayResult(
                result_type=GatewayResultType.SUCCESS,
                gateway_reference=gateway_reference,
            )
        elif outcome_roll < failure_threshold:
            result = GatewayResult(
                result_type=GatewayResultType.FAILED,
                gateway_reference=gateway_reference,
                reason="Gateway declined the payment.",
            )
        else:
            result = GatewayResult(
                result_type=GatewayResultType.TIMEOUT,
                gateway_reference=gateway_reference,
                reason="Gateway timed out before responding.",
                retryable=True,
            )

        if result.result_type == GatewayResultType.TIMEOUT:
            final_result = GatewayResult(
                result_type=GatewayResultType.SUCCESS
                if self._random.random() >= 0.5
                else GatewayResultType.FAILED,
                gateway_reference=gateway_reference,
                reason="Completed asynchronously after timeout.",
            )
            self._ledger[request.external_idempotency_key] = GatewayLedgerEntry(result=final_result)
            asyncio.create_task(self._send_delayed_callback(request, final_result, webhook_handler))
            return result

        self._ledger[request.external_idempotency_key] = GatewayLedgerEntry(result=result)
        if self._random.random() < self._early_webhook_rate:
            await webhook_handler(
                WebhookPayload(
                    event_id=str(uuid.uuid4()),
                    payment_id=request.payment_id,
                    gateway_reference=gateway_reference,
                    status=result.result_type,
                    reason=result.reason,
                )
            )
        await self._maybe_duplicate_callback(request, result, webhook_handler)
        return result

    async def _send_delayed_callback(
        self,
        request: GatewayChargeRequest,
        result: GatewayResult,
        webhook_handler: Callable[[WebhookPayload], Awaitable[None]],
    ) -> None:
        await asyncio.sleep(self._random.uniform(0.05, 0.2))
        await webhook_handler(
            WebhookPayload(
                event_id=str(uuid.uuid4()),
                payment_id=request.payment_id,
                gateway_reference=result.gateway_reference,
                status=result.result_type,
                reason=result.reason,
            )
        )
        await self._maybe_duplicate_callback(request, result, webhook_handler)

    async def _maybe_duplicate_callback(
        self,
        request: GatewayChargeRequest,
        result: GatewayResult,
        webhook_handler: Callable[[WebhookPayload], Awaitable[None]],
    ) -> None:
        if self._random.random() < self._duplicate_webhook_rate:
            asyncio.create_task(
                webhook_handler(
                    WebhookPayload(
                        event_id=str(uuid.uuid4()),
                        payment_id=request.payment_id,
                        gateway_reference=result.gateway_reference,
                        status=result.result_type,
                        reason=result.reason,
                    )
                )
            )
        if self._random.random() < self._conflicting_webhook_rate:
            conflicting_status = (
                GatewayResultType.FAILED
                if result.result_type == GatewayResultType.SUCCESS
                else GatewayResultType.SUCCESS
            )
            asyncio.create_task(
                webhook_handler(
                    WebhookPayload(
                        event_id=str(uuid.uuid4()),
                        payment_id=request.payment_id,
                        gateway_reference=result.gateway_reference,
                        status=conflicting_status,
                        reason="Conflicting callback from simulated gateway.",
                    )
                )
            )


class PaymentService:
    def __init__(
        self,
        repository: InMemoryPaymentRepository,
        gateway: PaymentGateway,
        retry_scheduler: RetryScheduler,
        *,
        base_retry_delay_seconds: float = 1.0,
    ) -> None:
        self._repository = repository
        self._gateway = gateway
        self._retry_scheduler = retry_scheduler
        self._base_retry_delay_seconds = base_retry_delay_seconds
        self._background_tasks: set[asyncio.Task[None]] = set()

    async def shutdown(self) -> None:
        for task in list(self._background_tasks):
            task.cancel()
        if self._background_tasks:
            await asyncio.gather(*self._background_tasks, return_exceptions=True)
        await self._retry_scheduler.shutdown()

    async def create_payment(
        self,
        request: PaymentCreateRequest,
        idempotency_key: str,
    ) -> tuple[PaymentRecord, bool]:
        payment, created = await self._repository.create_or_get(request, idempotency_key)
        if created:
            self._start_background_processing(payment.id, "create")
        return payment, created

    async def get_payment(self, payment_id: str) -> PaymentRecord:
        payment = await self._repository.get(payment_id)
        if payment is None:
            raise KeyError(payment_id)
        return payment

    def _start_background_processing(self, payment_id: str, source: str) -> None:
        task = asyncio.create_task(self.process_payment(payment_id, source=source))
        self._background_tasks.add(task)
        task.add_done_callback(self._background_tasks.discard)
        task.add_done_callback(self._log_background_task_failure)

    @staticmethod
    def _log_background_task_failure(task: asyncio.Task[PaymentRecord]) -> None:
        try:
            task.result()
        except asyncio.CancelledError:
            return
        except Exception:
            logger.exception("background_payment_processing_failed")

    async def process_payment(self, payment_id: str, source: str = "manual") -> PaymentRecord:
        lock = await self._repository.get_lock(payment_id)
        retry_delay: float | None = None
        operation_id: str | None = None

        async with lock:
            payment = await self.get_payment(payment_id)
            if payment.status == PaymentStatus.SUCCESS:
                payment.add_event("process_skipped", f"Skipped from {source}; payment already succeeded.")
                return payment
            if payment.status == PaymentStatus.FAILED:
                payment.add_event("process_skipped", f"Skipped from {source}; payment already failed.")
                return payment
            if payment.status == PaymentStatus.PROCESSING:
                payment.add_event("duplicate_process_blocked", f"Parallel process request ignored from {source}.")
                return payment

            operation_id = str(uuid.uuid4())
            payment.status = PaymentStatus.PROCESSING
            payment.attempts += 1
            payment.active_operation_id = operation_id
            payment.next_retry_at = None
            payment.failure_reason = None
            payment.add_event(
                "processing_started",
                f"Attempt {payment.attempts} started from {source}.",
            )
            gateway_request = GatewayChargeRequest(
                payment_id=payment.id,
                external_idempotency_key=payment.id,
                amount=payment.amount,
                currency=payment.currency,
                merchant_reference=payment.merchant_reference,
                attempt_number=payment.attempts,
            )

        result = await self._gateway.charge(gateway_request, self.handle_gateway_webhook)

        async with lock:
            payment = await self.get_payment(payment_id)
            if payment.active_operation_id != operation_id:
                payment.add_event(
                    "stale_gateway_response_ignored",
                    f"Ignored stale gateway response from {source}.",
                )
                return payment

            if payment.status == PaymentStatus.SUCCESS:
                payment.active_operation_id = None
                payment.add_event(
                    "gateway_response_after_webhook",
                    "Webhook already finalized payment before synchronous gateway response.",
                )
                return payment

            if result.result_type == GatewayResultType.SUCCESS:
                self._mark_success(payment, result.gateway_reference, "Synchronous gateway success.")
                payment.active_operation_id = None
            elif result.result_type == GatewayResultType.FAILED:
                self._mark_failed(
                    payment,
                    result.gateway_reference,
                    result.reason or "Gateway failure.",
                    TerminalSource.GATEWAY,
                )
                payment.active_operation_id = None
            else:
                retry_delay = self._handle_timeout_locked(payment, result.gateway_reference)
                payment.active_operation_id = None

        if retry_delay is not None:
            await self._retry_scheduler.schedule(
                payment_id,
                retry_delay,
                lambda: self.process_payment(payment_id, source="retry"),
            )
        return await self.get_payment(payment_id)

    async def handle_gateway_webhook(self, payload: WebhookPayload) -> PaymentRecord:
        lock = await self._repository.get_lock(payload.payment_id)
        async with lock:
            payment = await self.get_payment(payload.payment_id)
            if payload.event_id in payment.processed_webhook_ids:
                payment.add_event("duplicate_webhook_ignored", f"Webhook {payload.event_id} already processed.")
                return payment

            payment.processed_webhook_ids.add(payload.event_id)
            if payload.gateway_reference:
                payment.gateway_reference = payload.gateway_reference

            if payload.status == GatewayResultType.SUCCESS:
                if payment.status == PaymentStatus.SUCCESS:
                    payment.add_event("duplicate_webhook_ignored", "Success webhook repeated after success.")
                    return payment
                if payment.status == PaymentStatus.FAILED and payment.terminal_source != TerminalSource.LOCAL_TIMEOUT:
                    payment.add_event(
                        "conflicting_webhook_ignored",
                        "Ignored success webhook because payment already failed authoritatively.",
                    )
                    return payment

                self._mark_success(
                    payment,
                    payload.gateway_reference or payment.gateway_reference or "unknown",
                    payload.reason or "Webhook reported success.",
                )
                payment.terminal_source = TerminalSource.WEBHOOK
                payment.active_operation_id = None
                return payment

            if payment.status == PaymentStatus.SUCCESS:
                payment.add_event(
                    "conflicting_webhook_ignored",
                    "Ignored failed webhook because payment already succeeded.",
                )
                return payment
            if payment.status == PaymentStatus.FAILED:
                payment.add_event("duplicate_webhook_ignored", "Failure webhook repeated after failure.")
                return payment

            self._mark_failed(
                payment,
                payload.gateway_reference or payment.gateway_reference or "unknown",
                payload.reason or "Webhook reported failure.",
                TerminalSource.WEBHOOK,
            )
            payment.active_operation_id = None
            return payment

    def _mark_success(self, payment: PaymentRecord, gateway_reference: str, detail: str) -> None:
        payment.status = PaymentStatus.SUCCESS
        payment.failure_reason = None
        payment.next_retry_at = None
        payment.gateway_reference = gateway_reference
        payment.terminal_source = TerminalSource.GATEWAY
        payment.add_event("payment_succeeded", detail)

    def _mark_failed(
        self,
        payment: PaymentRecord,
        gateway_reference: str,
        reason: str,
        terminal_source: TerminalSource,
    ) -> None:
        payment.status = PaymentStatus.FAILED
        payment.failure_reason = reason
        payment.next_retry_at = None
        payment.gateway_reference = gateway_reference
        payment.terminal_source = terminal_source
        payment.add_event("payment_failed", reason)

    def _handle_timeout_locked(self, payment: PaymentRecord, gateway_reference: str) -> float | None:
        payment.gateway_reference = gateway_reference
        if payment.attempts >= payment.max_attempts:
            self._mark_failed(
                payment,
                gateway_reference,
                "Retry limit exhausted after gateway timeouts.",
                TerminalSource.LOCAL_TIMEOUT,
            )
            return None

        delay_seconds = self._base_retry_delay_seconds * (2 ** (payment.attempts - 1))
        payment.status = PaymentStatus.PENDING
        payment.failure_reason = "Gateway timeout; retry scheduled."
        payment.next_retry_at = utc_now() + timedelta(seconds=delay_seconds)
        payment.add_event(
            "payment_retry_scheduled",
            f"Gateway timeout on attempt {payment.attempts}; retry in {delay_seconds:.2f}s.",
        )
        return delay_seconds


def payment_to_view(payment: PaymentRecord) -> PaymentView:
    return PaymentView(
        id=payment.id,
        amount=payment.amount,
        currency=payment.currency,
        merchant_reference=payment.merchant_reference,
        status=payment.status,
        attempts=payment.attempts,
        max_attempts=payment.max_attempts,
        idempotency_key=payment.idempotency_key,
        failure_reason=payment.failure_reason,
        gateway_reference=payment.gateway_reference,
        next_retry_at=payment.next_retry_at,
        version=payment.version,
        created_at=payment.created_at,
        updated_at=payment.updated_at,
        events=[
            PaymentEventView(timestamp=event.timestamp, event=event.event, detail=event.detail)
            for event in payment.events
        ],
    )


def build_payment_service() -> PaymentService:
    repository = InMemoryPaymentRepository()
    gateway = SimulatedGateway(seed=7)
    retry_scheduler = AsyncRetryScheduler()
    return PaymentService(repository, gateway, retry_scheduler)


def create_app(service: PaymentService | None = None) -> FastAPI:
    payment_service = service or build_payment_service()

    @asynccontextmanager
    async def lifespan(_: FastAPI):
        yield
        await payment_service.shutdown()

    app = FastAPI(
        title="Payment Processing System",
        version="1.0.0",
        lifespan=lifespan,
    )
    app.state.payment_service = payment_service

    @app.post("/payments", response_model=PaymentView, status_code=status.HTTP_201_CREATED)
    async def create_payment_endpoint(
        request: PaymentCreateRequest,
        response: Response,
        idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
    ) -> PaymentView:
        if not idempotency_key:
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail="Idempotency-Key header is required.",
            )
        try:
            payment, created = await payment_service.create_payment(request, idempotency_key)
        except ValueError as exc:
            raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=str(exc)) from exc
        response.status_code = status.HTTP_201_CREATED if created else status.HTTP_200_OK
        return payment_to_view(payment)

    @app.get("/payments/{payment_id}", response_model=PaymentView)
    async def get_payment_endpoint(payment_id: str) -> PaymentView:
        try:
            payment = await payment_service.get_payment(payment_id)
        except KeyError as exc:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Payment not found.") from exc
        return payment_to_view(payment)

    @app.post("/payments/{payment_id}/process", response_model=PaymentView)
    async def process_payment_endpoint(payment_id: str) -> PaymentView:
        try:
            payment = await payment_service.process_payment(payment_id, source="api")
        except KeyError as exc:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Payment not found.") from exc
        return payment_to_view(payment)

    @app.post("/webhooks/gateway", response_model=PaymentView)
    async def webhook_endpoint(payload: WebhookPayload) -> PaymentView:
        try:
            payment = await payment_service.handle_gateway_webhook(payload)
        except KeyError as exc:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Payment not found.") from exc
        return payment_to_view(payment)

    return app


app = create_app()

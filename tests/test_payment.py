import asyncio
import unittest
from dataclasses import dataclass, field

from payment import (
    AsyncRetryScheduler,
    GatewayChargeRequest,
    GatewayResult,
    GatewayResultType,
    InMemoryPaymentRepository,
    PaymentCreateRequest,
    PaymentService,
    PaymentStatus,
    WebhookPayload,
)


@dataclass
class GatewayPlan:
    result: GatewayResult
    early_webhooks: list[WebhookPayload] = field(default_factory=list)
    delay_seconds: float = 0.0


class ScriptedGateway:
    def __init__(self, plans: list[GatewayPlan]) -> None:
        self._plans = list(plans)
        self.calls = 0

    async def charge(self, request: GatewayChargeRequest, webhook_handler):
        if not self._plans:
            raise AssertionError("No gateway plan left for request.")
        plan = self._plans.pop(0)
        self.calls += 1
        for webhook in plan.early_webhooks:
            await webhook_handler(
                webhook.model_copy(update={"payment_id": request.payment_id})
            )
        if plan.delay_seconds:
            await asyncio.sleep(plan.delay_seconds)
        return plan.result


class BlockingGateway:
    def __init__(self) -> None:
        self.calls = 0
        self.entered = asyncio.Event()
        self.release = asyncio.Event()

    async def charge(self, request: GatewayChargeRequest, webhook_handler):
        self.calls += 1
        self.entered.set()
        await self.release.wait()
        return GatewayResult(
            result_type=GatewayResultType.SUCCESS,
            gateway_reference="gw-blocking-success",
        )


class PaymentServiceTests(unittest.IsolatedAsyncioTestCase):
    async def asyncTearDown(self) -> None:
        if hasattr(self, "service"):
            await self.service.shutdown()

    async def _build_service(self, gateway, *, sleep_delays=None, retry_delay=0.25):
        self.repository = InMemoryPaymentRepository()

        async def immediate_sleep(delay: float) -> None:
            if sleep_delays is not None:
                sleep_delays.append(delay)

        scheduler = AsyncRetryScheduler(sleep_func=immediate_sleep)
        self.service = PaymentService(
            self.repository,
            gateway,
            scheduler,
            base_retry_delay_seconds=retry_delay,
        )

    async def _create_payment(self, *, idempotency_key="idem-1", max_attempts=3):
        request = PaymentCreateRequest(
            amount=125.5,
            currency="usd",
            merchant_reference="order-123",
            max_attempts=max_attempts,
        )
        payment, _ = await self.repository.create_or_get(request, idempotency_key)
        return payment

    async def _flush_tasks(self, cycles: int = 5) -> None:
        for _ in range(cycles):
            await asyncio.sleep(0)

    async def test_idempotent_create_reuses_payment_and_does_not_double_process(self) -> None:
        gateway = ScriptedGateway(
            [
                GatewayPlan(
                    result=GatewayResult(
                        result_type=GatewayResultType.SUCCESS,
                        gateway_reference="gw-idem-success",
                    )
                )
            ]
        )
        await self._build_service(gateway)

        request = PaymentCreateRequest(
            amount=40,
            currency="usd",
            merchant_reference="order-idem",
            max_attempts=3,
        )
        first, created_first = await self.service.create_payment(request, "idem-create")
        second, created_second = await self.service.create_payment(request, "idem-create")
        await self._flush_tasks()

        self.assertTrue(created_first)
        self.assertFalse(created_second)
        self.assertEqual(first.id, second.id)
        self.assertEqual(gateway.calls, 1)

    async def test_idempotency_key_reuse_with_different_payload_raises(self) -> None:
        gateway = ScriptedGateway(
            [
                GatewayPlan(
                    result=GatewayResult(
                        result_type=GatewayResultType.SUCCESS,
                        gateway_reference="gw-idem-conflict",
                    )
                )
            ]
        )
        await self._build_service(gateway)

        first_request = PaymentCreateRequest(
            amount=40,
            currency="usd",
            merchant_reference="order-idem",
            max_attempts=3,
        )
        second_request = PaymentCreateRequest(
            amount=41,
            currency="usd",
            merchant_reference="order-idem",
            max_attempts=3,
        )

        await self.service.create_payment(first_request, "idem-conflict")
        with self.assertRaises(ValueError):
            await self.service.create_payment(second_request, "idem-conflict")

    async def test_parallel_processing_only_calls_gateway_once(self) -> None:
        gateway = BlockingGateway()
        await self._build_service(gateway)
        payment = await self._create_payment()

        task = asyncio.create_task(self.service.process_payment(payment.id, source="worker-a"))
        await gateway.entered.wait()
        duplicate_result = await self.service.process_payment(payment.id, source="worker-b")
        self.assertEqual(gateway.calls, 1)
        self.assertTrue(
            any(event.event == "duplicate_process_blocked" for event in duplicate_result.events)
        )
        gateway.release.set()
        first_result = await task

        self.assertEqual(first_result.status, PaymentStatus.SUCCESS)

    async def test_timeout_schedules_retry_with_backoff_and_eventual_success(self) -> None:
        delays: list[float] = []
        gateway = ScriptedGateway(
            [
                GatewayPlan(
                    result=GatewayResult(
                        result_type=GatewayResultType.TIMEOUT,
                        gateway_reference="gw-timeout",
                        reason="Timed out",
                        retryable=True,
                    )
                ),
                GatewayPlan(
                    result=GatewayResult(
                        result_type=GatewayResultType.SUCCESS,
                        gateway_reference="gw-success-after-retry",
                    )
                ),
            ]
        )
        await self._build_service(gateway, sleep_delays=delays, retry_delay=0.5)
        payment = await self._create_payment(max_attempts=3)

        await self.service.process_payment(payment.id, source="manual")
        await self._flush_tasks()
        final_payment = await self.service.get_payment(payment.id)

        self.assertEqual(final_payment.status, PaymentStatus.SUCCESS)
        self.assertEqual(final_payment.attempts, 2)
        self.assertEqual(delays, [0.5])

    async def test_early_success_webhook_wins_over_late_timeout_response(self) -> None:
        gateway = ScriptedGateway(
            [
                GatewayPlan(
                    result=GatewayResult(
                        result_type=GatewayResultType.TIMEOUT,
                        gateway_reference="gw-timeout-early-success",
                        reason="Timed out",
                        retryable=True,
                    ),
                    early_webhooks=[
                        WebhookPayload(
                            event_id="evt-early-success",
                            payment_id="placeholder",
                            gateway_reference="gw-timeout-early-success",
                            status=GatewayResultType.SUCCESS,
                            reason="Provider completed before sync response.",
                        )
                    ],
                )
            ]
        )
        await self._build_service(gateway)
        payment = await self._create_payment(max_attempts=2)

        result = await self.service.process_payment(payment.id, source="manual")

        self.assertEqual(result.status, PaymentStatus.SUCCESS)
        self.assertEqual(result.attempts, 1)
        self.assertTrue(
            any(event.event == "stale_gateway_response_ignored" for event in result.events)
        )

    async def test_conflicting_failed_webhook_is_ignored_after_success(self) -> None:
        gateway = ScriptedGateway(
            [
                GatewayPlan(
                    result=GatewayResult(
                        result_type=GatewayResultType.SUCCESS,
                        gateway_reference="gw-success",
                    )
                )
            ]
        )
        await self._build_service(gateway)
        payment = await self._create_payment()
        await self.service.process_payment(payment.id, source="manual")

        result = await self.service.handle_gateway_webhook(
            WebhookPayload(
                event_id="evt-conflict",
                payment_id=payment.id,
                gateway_reference="gw-success",
                status=GatewayResultType.FAILED,
                reason="Conflicting provider state",
            )
        )

        self.assertEqual(result.status, PaymentStatus.SUCCESS)
        self.assertTrue(
            any(event.event == "conflicting_webhook_ignored" for event in result.events)
        )


if __name__ == "__main__":
    unittest.main()

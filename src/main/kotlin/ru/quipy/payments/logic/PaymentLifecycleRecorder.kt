package ru.quipy.payments.logic

import io.micrometer.core.instrument.MeterRegistry
import ru.quipy.core.EventSourcingService
import ru.quipy.domain.Event
import ru.quipy.payments.api.PaymentAggregate
import ru.quipy.payments.api.PaymentSubmittedEvent
import ru.quipy.payments.metrics.eventTimer
import java.time.Duration
import java.util.UUID

internal class PaymentLifecycleRecorder(
    private val paymentESService: EventSourcingService<UUID, PaymentAggregate, PaymentAggregateState>,
    metrics: MeterRegistry,
) {
    private val createTimer = metrics.eventTimer("create")
    private val submitTimer = metrics.eventTimer("submit")
    private val completeTimer = metrics.eventTimer("complete")

    fun createAndSubmit(
        orderId: UUID,
        paymentId: UUID,
        transactionId: UUID,
        amount: Int,
        startedAt: Long,
        deadline: Long,
    ) {
        val start = System.nanoTime()
        try {
            val preparedAt = now()
            val events: (PaymentAggregateState) -> List<Event<PaymentAggregate>> = { state ->
                listOf(
                    state.create(paymentId, orderId, amount),
                    PaymentSubmittedEvent(
                        paymentId, preparedAt < deadline, orderId, transactionId, preparedAt,
                        Duration.ofMillis(preparedAt - startedAt),
                    ),
                )
            }
            paymentESService.create(command = events)
        } finally {
            val duration = Duration.ofNanos(System.nanoTime() - start)
            createTimer.record(duration)
            submitTimer.record(duration)
        }
    }

    fun recordAttemptStarted(
        paymentId: UUID,
        transactionId: UUID,
        sentAt: Long,
        startedAt: Long,
        success: Boolean,
    ) {
        submitTimer.record(Runnable {
            paymentESService.update(paymentId) {
                it.logSubmission(
                    success,
                    transactionId,
                    sentAt,
                    Duration.ofMillis(sentAt - startedAt),
                )
            }
        })
    }

    fun recordPaymentCompleted(
        paymentId: UUID,
        transactionId: UUID,
        success: Boolean,
        reason: String? = null,
    ) {
        completeTimer.record(Runnable {
            paymentESService.update(paymentId) {
                it.logProcessing(
                    success = success,
                    processedAt = now(),
                    transactionId = transactionId,
                    reason = reason,
                )
            }
        })
    }
}

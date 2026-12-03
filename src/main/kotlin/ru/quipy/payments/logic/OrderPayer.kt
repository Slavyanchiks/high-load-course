package ru.quipy.payments.logic

import io.micrometer.core.instrument.Counter
import io.micrometer.core.instrument.Timer
import io.micrometer.core.instrument.binder.jvm.ExecutorServiceMetrics
import io.micrometer.core.instrument.MeterRegistry
import org.slf4j.Logger
import org.slf4j.LoggerFactory
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.stereotype.Service
import ru.quipy.common.utils.NamedThreadFactory
import ru.quipy.core.EventSourcingService
import ru.quipy.payments.api.PaymentAggregate
import java.util.*
import java.util.concurrent.RejectedExecutionException
import java.util.concurrent.LinkedBlockingQueue
import java.util.concurrent.ThreadPoolExecutor
import java.util.concurrent.TimeUnit

@Service
class OrderPayer(meterRegistry: MeterRegistry) {

    companion object {
        val logger: Logger = LoggerFactory.getLogger(OrderPayer::class.java)
    }

    @Autowired
    private lateinit var paymentESService: EventSourcingService<UUID, PaymentAggregate, PaymentAggregateState>

    @Autowired
    private lateinit var paymentService: PaymentService

    private val paymentExecutor = ThreadPoolExecutor(
        50,
        50,
        0L,
        TimeUnit.MILLISECONDS,
        LinkedBlockingQueue(8_000),
        NamedThreadFactory("payment-submission-executor"),
        ThreadPoolExecutor.AbortPolicy()
    ).let { executor ->
        listOf("executor", "executor.idle").forEach { name ->
            Timer.builder(name)
                .tag("name", "payment-submission")
                .publishPercentiles(0.95, 0.99)
                .register(meterRegistry)
        }
        ExecutorServiceMetrics.monitor(meterRegistry, executor, "payment-submission")
    }

    private val acceptedPayments = Counter.builder("payment.incoming").tag("result", "accepted").register(meterRegistry)
    private val rejectedPayments = Counter.builder("payment.incoming").tag("result", "rejected").register(meterRegistry)

    fun processPayment(orderId: UUID, amount: Int, paymentId: UUID, deadline: Long): Long {
        val createdAt = System.currentTimeMillis()

        val retryAfter = paymentService.tryReserve(deadline)
        if (retryAfter != null) {
            rejectedPayments.increment()
            throw TooManyRequestsException(retryAfter)
        }
        try {
            paymentExecutor.execute {
                try {
                    val createdEvent = paymentESService.create {
                        it.create(paymentId, orderId, amount)
                    }
                    logger.trace("Payment ${createdEvent.paymentId} for order $orderId created.")

                    paymentService.submitPaymentRequest(paymentId, amount, createdAt, deadline)
                } catch (e: Exception) {
                    paymentService.cancelReservation()
                    if (e is InterruptedException) Thread.currentThread().interrupt()
                    logger.error("Failed to prepare payment $paymentId for order $orderId", e)
                }
            }
        } catch (e: RejectedExecutionException) {
            paymentService.cancelReservation()
            rejectedPayments.increment()
            throw TooManyRequestsException(System.currentTimeMillis() + 1_000)
        }
        acceptedPayments.increment()
        return createdAt
    }
}

class TooManyRequestsException(val retryAfter: Long) : RuntimeException("Payment can't be processed in time")

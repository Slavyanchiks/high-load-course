package ru.quipy.payments.logic

import io.micrometer.core.instrument.MeterRegistry
import io.micrometer.core.instrument.binder.jvm.ExecutorServiceMetrics
import org.eclipse.jetty.client.HttpClient
import org.slf4j.LoggerFactory
import ru.quipy.common.utils.DeadlineAwareLeakyBucket
import ru.quipy.common.utils.NamedThreadFactory
import ru.quipy.common.utils.OngoingWindow
import ru.quipy.core.EventSourcingService
import ru.quipy.payments.api.PaymentAggregate
import ru.quipy.payments.metrics.PaymentAccountMetrics
import java.time.Duration
import java.util.*
import java.util.concurrent.CompletionException
import java.util.concurrent.LinkedBlockingQueue
import java.util.concurrent.ThreadPoolExecutor
import java.util.concurrent.TimeUnit
import kotlin.concurrent.thread

class PaymentExternalSystemAdapterImpl(
    private val properties: PaymentAccountProperties,
    paymentESService: EventSourcingService<UUID, PaymentAggregate, PaymentAggregateState>,
    paymentProviderHostPort: String,
    token: String,
    meterRegistry: MeterRegistry,
    httpClient: HttpClient,
) : PaymentExternalSystemAdapter {

    companion object {
        val logger = LoggerFactory.getLogger(PaymentExternalSystemAdapter::class.java)

        private const val COMPLETION_THREADS = 24
        private const val REQUESTS_PER_WINDOW = 21
        private const val MAX_ATTEMPTS = 4
        private val RATE_WINDOW = Duration.ofMillis(20)
        private val ADMISSION_MARGIN = Duration.ofMillis(50)
    }

    private val serviceName = properties.serviceName
    private val accountName = properties.accountName
    private val rateLimitPerSec = properties.rateLimitPerSec
    private val parallelRequests = properties.parallelRequests

    private val bucket = DeadlineAwareLeakyBucket(
        rate = REQUESTS_PER_WINDOW,
        window = RATE_WINDOW,
        processingTime = properties.averageProcessingTime + ADMISSION_MARGIN,
    )
    private val ongoingWindow = OngoingWindow(parallelRequests)
    private val retryPolicy = PaymentRetryPolicy(MAX_ATTEMPTS, bucket)

    private data class Payment(
        val id: UUID,
        val amount: Int,
        val startedAt: Long,
        val deadline: Long,
        val enqueuedAt: Long,
        val transactionId: UUID,
        val attempt: Int,
    )

    private val queue = LinkedBlockingQueue<Payment>()
    private val completions = ExecutorServiceMetrics.monitor(
        meterRegistry,
        ThreadPoolExecutor(
            COMPLETION_THREADS,
            COMPLETION_THREADS,
            0L,
            TimeUnit.MILLISECONDS,
            LinkedBlockingQueue(parallelRequests),
            NamedThreadFactory("payment-completion-$accountName"),
            ThreadPoolExecutor.AbortPolicy(),
        ),
        "payment-completion-$accountName",
    )

    private val metrics = PaymentAccountMetrics(
        registry = meterRegistry,
        serviceName = serviceName,
        accountName = accountName,
        rateLimitPerSec = rateLimitPerSec,
        bucket = bucket,
        window = ongoingWindow,
        queue = queue,
    )

    private val lifecycleRecorder = PaymentLifecycleRecorder(paymentESService, meterRegistry)
    private val providerClient = PaymentProviderClient(
        hostPort = paymentProviderHostPort,
        serviceName = serviceName,
        token = token,
        accountName = accountName,
        metrics = metrics,
        client = httpClient,
    )

    init {
        thread(isDaemon = true, name = "payment-dispatcher-$accountName") {
            while (true) {
                try {
                    dispatchNext()
                } catch (e: Exception) {
                    logger.error("[$accountName] Failed to dispatch payment", e)
                }
            }
        }
    }

    override fun tryReserve(deadline: Long): Long? = bucket.tryReserve(deadline)

    override fun cancelReservation() = bucket.cancelReservation()

    override fun performPaymentAsync(
        orderId: UUID,
        paymentId: UUID,
        amount: Int,
        paymentStartedAt: Long,
        deadline: Long,
    ) {
        val transactionId = UUID.randomUUID()
        lifecycleRecorder.createAndSubmit(orderId, paymentId, transactionId, amount, paymentStartedAt, deadline)
        queue.add(Payment(paymentId, amount, paymentStartedAt, deadline, now(), transactionId, attempt = 1))
    }

    private fun dispatchNext() {
        val payment = queue.take()
        ongoingWindow.acquire()
        var slotConsumed = false
        val response = try {
            val sentAt = bucket.awaitSlot()
            slotConsumed = true
            metrics.recordQueueWait(Duration.ofMillis(sentAt - payment.enqueuedAt))
            providerClient.process(payment.id, payment.amount, payment.transactionId, payment.deadline, payment.attempt)
        } catch (e: Exception) {
            ongoingWindow.release()
            if (!slotConsumed) bucket.cancelReservation()
            logger.error("[$accountName] Failed to dispatch payment ${payment.id}", e)
            completions.execute { completePayment(payment, success = false, reason = "Failed to dispatch payment.") }
            return
        }

        response
            .handleAsync({ _, failure ->
                val error = if (failure is CompletionException) failure.cause else failure
                when (error) {
                    null -> {
                        metrics.recordSuccessfulAttempt()
                        completePayment(payment, success = true)
                    }
                    is RetryablePaymentException -> {
                        metrics.recordRetryableAttemptFailure()
                        handleRetryableFailure(payment, error)
                    }
                    else -> {
                        metrics.recordPermanentAttemptFailure()
                        completePayment(payment, success = false, reason = error.message)
                    }
                }
            }, completions)
            .whenComplete { _, _ -> ongoingWindow.release() }
            .exceptionally { error -> logger.error("Failed to record payment ${payment.id}", error) }
    }

    private fun handleRetryableFailure(payment: Payment, error: RetryablePaymentException) {
        when (retryPolicy.reserveRetry(payment.attempt, payment.deadline)) {
            RetryDecision.RETRY_RESERVED -> {
                metrics.recordRetryEnqueued()
                logger.debug(
                    "[$accountName] Retrying payment ${payment.id}, txId: ${payment.transactionId}, " +
                        "next attempt: ${payment.attempt + 1}"
                )
                try {
                    val preparedAt = now()
                    lifecycleRecorder.recordAttemptStarted(
                        payment.id, payment.transactionId, preparedAt, payment.startedAt, preparedAt < payment.deadline,
                    )
                    queue.add(payment.copy(attempt = payment.attempt + 1, enqueuedAt = now()))
                } catch (e: Exception) {
                    bucket.cancelReservation()
                    logger.error("Failed to prepare retry ${payment.id}", e)
                    completePayment(payment, success = false, reason = "Failed to prepare retry.")
                }
            }

            RetryDecision.REJECTED_DEADLINE -> {
                metrics.recordRetryRejectedByDeadline()
                completePayment(payment, success = false, reason = "Retry cannot finish before deadline.")
            }

            RetryDecision.REJECTED_ATTEMPT_LIMIT -> {
                metrics.recordRetryRejectedByAttemptLimit()
                completePayment(payment, success = false, reason = error.message)
            }
        }
    }

    private fun completePayment(payment: Payment, success: Boolean, reason: String? = null) {
        lifecycleRecorder.recordPaymentCompleted(payment.id, payment.transactionId, success, reason)
    }

    override fun price() = properties.price

    override fun isEnabled() = properties.enabled

    override fun name() = properties.accountName
}

fun now() = System.currentTimeMillis()

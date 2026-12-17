package ru.quipy.payments.logic

import com.fasterxml.jackson.core.JsonProcessingException
import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.module.kotlin.registerKotlinModule
import org.eclipse.jetty.client.CompletableResponseListener
import org.eclipse.jetty.client.ContentResponse
import org.eclipse.jetty.client.HttpClient
import org.eclipse.jetty.http.HttpStatus
import ru.quipy.payments.metrics.PaymentAccountMetrics
import java.time.Duration
import java.util.UUID
import java.util.concurrent.CompletableFuture
import java.util.concurrent.TimeUnit

internal class PaymentProviderClient(
    private val hostPort: String,
    private val serviceName: String,
    private val token: String,
    private val accountName: String,
    private val metrics: PaymentAccountMetrics,
    private val client: HttpClient,
) {
    companion object {
        private val mapper = ObjectMapper().registerKotlinModule()
        private const val TEMPORARY_ERROR = "Temporary error"
        private val RETRYABLE_HTTP_STATUSES = setOf(
            HttpStatus.REQUEST_TIMEOUT_408,
            HttpStatus.TOO_MANY_REQUESTS_429,
            HttpStatus.INTERNAL_SERVER_ERROR_500,
            HttpStatus.BAD_GATEWAY_502,
            HttpStatus.SERVICE_UNAVAILABLE_503,
            HttpStatus.GATEWAY_TIMEOUT_504,
        )
    }

    fun process(
        paymentId: UUID,
        amount: Int,
        transactionId: UUID,
        deadline: Long,
        attempt: Int,
    ): CompletableFuture<ExternalSysResponse> {
        val remaining = deadline - now()
        if (remaining <= 0) {
            metrics.recordAttemptRejectedByDeadline()
            return CompletableFuture.failedFuture(PermanentPaymentException("Deadline exceeded."))
        }
        val request = client.POST("http://$hostPort/external/process")
            .param("serviceName", serviceName)
            .param("token", token)
            .param("accountName", accountName)
            .param("transactionId", transactionId.toString())
            .param("paymentId", paymentId.toString())
            .param("amount", amount.toString())
            .param("timeout", Duration.ofMillis(remaining).toString())
            .timeout(remaining, TimeUnit.MILLISECONDS)

        if (attempt > 1) metrics.recordRetrySent()
        val started = System.nanoTime()
        return CompletableResponseListener(request).send().handle { response, failure ->
            if (failure != null) throw RetryablePaymentException("Provider request failed", failure)
            metrics.recordResponseTime(response.status, System.nanoTime() - started)
            parseResponse(response)
        }
    }

    private fun parseResponse(response: ContentResponse): ExternalSysResponse {
        if (!HttpStatus.isSuccess(response.status)) {
            val message = "HTTP ${response.status}"
            if (response.status in RETRYABLE_HTTP_STATUSES) throw RetryablePaymentException(message)
            throw PermanentPaymentException(message)
        }

        val body = try {
            mapper.readValue(response.content, ExternalSysResponse::class.java)
        } catch (e: JsonProcessingException) {
            throw PermanentPaymentException("Invalid payment provider response.", e)
        }
        if (!body.result) {
            if (body.message == TEMPORARY_ERROR) throw RetryablePaymentException(body.message)
            throw PermanentPaymentException(body.message ?: "Payment rejected.")
        }
        return body
    }
}

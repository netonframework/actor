@file:OptIn(kotlin.concurrent.atomics.ExperimentalAtomicApi::class)

package neton.actor

import kotlinx.coroutines.*
import kotlinx.coroutines.channels.Channel
import kotlin.concurrent.atomics.*
import kotlin.time.Duration
import kotlin.time.TimeMark
import kotlin.time.TimeSource.Monotonic

private data class Load(val count: Int = 0, val bytes: Long = 0)

internal class Cell<M : Any, R : Any>(
    private val system: LocalSystem,
    val directory: ActorDirectory<*, M, R>,
    override val generation: Long,
    private val limits: MailboxLimits,
    private val sizeOf: (M) -> Long
) : ActorRef<M, R> {
    override val defaultTimeout get() = system.limits.defaultTimeout
    lateinit var job: Job
    val ready = CompletableDeferred<Resolution<M, R>>()
    val done = CompletableDeferred<StopResult>()
    val closing = AtomicBoolean(false)
    val quarantined = AtomicBoolean(false)
    private val load = AtomicReference(Load())
    private val queue = Channel<Envelope>(limits.maxMessages, onUndeliveredElement = { it.discard() })

    private inner class Envelope(
        val message: M, val cost: Long, val deadline: TimeMark,
        val reply: CompletableDeferred<Outcome<R>>?
    ) {
        // Exactly one of consumer and cancelling waiter can claim a queued message.
        val queued = AtomicBoolean(true)
        val enqueued = system.limits.mark()
        fun discard() {
            queued.store(false)
            release(cost)
            reply?.complete(Outcome.NotStarted(Reason.Stopped))
        }

        fun abandon(): Outcome<R> =
            if (queued.compareAndSet(true, false)) Outcome.NotStarted(Reason.DeadlineExceeded)
            else Outcome.Unknown(Reason.DeadlineExceeded)
    }

    private fun release(cost: Long) {
        load.change { Load(it.count - 1, it.bytes - cost) }
        system.counts.change { it.copy(messages = it.messages - 1, bytes = it.bytes - cost) }
    }

    private inline fun offer(message: M, deadline: TimeMark, reply: CompletableDeferred<Outcome<R>>?,
                      accepted: (Envelope) -> Unit): Reason? {
        if (!system.active) return Reason.Stopped
        if (closing.load()) return Reason.StaleRef
        val cost = try { sizeOf(message) } catch (_: Exception) { return Reason.InvalidCost }
        if (cost <= 0) return Reason.InvalidCost
        val total = system.limits
        if (cost > limits.maxMessageBytes || cost > total.maxBytes) return Reason.TooLarge
        if (!load.change {
                if (it.count >= limits.maxMessages || cost > limits.maxBytes - it.bytes) null
                else Load(it.count + 1, it.bytes + cost)
            }) return Reason.Full
        if (!system.counts.change {
                if (it.messages >= total.maxMessages || cost > total.maxBytes - it.bytes) null
                else it.copy(messages = it.messages + 1, bytes = it.bytes + cost)
            }) {
            load.change { Load(it.count - 1, it.bytes - cost) }
            return Reason.Full
        }
        val envelope = Envelope(message, cost, deadline, reply)
        val reason = when {
            !system.active -> Reason.Stopped
            deadline.hasPassedNow() -> Reason.DeadlineExceeded
            queue.trySend(envelope).isSuccess -> null
            else -> Reason.Closing
        }
        if (reason == null) accepted(envelope) else release(cost)
        return reason
    }

    override fun tryTell(message: M, ttl: Duration): Admission {
        if (!ttl.isFinite() || !ttl.isPositive()) return Admission.Rejected(Reason.DeadlineExceeded)
        val reason = offer(message, Monotonic.markNow() + ttl, null) {}
        return if (reason == null) Admission.Accepted else Admission.Rejected(reason)
    }

    override suspend fun ask(message: M, timeout: Duration): Outcome<R> {
        val limits = system.limits
        val start = limits.mark()
        try {
            val result = askInternal(message, timeout)
            result.fold(
                { limits.event(ActorPhase.REPLY, start, ActorResult.COMPLETED) },
                { limits.event(ActorPhase.ADMISSION, start, ActorResult.REJECTED, it) },
                { limits.event(ActorPhase.REPLY, start, ActorResult.NOT_STARTED, it) },
                { limits.event(ActorPhase.REPLY, start, ActorResult.UNKNOWN, it) },
            )
            return result
        } catch (e: CancellationException) {
            limits.event(ActorPhase.REPLY, start, ActorResult.CANCELLED)
            throw e
        }
    }

    private suspend fun askInternal(message: M, timeout: Duration): Outcome<R> {
        currentCoroutineContext().ensureActive()
        if (system.inside()) return Outcome.Rejected(Reason.Reentrant)
        if (!timeout.isFinite() || !timeout.isPositive()) return Outcome.Rejected(Reason.DeadlineExceeded)
        val deadline = Monotonic.markNow() + timeout
        if (!system.counts.change {
                if (it.asks >= system.limits.maxPendingAsks) null else it.copy(asks = it.asks + 1)
            }) return Outcome.Rejected(Reason.Full)
        try {
            val reply = CompletableDeferred<Outcome<R>>()
            lateinit var envelope: Envelope
            val reason = offer(message, deadline, reply) { envelope = it }
            if (reason != null) return Outcome.Rejected(reason)
            try {
                return withTimeoutOrNull(-deadline.elapsedNow()) { reply.await() } ?: run {
                    reply.complete(envelope.abandon())
                    reply.await()
                }
            } catch (cancel: CancellationException) {
                envelope.abandon()
                throw cancel
            }
        } finally {
            system.counts.change { it.copy(asks = it.asks - 1) }
        }
    }

    suspend fun consume(actor: Actor<M, R>) {
        var count = 0
        var start = Monotonic.markNow()
        for (item in queue) {
            if (count == 0) start = Monotonic.markNow()
            // Return capacity before publishing a reply, even on an immediate dispatcher.
            var result: Outcome<R>? = null
            var started = false
            try {
                if (!currentCoroutineContext().isActive) {
                    result = Outcome.NotStarted(Reason.Stopped)
                } else if (item.deadline.hasPassedNow()) {
                    result = Outcome.NotStarted(Reason.DeadlineExceeded)
                } else if (item.queued.compareAndSet(true, false)) {
                    started = true
                    system.limits.event(ActorPhase.QUEUE, item.enqueued, ActorResult.COMPLETED)
                    val begin = system.limits.mark()
                    val value = try {
                        withContext(ActorDeadline(item.deadline)) { actor.receive(item.message) }
                    } catch (failure: Throwable) {
                        system.limits.event(ActorPhase.EXECUTION, begin,
                            if (failure is CancellationException) ActorResult.CANCELLED else ActorResult.FAILED)
                        throw failure
                    }
                    system.limits.event(ActorPhase.EXECUTION, begin, ActorResult.COMPLETED)
                    if (item.reply != null) result = Outcome.Completed(value)
                }
            } catch (t: Throwable) {
                drain()
                result = Outcome.Unknown(Reason.Failed)
                throw t
            } finally {
                release(item.cost)
                if (!started) system.limits.event(ActorPhase.QUEUE, item.enqueued, ActorResult.NOT_STARTED,
                    (result as? Outcome.NotStarted)?.reason)
                if (result != null) item.reply?.complete(result)
            }
            currentCoroutineContext().ensureActive()
            if (++count >= limits.batchSize || start.elapsedNow() >= limits.batchDuration) {
                system.scheduler.checkpoint()
                count = 0
            }
        }
    }

    fun drain() {
        closing.store(true)
        queue.close()
    }

    fun discard() = queue.cancel()
}

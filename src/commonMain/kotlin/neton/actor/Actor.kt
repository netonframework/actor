package neton.actor

import kotlinx.coroutines.*
import kotlin.time.Duration
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.seconds
import kotlin.time.TimeSource.Monotonic

interface Actor<M : Any, R : Any> {
    suspend fun receive(message: M): R
    suspend fun close() {}
}

enum class Reason {
    Full, TooLarge, InvalidCost, OpeningLimit, Stopped, StaleRef, Closing,
    Reentrant, DeadlineExceeded, LoadFailed, Quarantined, Failed
}

sealed interface Admission {
    data object Accepted : Admission
    data class Rejected(val reason: Reason) : Admission
}

sealed interface Outcome<out R> {
    data class Completed<R>(val value: R) : Outcome<R>
    data class Rejected(val reason: Reason) : Outcome<Nothing>
    data class NotStarted(val reason: Reason) : Outcome<Nothing>
    data class Unknown(val reason: Reason) : Outcome<Nothing>
}

sealed interface Resolution<out M : Any, out R : Any> {
    data class Ready<M : Any, R : Any>(val ref: ActorRef<M, R>) : Resolution<M, R>
    data class Rejected(val reason: Reason) : Resolution<Nothing, Nothing>
}

enum class StopResult { Drained, Cancelled, StillStopping, CleanupFailed, StaleRef, Reentrant }

@MustUseReturnValues
interface ActorRef<M : Any, R : Any> {
    val defaultTimeout: Duration get() = 3.seconds
    val generation: Long
    fun tryTell(message: M, ttl: Duration = defaultTimeout): Admission
    suspend fun ask(message: M, timeout: Duration = defaultTimeout): Outcome<R>
}

@MustUseReturnValues
interface ActorDirectory<K : Any, M : Any, R : Any> {
    val defaultTimeout: Duration get() = 3.seconds

    /** Lookup and admission share one deadline. No automatic retries. */
    suspend fun ask(key: K, message: M, timeout: Duration = defaultTimeout): Outcome<R> {
        if (!timeout.isFinite() || !timeout.isPositive()) return Outcome.Rejected(Reason.DeadlineExceeded)
        val start = Monotonic.markNow()
        return when (val target = resolve(key, timeout)) {
            is Resolution.Rejected -> Outcome.Rejected(target.reason)
            is Resolution.Ready -> target.ref.ask(message, timeout - start.elapsedNow())
        }
    }

    suspend fun resolve(key: K, timeout: Duration = defaultTimeout): Resolution<M, R>
    suspend fun stop(ref: ActorRef<M, R>, grace: Duration = 5.seconds): StopResult
}

data class SystemLimits(
    val maxActors: Int = 1024,
    val maxOpening: Int = 32,
    val maxResolveWaiters: Int = 512,
    val maxMessages: Int = 8192,
    val maxBytes: Long = 8_388_608,
    val maxPendingAsks: Int = 2048,
    val shards: Int = 16,
    val defaultTimeout: Duration = 3.seconds,
    /** Runs on caller and actor threads. Must be thread-safe and non-blocking. */
    val observe: ((ActorEvent) -> Unit)? = null
) {
    init {
        require(defaultTimeout.isFinite() && defaultTimeout.isPositive())
        require(minOf(maxActors, maxOpening, maxResolveWaiters, maxMessages, maxPendingAsks) > 0)
        require(maxBytes > 0 && shards > 0 && (shards and (shards - 1)) == 0)
    }
}

data class MailboxLimits(
    val maxMessages: Int = 64,
    val maxBytes: Long = 65_536,
    val maxMessageBytes: Long = maxBytes,
    val batchSize: Int = 64,
    val batchDuration: Duration = 2.milliseconds
) {
    init {
        require(maxMessages in 1 until Int.MAX_VALUE && maxMessageBytes in 1..maxBytes)
        require(batchSize > 0 && batchDuration.isFinite() && batchDuration.isPositive())
    }
}

/** Runs between turns only. Implementations must cooperate with cancellation. */
interface ActorScheduler {
    val dispatcher: CoroutineDispatcher
    suspend fun checkpoint()
}

class CoroutineActorScheduler(
    override val dispatcher: CoroutineDispatcher = Dispatchers.Default
) : ActorScheduler {
    override suspend fun checkpoint() = yield()
}

@MustUseReturnValues
interface ActorSystem {
    /** Each unnamed registration creates an independent directory. Cost is an estimate in bytes. */
    fun <K : Any, M : Any, R : Any> actors(
        name: String? = null,
        mailbox: MailboxLimits = MailboxLimits(),
        sizeOf: (M) -> Long = { 256L },
        create: suspend (K) -> Actor<M, R>
    ): ActorDirectory<K, M, R>

    fun <K : Any, M : Any, R : Any> register(
        name: String,
        limits: MailboxLimits = MailboxLimits(),
        sizeOf: (M) -> Long = { 256L },
        create: suspend (K) -> Actor<M, R>
    ): ActorDirectory<K, M, R>

    fun withdraw()
    suspend fun shutdown(grace: Duration = 5.seconds): StopResult
    fun usage(): Usage
}

data class Usage(
    val actors: Int = 0, val opening: Int = 0, val waiters: Int = 0,
    val messages: Int = 0, val bytes: Long = 0, val asks: Int = 0,
    val quarantined: Int = 0
)

fun actorSystem(
    scope: CoroutineScope,
    limits: SystemLimits = SystemLimits(),
    scheduler: ActorScheduler = CoroutineActorScheduler(),
    onFailure: (Throwable) -> Unit = {}
): ActorSystem = LocalSystem(scope, limits, scheduler, onFailure)

/** Owns the system until all actors exit, including cancellation and failed cleanup. */
suspend fun <T> withActorSystem(
    limits: SystemLimits = SystemLimits(),
    scheduler: ActorScheduler = CoroutineActorScheduler(),
    grace: Duration = 5.seconds,
    onFailure: (Throwable) -> Unit = {},
    block: suspend ActorSystem.() -> T
): T = coroutineScope {
    require(grace.isFinite() && !grace.isNegative())
    val system = actorSystem(this, limits, scheduler, onFailure)
    var primary: Throwable? = null
    try {
        system.block()
    } catch (failure: Throwable) {
        primary = failure
        throw failure
    } finally {
        withContext(NonCancellable) {
            val result = system.shutdown(grace)
            if (result != StopResult.Drained) {
                val failure = IllegalStateException("Actor system shutdown: $result")
                primary?.addSuppressed(failure) ?: throw failure
            }
        }
    }
}

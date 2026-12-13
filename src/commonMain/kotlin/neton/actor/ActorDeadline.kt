package neton.actor

import kotlin.coroutines.AbstractCoroutineContextElement
import kotlin.coroutines.CoroutineContext
import kotlin.coroutines.coroutineContext
import kotlin.time.Duration
import kotlin.time.TimeMark
import kotlin.time.TimeSource.Monotonic

/** Local time budget only. A sender cannot cancel an already running mutation. */
class ActorDeadline internal constructor(private val deadline: TimeMark) : AbstractCoroutineContextElement(Key) {
    val remaining get() = (-deadline.elapsedNow()).coerceAtLeast(Duration.ZERO)

    companion object Key : CoroutineContext.Key<ActorDeadline> {
        suspend fun remainingOrNull(): Duration? = coroutineContext[Key]?.remaining
    }
}

enum class ActorPhase { RESOLVE, ADMISSION, QUEUE, EXECUTION, REPLY }
enum class ActorResult { COMPLETED, REJECTED, NOT_STARTED, UNKNOWN, CANCELLED, FAILED }

data class ActorEvent(val phase: ActorPhase, val result: ActorResult, val elapsed: Duration, val reason: Reason?)

internal fun SystemLimits.event(
    phase: ActorPhase, start: TimeMark?, result: ActorResult, reason: Reason? = null,
) {
    if (start == null || observe == null) return
    try { observe(ActorEvent(phase, result, start.elapsedNow(), reason)) }
    catch (_: Throwable) { /* Isolate telemetry from actor state. */ }
}

internal fun SystemLimits.mark() = if (observe == null) null else Monotonic.markNow()

inline fun <R, T> Outcome<R>.fold(
    completed: (R) -> T, rejected: (Reason) -> T, notStarted: (Reason) -> T, unknown: (Reason) -> T,
): T = when (this) {
    is Outcome.Completed -> completed(value)
    is Outcome.Rejected -> rejected(reason)
    is Outcome.NotStarted -> notStarted(reason)
    is Outcome.Unknown -> unknown(reason)
}

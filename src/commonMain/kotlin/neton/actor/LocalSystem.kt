@file:OptIn(kotlin.concurrent.atomics.ExperimentalAtomicApi::class)

package neton.actor

import kotlinx.coroutines.*
import kotlin.concurrent.atomics.*
import kotlin.coroutines.AbstractCoroutineContextElement
import kotlin.coroutines.CoroutineContext
import kotlin.time.Duration

internal class Turn(val system: LocalSystem) : AbstractCoroutineContextElement(Key) {
    companion object Key : CoroutineContext.Key<Turn>
}

internal suspend fun LocalSystem.inside() = currentCoroutineContext()[Turn]?.system === this

internal inline fun <T : Any> AtomicReference<T>.change(transform: (T) -> T?): Boolean {
    while (true) {
        val before = load()
        val after = transform(before) ?: return false
        if (compareAndSet(before, after)) return true
    }
}

internal fun interface Drainable {
    suspend fun drain()
}

private data class Registry(
    val directories: Map<Any, Drainable> = emptyMap(),
    val frozen: Boolean = false,
    val closed: Boolean = false
)

internal class LocalSystem(
    parent: CoroutineScope,
    val limits: SystemLimits,
    val scheduler: ActorScheduler,
    private val onFailure: (Throwable) -> Unit
) : ActorSystem {
    val owner = SupervisorJob(requireNotNull(parent.coroutineContext[Job]))
    val scope = CoroutineScope(parent.coroutineContext + owner + scheduler.dispatcher + Turn(this))
    private val registry = AtomicReference(Registry())
    private val generation = AtomicLong(0)
    val counts = AtomicReference(Usage())
    val active get() = !registry.load().closed && owner.isActive
    override fun usage() = counts.load()

    fun nextGeneration(): Long {
        while (true) {
            val old = generation.load()
            check(old < Long.MAX_VALUE)
            if (generation.compareAndSet(old, old + 1)) return old + 1
        }
    }

    fun report(error: Throwable) {
        try { onFailure(error) } catch (_: Throwable) { /* Observers cannot prevent cleanup. */ }
    }

    override fun <K : Any, M : Any, R : Any> register(
        name: String, limits: MailboxLimits, sizeOf: (M) -> Long,
        create: suspend (K) -> Actor<M, R>
    ): ActorDirectory<K, M, R> = actors(name, limits, sizeOf, create)

    override fun <K : Any, M : Any, R : Any> actors(
        name: String?, mailbox: MailboxLimits, sizeOf: (M) -> Long,
        create: suspend (K) -> Actor<M, R>
    ): ActorDirectory<K, M, R> {
        require(name == null || name.isNotBlank())
        val id = name ?: Any()
        val directory = Directory(this, mailbox, sizeOf, create)
        registry.change {
            check(!it.frozen && owner.isActive && id !in it.directories)
            it.copy(directories = it.directories + (id to directory))
        }
        return directory
    }

    fun freeze() {
        if (!registry.load().frozen) registry.change { it.copy(frozen = true) }
    }

    override fun withdraw() {
        registry.change { it.copy(frozen = true, closed = true) }
    }

    override suspend fun shutdown(grace: Duration): StopResult {
        if (inside()) return StopResult.Reentrant
        require(grace.isFinite() && !grace.isNegative())
        withdraw()
        val finished = withTimeoutOrNull(grace) {
            registry.load().directories.values.forEach { it.drain() }
            owner.complete()
            owner.join()
            true
        }
        if (finished == null && !owner.isCompleted) owner.cancel()
        return when {
            !owner.isCompleted -> StopResult.StillStopping
            usage().quarantined != 0 -> StopResult.CleanupFailed
            owner.isCancelled -> StopResult.Cancelled
            else -> StopResult.Drained
        }
    }
}

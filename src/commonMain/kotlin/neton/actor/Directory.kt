@file:OptIn(kotlinx.coroutines.DelicateCoroutinesApi::class, kotlin.concurrent.atomics.ExperimentalAtomicApi::class)

package neton.actor

import kotlinx.coroutines.*
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlin.time.Duration

private class Shard<K, M : Any, R : Any> {
    val lock = Mutex()
    val slots = mutableMapOf<K, Cell<M, R>>()
}

internal class Directory<K : Any, M : Any, R : Any>(
    private val system: LocalSystem,
    private val limits: MailboxLimits,
    private val sizeOf: (M) -> Long,
    private val create: suspend (K) -> Actor<M, R>
) : ActorDirectory<K, M, R>, Drainable {
    override val defaultTimeout get() = system.limits.defaultTimeout
    private val shards = List(system.limits.shards) { Shard<K, M, R>() }

    override suspend fun resolve(key: K, timeout: Duration): Resolution<M, R> {
        val start = system.limits.mark()
        try {
            val result = resolveInternal(key, timeout)
            val reason = (result as? Resolution.Rejected)?.reason
            system.limits.event(ActorPhase.RESOLVE, start,
                if (reason == null) ActorResult.COMPLETED else ActorResult.REJECTED, reason)
            return result
        } catch (e: CancellationException) {
            system.limits.event(ActorPhase.RESOLVE, start, ActorResult.CANCELLED)
            throw e
        }
    }

    private suspend fun resolveInternal(key: K, timeout: Duration): Resolution<M, R> {
        if (system.inside()) return Resolution.Rejected(Reason.Reentrant)
        if (!timeout.isFinite() || !timeout.isPositive()) return Resolution.Rejected(Reason.DeadlineExceeded)
        system.freeze()
        val capacity = system.limits
        if (!system.counts.change {
                if (it.waiters >= capacity.maxResolveWaiters) null else it.copy(waiters = it.waiters + 1)
            }) return Resolution.Rejected(Reason.Full)
        try {
            return withTimeoutOrNull(timeout) {
                val hash = key.hashCode()
                val shard = shards[(hash xor (hash ushr 16)) and (shards.size - 1)]
                var start: CompletableDeferred<Unit>? = null
                val cell = try {
                    shard.lock.withLock {
                        if (!system.active) return@withTimeoutOrNull Resolution.Rejected(Reason.Stopped)
                        shard.slots[key]?.let { return@withLock it }
                        val generation = system.nextGeneration()
                        if (!system.counts.change {
                                if (it.actors >= capacity.maxActors || it.opening >= capacity.maxOpening) null
                                else it.copy(actors = it.actors + 1, opening = it.opening + 1)
                            }) return@withTimeoutOrNull Resolution.Rejected(Reason.OpeningLimit)
                        val barrier = CompletableDeferred<Unit>()
                        start = barrier
                        val fresh = Cell(system, this@Directory, generation, limits, sizeOf)
                        shard.slots[key] = fresh
                        // Do not execute a factory under the shard lock, even with an immediate dispatcher.
                        fresh.job = system.scope.launch(start = CoroutineStart.ATOMIC) {
                            runCell(key, fresh, shard, barrier)
                        }
                        fresh
                    }
                } finally {
                    start?.complete(Unit)
                }
                when {
                    cell.quarantined.load() -> Resolution.Rejected(Reason.Quarantined)
                    cell.closing.load() -> Resolution.Rejected(Reason.Closing)
                    else -> {
                        val ready = cell.ready.await()
                        when {
                            ready is Resolution.Rejected -> ready
                            !system.active -> Resolution.Rejected(Reason.Stopped)
                            cell.closing.load() -> Resolution.Rejected(Reason.Closing)
                            else -> ready
                        }
                    }
                }
            } ?: Resolution.Rejected(Reason.DeadlineExceeded)
        } finally {
            system.counts.change { it.copy(waiters = it.waiters - 1) }
        }
    }

    private suspend fun runCell(key: K, cell: Cell<M, R>, shard: Shard<K, M, R>, start: Deferred<Unit>) {
        var actor: Actor<M, R>? = null
        var result = StopResult.Drained
        try {
            try {
                start.await()
                currentCoroutineContext().ensureActive()
                if (!system.active || cell.closing.load()) return
                actor = create(key)
            } finally {
                system.counts.change { it.copy(opening = it.opening - 1) }
            }
            currentCoroutineContext().ensureActive()
            if (!system.active || cell.closing.load()) return
            cell.ready.complete(Resolution.Ready(cell))
            cell.consume(actor)
        } catch (t: Throwable) {
            result = StopResult.Cancelled
            if (t !is CancellationException || currentCoroutineContext().isActive) system.report(t)
        } finally {
            cell.drain()
            cell.discard()
            withContext(NonCancellable) {
                try {
                    actor?.close()
                } catch (t: Throwable) {
                    cell.quarantined.store(true)
                    result = StopResult.CleanupFailed
                    system.report(t)
                }
                shard.lock.withLock {
                    val failed = cell.quarantined.load()
                    if (!failed) shard.slots.remove(key)
                    system.counts.change {
                        if (failed) it.copy(quarantined = it.quarantined + 1)
                        else it.copy(actors = it.actors - 1)
                    }
                }
                val reason = if (system.active) Reason.LoadFailed else Reason.Stopped
                cell.ready.complete(Resolution.Rejected(reason))
                cell.done.complete(result)
            }
        }
    }

    override suspend fun drain() {
        for (shard in shards) {
            val cells = shard.lock.withLock { shard.slots.values.toList() }
            cells.forEach { it.drain() }
        }
    }

    override suspend fun stop(ref: ActorRef<M, R>, grace: Duration): StopResult {
        if (system.inside()) return StopResult.Reentrant
        require(grace.isFinite() && !grace.isNegative())
        if (ref !is Cell<M, R> || ref.directory !== this) return StopResult.StaleRef
        ref.drain()
        if (ref.done.isCompleted) return ref.done.await()
        return withTimeoutOrNull(grace) { ref.done.await() } ?: run {
            ref.job.cancel()
            StopResult.StillStopping
        }
    }
}

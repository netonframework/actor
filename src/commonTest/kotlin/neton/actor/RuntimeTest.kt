@file:OptIn(kotlin.concurrent.atomics.ExperimentalAtomicApi::class)

package neton.actor

import kotlinx.coroutines.*
import kotlin.concurrent.atomics.AtomicInt
import kotlin.test.*
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.seconds

private val timeout = 5.seconds
private val budget = SystemLimits(32, 16, 256, 256, 4096, 256)
private val mailbox = MailboxLimits(128, 1024)

private fun actor(block: suspend (Int) -> Int) = object : Actor<Int, Int> {
    override suspend fun receive(message: Int) = block(message)
}

private suspend fun ActorDirectory<Int, Int, Int>.ref(key: Int) =
    assertIs<Resolution.Ready<Int, Int>>(resolve(key, timeout)).ref

private fun exercise(
    limits: SystemLimits = budget,
    scheduler: ActorScheduler = CoroutineActorScheduler(),
    body: suspend CoroutineScope.(ActorSystem) -> Unit
) = runBlocking {
    withTimeout(15.seconds) {
        val system = actorSystem(this, limits, scheduler)
        try {
            body(system)
        } finally {
            system.shutdown(timeout)
        }
    }
}

class RuntimeTest {
    @Test fun coalescesAndSerializes() = exercise { system ->
        val opened = AtomicInt(0)
        val gate = CompletableDeferred<Unit>()
        val entered = CompletableDeferred<Unit>()
        val dir = system.register<Int, Int, Int>("player", mailbox, { 1L }) {
            check(opened.fetchAndAdd(1) == 0)
            entered.complete(Unit)
            gate.await()
            var state = 0
            actor {
                val before = state
                yield()
                state = before + it
                state
            }
        }
        val first = async { dir.ref(1) }
        entered.await()
        val refs = List(80) { async(Dispatchers.Default) { dir.ref(1) } }
        first.cancelAndJoin()
        gate.complete(Unit)
        val all = refs.awaitAll()
        assertEquals(1, opened.load())
        assertTrue(all.all { it === all.first() })
        val results = all.map { async(Dispatchers.Default) { it.ask(1, timeout) } }.awaitAll()
        assertEquals((1..80).toList(), results.map { assertIs<Outcome.Completed<Int>>(it).value }.sorted())
        assertEquals(StopResult.Drained, system.shutdown(timeout))
        assertEquals(Usage(), system.usage())
    }

    @Test fun saturationAndQueuedExpiry() = exercise(budget.copy(maxMessages = 2)) { system ->
        val started = CompletableDeferred<Unit>()
        val gate = CompletableDeferred<Unit>()
        val seen = mutableListOf<Int>()
        val dir = system.register<Int, Int, Int>("player", MailboxLimits(2, 4, 2), { it.toLong() }) {
            actor { seen.add(it); started.complete(Unit); gate.await(); it }
        }
        val a = dir.ref(1)
        val b = dir.ref(2)
        assertEquals(Admission.Rejected(Reason.InvalidCost), a.tryTell(0, timeout))
        assertEquals(Admission.Rejected(Reason.TooLarge), a.tryTell(3, timeout))
        assertEquals(Admission.Accepted, a.tryTell(1, timeout))
        started.await()
        assertEquals(Outcome.NotStarted(Reason.DeadlineExceeded), a.ask(2, 50.milliseconds))
        assertEquals(Admission.Rejected(Reason.Full), a.tryTell(1, timeout))
        assertEquals(Outcome.Rejected(Reason.Full), b.ask(1, timeout))
        assertEquals(3L, system.usage().bytes)
        gate.complete(Unit)
        assertEquals(StopResult.Drained, system.shutdown(timeout))
        assertEquals(listOf(1), seen)
        assertEquals(Usage(), system.usage())
    }

    @Test fun runningTimeoutKeepsOwnership() = exercise { system ->
        val gate = CompletableDeferred<Unit>()
        val started = CompletableDeferred<Unit>()
        val dir = system.register<Int, Int, Int>("player", mailbox, { 1L }) {
            var total = 0
            actor {
                if (it == 1) { started.complete(Unit); gate.await() }
                total += it
                total
            }
        }
        val a = dir.ref(1)
        val b = dir.ref(2)
        val request = async { a.ask(1, 200.milliseconds) }
        started.await()
        assertIs<Outcome.Unknown>(request.await())
        val next = async(start = CoroutineStart.UNDISPATCHED) { a.ask(2, timeout) }
        assertEquals(Outcome.Completed(2), b.ask(2, timeout))
        assertFalse(next.isCompleted)
        gate.complete(Unit)
        assertEquals(Outcome.Completed(3), next.await())
    }

    @Test fun generationAndWithdrawal() = exercise { system ->
        val dir = system.register<Int, Int, Int>("player", mailbox, { 1L }) { actor { it } }
        val other = system.register<Int, Int, Int>("room", mailbox, { 1L }) { actor { it } }
        val old = dir.ref(1)
        assertEquals(StopResult.StaleRef, other.stop(old, timeout))
        assertEquals(StopResult.Drained, dir.stop(old, timeout))
        val fresh = dir.ref(1)
        assertNotEquals(old.generation, fresh.generation)
        assertEquals(Outcome.Rejected(Reason.StaleRef), old.ask(1, timeout))
        assertEquals(StopResult.Drained, dir.stop(old, timeout))
        assertEquals(Outcome.Completed(1), fresh.ask(1, timeout))
        system.withdraw()
        assertEquals(Resolution.Rejected(Reason.Stopped), dir.resolve(2, timeout))
        assertEquals(Admission.Rejected(Reason.Stopped), fresh.tryTell(2, timeout))
    }

    @Test fun rejectsNestedWaitAndQuarantinesCloseFailure() = exercise { system ->
        lateinit var ref: ActorRef<Int, Int>
        val dir = system.register<Int, Int, Int>("player", mailbox, { 1L }) {
            object : Actor<Int, Int> {
                override suspend fun receive(message: Int): Int {
                    assertEquals(Outcome.Rejected(Reason.Reentrant), ref.ask(message, timeout))
                    assertEquals(StopResult.Reentrant, system.shutdown(timeout))
                    return message
                }
                override suspend fun close() = error("failed cleanup")
            }
        }
        ref = dir.ref(1)
        assertEquals(Outcome.Completed(2), ref.ask(2, timeout))
        assertEquals(StopResult.CleanupFailed, dir.stop(ref, timeout))
        assertEquals(Resolution.Rejected(Reason.Quarantined), dir.resolve(1, timeout))
        assertEquals(StopResult.CleanupFailed, system.shutdown(timeout))
        assertEquals(Usage(actors = 1, quarantined = 1), system.usage())
    }

    @Test fun replaceableSchedulerHonorsBothBudgets() {
        val yields = AtomicInt(0)
        val scheduler = object : ActorScheduler {
            override val dispatcher = Dispatchers.Default.limitedParallelism(1)
            override suspend fun checkpoint() {
                check(yields.fetchAndAdd(1) >= 0)
                yield()
            }
        }
        exercise(scheduler = scheduler) { system ->
            val batch = system.register<Int, Int, Int>("batch",
                mailbox.copy(batchSize = 2, batchDuration = timeout), { 1L }) { actor { it } }
            val time = system.register<Int, Int, Int>("time",
                mailbox.copy(batchDuration = 1.milliseconds), { 1L }) { actor { delay(10); it } }
            val a = batch.ref(1)
            repeat(6) { assertEquals(Admission.Accepted, a.tryTell(it, timeout)) }
            assertEquals(StopResult.Drained, batch.stop(a, timeout))
            assertEquals(3, yields.load())
            val b = time.ref(1)
            assertEquals(Outcome.Completed(2), b.ask(2, timeout))
            assertEquals(StopResult.Drained, time.stop(b, timeout))
            assertEquals(4, yields.load())
        }
    }

    @Test fun shutdownWhileOpening() = exercise { system ->
        val entered = CompletableDeferred<Unit>()
        val gate = CompletableDeferred<Unit>()
        val dir = system.register<Int, Int, Int>("player", mailbox, { 1L }) {
            entered.complete(Unit)
            gate.await()
            actor { it }
        }
        val pending = async { dir.resolve(1, timeout) }
        entered.await()
        system.withdraw()
        gate.complete(Unit)
        assertEquals(Resolution.Rejected(Reason.Stopped), pending.await())
        assertEquals(StopResult.Drained, system.shutdown(timeout))
        assertEquals(Usage(), system.usage())
    }

    @Test fun failedFactoryAndReceiveReleaseResources() = exercise { system ->
        val entered = CompletableDeferred<Unit>()
        val gate = CompletableDeferred<Unit>()
        val dir = system.register<Int, Int, Int>("player", mailbox, { 1L }) { key ->
            if (key == 0) error("load")
            actor {
                entered.complete(Unit)
                gate.await()
                error("failed turn")
            }
        }
        assertEquals(Resolution.Rejected(Reason.LoadFailed), dir.resolve(0, timeout))
        assertEquals(Usage(), system.usage())
        val ref = dir.ref(1)
        val running = async { ref.ask(1, timeout) }
        entered.await()
        val queued = async(start = CoroutineStart.UNDISPATCHED) { ref.ask(2, timeout) }
        gate.complete(Unit)
        assertIs<Outcome.Unknown>(running.await())
        assertIs<Outcome.NotStarted>(queued.await())
        assertEquals(StopResult.Cancelled, dir.stop(ref, timeout))
        assertEquals(Usage(), system.usage())
    }

    @Test fun cancelledWaiterCannotFreeQueuedBytes() = exercise { system ->
        val gate = CompletableDeferred<Unit>()
        val started = CompletableDeferred<Unit>()
        val dir = system.register<Int, Int, Int>("player", mailbox, { 1L }) {
            actor {
                check(it == 1)
                started.complete(Unit)
                gate.await()
                it
            }
        }
        val ref = dir.ref(1)
        ref.tryTell(1, timeout)
        started.await()
        val waiting = async(start = CoroutineStart.UNDISPATCHED) { ref.ask(2, timeout) }
        waiting.cancelAndJoin()
        assertEquals(0, system.usage().asks)
        assertEquals(2, system.usage().messages)
        gate.complete(Unit)
        assertEquals(StopResult.Drained, dir.stop(ref, timeout))
        assertEquals(Usage(), system.usage())
    }

    @Test fun forcedStopWaitsForRealExit() = exercise { system ->
        val gate = CompletableDeferred<Unit>()
        val entered = CompletableDeferred<Unit>()
        val dir = system.register<Int, Int, Int>("player", mailbox, { 1L }) {
            actor {
                withContext(NonCancellable) { entered.complete(Unit); gate.await() }
                it
            }
        }
        val ref = dir.ref(1)
        val request = async { ref.ask(1, timeout) }
        entered.await()
        try {
            assertEquals(StopResult.StillStopping, dir.stop(ref, 10.milliseconds))
            assertEquals(Resolution.Rejected(Reason.Closing), dir.resolve(1, timeout))
        } finally {
            gate.complete(Unit)
        }
        request.await()
        assertEquals(StopResult.Cancelled, dir.stop(ref, timeout))
        assertNotEquals(ref.generation, dir.ref(1).generation)
    }
}

private data class PlayerKey(val realmId: Int, val roleId: Int)

class PlayerTest {
    @Test fun separateRealmsAndImmediateReuse() = exercise(budget.copy(maxMessages = 1)) { system ->
        val players = system.register<PlayerKey, Int, Int>("players", MailboxLimits(1, 64), { 64L }) {
            var coins = 0
            actor { delta -> coins += delta; coins }
        }
        suspend fun login(realm: Int) = assertIs<Resolution.Ready<Int, Int>>(
            players.resolve(PlayerKey(realm, 7), timeout)
        ).ref
        val first = login(1)
        val second = login(2)
        repeat(100) { assertEquals(Outcome.Completed(it + 1), first.ask(1, timeout)) }
        assertEquals(Outcome.Completed(0), second.ask(0, timeout))
        assertEquals(Outcome.Completed(100), login(1).ask(0, timeout))
    }

    @Test fun globalByteLimitDoesNotOverflow() = exercise(budget.copy(maxBytes = Long.MAX_VALUE)) { system ->
        val gate = CompletableDeferred<Unit>()
        val dir = system.register<Int, Int, Int>("player", MailboxLimits(2, Long.MAX_VALUE),
            { Long.MAX_VALUE }) { actor { gate.await(); it } }
        val first = dir.ref(1)
        val second = dir.ref(2)
        assertEquals(Admission.Accepted, first.tryTell(1, timeout))
        assertEquals(Admission.Rejected(Reason.Full), first.tryTell(2, timeout))
        assertEquals(Admission.Rejected(Reason.Full), second.tryTell(3, timeout))
        gate.complete(Unit)
        assertEquals(StopResult.Drained, system.shutdown(timeout))
        assertEquals(Usage(), system.usage())
    }
}

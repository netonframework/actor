package neton.actor

import kotlinx.coroutines.*
import kotlin.test.*
import kotlin.time.Duration
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.seconds

private class Counter : Actor<Int, Int> {
    private var total = 0
    override suspend fun receive(message: Int): Int {
        total += message
        return total
    }
}

class DefaultsTest {
    @Test fun minimalApi() = runBlocking {
        val result = withActorSystem {
            val counters = actors { _: String -> Counter() }
            val other = actors { _: String -> Counter() }
            assertEquals(Outcome.Completed(10), counters.ask("a", 10))
            assertEquals(Outcome.Completed(30), counters.ask("a", 20))
            assertEquals(Outcome.Completed(20), counters.ask("b", 20))
            other.ask("a", 1)
        }
        assertEquals(Outcome.Completed(1), result)
    }

    @Test fun explicitLifecycleAndDefaultTtl() = runBlocking {
        val system = actorSystem(this)
        try {
            val counters = system.actors("counter") { _: String -> Counter() }
            assertFailsWith<IllegalStateException> { system.actors("counter") { _: Int -> Counter() } }
            val ref = assertIs<Resolution.Ready<Int, Int>>(counters.resolve("a")).ref
            assertEquals(Admission.Accepted, ref.tryTell(1))
            assertEquals(Outcome.Completed(3), ref.ask(2))
            assertEquals(StopResult.Drained, counters.stop(ref))
        } finally {
            assertEquals(StopResult.Drained, system.shutdown())
        }
    }

    @Test fun partialOverrides() = runBlocking {
        withActorSystem(SystemLimits(maxActors = 1, defaultTimeout = 2.seconds)) {
            val counters = actors(
                name = "counter",
                mailbox = MailboxLimits(maxMessages = 8, maxMessageBytes = 32),
                sizeOf = { value: Int -> value.toLong() }
            ) { _: String -> Counter() }
            assertEquals(Outcome.Rejected(Reason.TooLarge), counters.ask("a", 33))
            assertEquals(Outcome.Completed(1), counters.ask("a", 1))
            assertEquals(Outcome.Rejected(Reason.OpeningLimit), counters.ask("b", 1))
            assertEquals(Outcome.Rejected(Reason.DeadlineExceeded), counters.ask("a", 1, Duration.ZERO))
            assertEquals(2.seconds, assertIs<Resolution.Ready<Int, Int>>(counters.resolve("a")).ref.defaultTimeout)
        }
    }

    @Test fun scopePreservesOriginalFailure() = runBlocking {
        val original = IllegalArgumentException("body")
        val failure = assertFailsWith<IllegalArgumentException> {
            withActorSystem {
                val counters = actors { _: Int ->
                    object : Actor<Int, Int> {
                        override suspend fun receive(message: Int) = message
                        override suspend fun close() = error("close")
                    }
                }
                assertEquals(Outcome.Completed(1), counters.ask(1, 1))
                throw original
            }
        }
        assertSame(original, failure)
        assertTrue(failure.suppressedExceptions.single().message.orEmpty().contains("CleanupFailed"))
    }

    @Test fun rejectsInvalidDefaults() {
        assertFailsWith<IllegalArgumentException> { SystemLimits(defaultTimeout = Duration.INFINITE) }
        assertFailsWith<IllegalArgumentException> { SystemLimits(defaultTimeout = 0.milliseconds) }
        assertFailsWith<IllegalArgumentException> { MailboxLimits(maxMessages = 0) }
    }

    @Test fun lookupConsumesPartOfTheSameBudget() = runBlocking {
        val target = object : ActorRef<Int, Int> {
            override val generation = 1L
            override fun tryTell(message: Int, ttl: Duration) = error("unused")
            override suspend fun ask(message: Int, timeout: Duration): Outcome<Int> {
                assertTrue(timeout.isPositive() && timeout < 2.seconds)
                return Outcome.Completed(message)
            }
        }
        val directory = object : ActorDirectory<Int, Int, Int> {
            override suspend fun stop(ref: ActorRef<Int, Int>, grace: Duration) = error("unused")
            override suspend fun resolve(key: Int, timeout: Duration): Resolution<Int, Int> {
                assertEquals(2.seconds, timeout)
                delay(10)
                return Resolution.Ready(target)
            }
        }
        assertEquals(Outcome.Completed(7), directory.ask(1, 7, 2.seconds))
    }

    @Test fun cancelledScopeClosesItsActors() = runBlocking {
        val started = CompletableDeferred<Unit>()
        val closed = CompletableDeferred<Unit>()
        val job = launch {
            withActorSystem {
                val counters = register("counters") { _: Int ->
                    object : Actor<Int, Int> {
                        override suspend fun receive(message: Int): Int {
                            started.complete(Unit)
                            awaitCancellation()
                        }
                        override suspend fun close() { closed.complete(Unit) }
                    }
                }
                counters.ask(1, 1)
            }
        }
        withTimeout(5.seconds) {
            started.await()
            job.cancelAndJoin()
            assertTrue(closed.isCompleted)
        }
    }
}

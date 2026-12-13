package neton.actor

import kotlinx.coroutines.*
import kotlinx.coroutines.channels.Channel
import kotlin.test.*
import kotlin.time.Duration
import kotlin.time.Duration.Companion.seconds

class DeadlineTest {
    @Test fun handlerBudgetAndIsolatedObservation() = runBlocking {
        val events = Channel<ActorEvent>(8)
        withActorSystem(limits = SystemLimits(observe = { events.trySend(it); error("metrics") })) {
            val actors = actors { _: String -> object : Actor<Unit, Duration> {
                override suspend fun receive(message: Unit) = checkNotNull(ActorDeadline.remainingOrNull())
            } }
            val value = actors.ask("k", Unit, 1.seconds).fold({ it }, { error("$it") }, { error("$it") }, { error("$it") })
            assertTrue(value.isPositive() && value <= 1.seconds)
            assertNull(ActorDeadline.remainingOrNull())
            assertEquals(ActorPhase.entries.toSet() - ActorPhase.ADMISSION,
                List(4) { events.tryReceive().getOrThrow().phase }.toSet())
        }
    }
}

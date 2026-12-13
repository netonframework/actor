# Actor

**English** · [简体中文](readme.zh-Hans.md)

**One writer per key, even across suspension points.**

Actor is a local runtime for stateful Kotlin/Native services. Route commands by seat, player, room, or account. Each key gets a bounded FIFO mailbox and one coroutine that owns its state. When a handler suspends, other keys can make progress while the next command for that key waits.

[Quick start](#quick-start) · [Run the example](#one-seat-two-claims) · [Delivery semantics](#delivery-semantics) · [Capacity](#capacity-and-scheduling) · [Public API](src/commonMain/kotlin/neton/actor/Actor.kt) · [A2 specification (中文)](SPEC.md)

> **A2 prototype** · Kotlin/Native 2.5.0 · kotlinx.coroutines 1.11.0 · macOS ARM64 and Linux x64/ARM64
>
> Source distribution only. The API can change. Actor runs without Neton, a network transport, or a database.

## Quick start

Define the state once. The key selects the instance, and the factory supplies its initial state. This example uses the defaults for every limit and timeout.

```kotlin
import kotlinx.coroutines.runBlocking
import neton.actor.*

class Counter : Actor<Int, Int> {
    private var total = 0
    override suspend fun receive(message: Int): Int {
        total += message
        return total
    }
}

fun main() = runBlocking {
    withActorSystem {
        val counters = actors { _: String -> Counter() }
        check(counters.ask("a", 10) == Outcome.Completed(10))
        check(counters.ask("a", 20) == Outcome.Completed(30))
        check(counters.ask("b", 20) == Outcome.Completed(20))
    }
}
```

`withActorSystem` returns the block's result and shuts down its actors on exit. Use `actorSystem(scope)` and explicit `shutdown()` for a long-lived service. Register all directories before the first lookup. Each anonymous registration has its own key space.

### Override only what matters

Reuse the counter above. Add the import at the top of the file.

```kotlin
import kotlin.time.Duration.Companion.seconds

suspend fun configured() = withActorSystem(
    limits = SystemLimits(maxActors = 4096, defaultTimeout = 2.seconds)
) {
    val counters = actors(
        name = "counters",
        mailbox = MailboxLimits(maxMessages = 16)
    ) { _: String -> Counter() }

    counters.ask("a", 10, timeout = 1.seconds)
}
```

| Setting | Default |
| --- | --- |
| System | 1,024 actors, 32 concurrent loads, 512 resolving callers, 16 shards |
| Shared capacity | 8,192 messages, 8 MiB estimated cost, 2,048 pending asks |
| Per key | 64 messages, 64 KiB estimated cost, 64 messages or 2 ms per batch |
| Time | 3 s for lookup, ask or tell TTL, 5 s shutdown grace |

A keyed `ask` spends one timeout across lookup and delivery. An explicit call timeout overrides the system default. For repeated calls, `resolve(key)` returns `Resolution.Ready(ref)` or `Resolution.Rejected(reason)`. The reference supports `ask(message)` and `tryTell(message)`.

The default cost is a flat **256 bytes per message**. For variable payloads, pass a cost function such as `sizeOf = { data: ByteArray -> 64L + data.size }`. Choose the overhead for your own message format. The budget limits estimated cost, not heap usage.

### Choose a lifetime

| Use case | Entry point | On exit |
| --- | --- | --- |
| A job, test or standalone program | `withActorSystem { … }` | Drains automatically. Any result other than `Drained` raises an exception. If the block already failed, the shutdown exception is suppressed on the original failure. |
| A long-running service with staged shutdown | `val system = actorSystem(scope)` | Call `system.shutdown()` before leaving the host scope and inspect the result. Parent cancellation also cancels child jobs. |

Register once at service startup and share the directory across requests. Use `val counters = system.actors { _: String -> Counter() }` or the explicit named form `system.register("counters") { _: String -> Counter() }`.

## One seat, two claims

Imagine two requests for the last seat. The first checks availability, suspends, then marks the seat taken. If a second request could enter during that pause, both might win.

```text
show-42/A7   [ check ─── suspend ─── commit → Won ] [ check → Taken ]
show-42/B3         [ check → commit → Won ]
                   └─ a different key can run independently
```

The test below deliberately yields between the check and the write. Either caller can win. Exactly one should.

### Run it from a checkout

Use JDK 17 and the included Gradle wrapper. The first build downloads the Kotlin/Native toolchain.

```sh
git clone https://github.com/netonframework/actor.git
cd actor
./gradlew macosArm64Test
```

On Linux, use `./gradlew linuxX64Test` or `./gradlew linuxArm64Test` on the matching host. Save the following file as `src/commonTest/kotlin/SeatTest.kt` and rerun the test task.

```kotlin
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertIs
import kotlinx.coroutines.*
import neton.actor.*

enum class Claim { Won, Taken }

class Seat : Actor<Unit, Claim> {
    private var available = true

    override suspend fun receive(message: Unit): Claim {
        if (!available) return Claim.Taken
        yield() // The next claim must wait here.
        available = false
        return Claim.Won
    }
}

class SeatTest {
    @Test
    fun onlyOneWinner() = runBlocking {
        withActorSystem {
            val seats = actors { _: String -> Seat() }
            val claims = List(2) { async { seats.ask("show-42/A7", Unit) } }
            val results = claims.awaitAll().map { assertIs<Outcome.Completed<Claim>>(it).value }
            assertEquals(setOf(Claim.Won, Claim.Taken), results.toSet())
        }
    }
}
```

Both calls return `Completed`. One carries `Won` and the other `Taken`. A business refusal is a valid reply. The seat lives in memory, so recreating the actor resets it. A real reservation service must persist the decision before acknowledging it.

### Use it in another project

Clone this repository into `actor/` under a Kotlin Multiplatform project using Kotlin 2.5.0. Include the module in the host build and use Maven Central for dependencies. The host must declare compatible Native targets.

```kotlin
// settings.gradle.kts
include(":actor")
```

```kotlin
// build.gradle.kts
kotlin {
    sourceSets {
        commonMain.dependencies { implementation(project(":actor")) }
        commonTest.dependencies { implementation(kotlin("test")) }
    }
}
```

The same test runs in the host's `commonTest` source set. The metadata `com.netonstream:actor:0.1.0-SNAPSHOT` identifies the local build. There is no published Maven dependency yet.

## Delivery semantics

Choose `tryTell(message, ttl)` when you only need an admission decision. It returns immediately. `Admission.Accepted` means the message entered memory. It may still expire in the queue. Use `ask(message, timeout)` when the caller needs a result. Neither operation waits for a full mailbox to make room.

| Result of `ask` | What you know | What to do |
| --- | --- | --- |
| `Rejected(reason)` | The mailbox did not accept the command. | Back off on `Full`. Resolve a fresh reference on `StaleRef`. Fix invalid costs before retrying. |
| `NotStarted(reason)` | The command was admitted but never entered `receive`. | Retry only while the request is still useful. |
| `Completed(value)` | The handler returned a business result. | Interpret the value using the application's commit rules. |
| `Unknown(reason)` | Execution may have changed state. | Look up the original operation ID before retrying a write. |

**A timeout cannot undo a reservation.** If the caller stops waiting after `receive` begins, the handler can still finish. A cancelled caller gets `CancellationException`. Neither case proves rollback. For durable writes, persist the operation ID and its result in the same transaction as the change.

For a single call, prefer `seats.ask(key, Unit)`. It deducts lookup time automatically. If you split the operation into `resolve` and `ref.ask`, pass the remaining time at each step. Both durations must be positive and finite.

## Capacity and scheduling

| Control | Scope | Practical effect |
| --- | --- | --- |
| `SystemLimits` | All directories in a system | Bounds actor slots, concurrent loads, resolving callers, pending asks, messages and byte estimates. |
| `MailboxLimits` | Each active key | Bounds messages, estimated bytes and individual message size. One running command fills a mailbox with `maxMessages = 1`. |
| `sizeOf` | Each submission | Supply a positive, fast estimate in bytes. Include retained buffers. A message costing more than the per-message limit is rejected. |
| `shards` | Each directory | Defaults to 16. A power of two partitions key lookup and creation locks. Shards have no thread affinity. |
| `ActorScheduler` | One system | The default uses `Dispatchers.Default` and yields between turns after 64 messages or 2 ms, whichever comes first. |

Queued and running messages both count. If a waiting caller leaves, its queued envelope still consumes capacity until removed. Byte estimates exclude actor state and replies. Bound those separately. Inspect `system.usage()` for current counts and pass `onFailure` to report unexpected exceptions.

A checkpoint cannot interrupt a long handler. Split CPU-heavy work into smaller turns. To change scheduling, supply an `ActorScheduler` with a dispatcher and a cancellation-aware `checkpoint()`.

## Ownership and shutdown

1. **Register before resolving.** The first resolution freezes registration. Concurrent lookups of the same key share one load. Use immutable keys with stable equality and hashing.
2. **Keep state inside the actor.** Order follows successful mailbox admission. Transfer immutable data, keep mutable buffers private, and avoid waiting on another actor from a handler. Nested same-system `ask` and `resolve` return `Reentrant`.
3. **Retire keys explicitly.** Call `directory.stop(ref, grace)` when an entity leaves. The next instance has a new generation. An old reference cannot stop its replacement. A failed `close()` quarantines the key.
4. **Drain before releasing dependencies.** Call `system.withdraw()` to close admission, then `system.shutdown(grace)`. Shutdown also withdraws automatically. On `StillStopping`, keep shared resources alive and wait for actual termination. On `CleanupFailed`, reconcile ownership before restarting.

Ordering is local to one system, directory and key. Separate processes need an ownership protocol. Cross-key transactions, persistence, automatic retries and remote delivery belong to the application.

## Explore the implementation

| Question | Start here |
| --- | --- |
| How do concurrent callers share a load? | [Directory.kt](src/commonMain/kotlin/neton/actor/Directory.kt) |
| Who wins a timeout race? | [Cell.kt](src/commonMain/kotlin/neton/actor/Cell.kt) |
| Where are admission and shutdown coordinated? | [LocalSystem.kt](src/commonMain/kotlin/neton/actor/LocalSystem.kt) |
| How are these contracts tested? | [DefaultsTest.kt](src/commonTest/kotlin/neton/actor/DefaultsTest.kt) · [RuntimeTest.kt](src/commonTest/kotlin/neton/actor/RuntimeTest.kt) |

**Verification.** All 19 A2 tests passed on macOS ARM64. Linux x64 and ARM64 library and test sources were cross-compiled. Linux runtime results and throughput measurements are still open.

**Contributing.** For a concurrency change, include a test that forces the relevant interleaving with a gate such as `CompletableDeferred`. State which result the caller should observe and verify that capacity is released after shutdown.

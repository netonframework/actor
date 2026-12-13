# Actor

[English](README.md) · **简体中文**

**同一个键只有一个写入者，协程挂起时也一样。**

Actor 是面向 Kotlin/Native 有状态服务的本地运行时。你可以按座位、玩家、房间或账户分发命令。每个键拥有一个有界 FIFO 邮箱，由一个协程依次处理。处理器挂起时，同键的下一条命令继续等待，其他键仍可推进。

[快速上手](#快速上手) · [运行示例](#两个请求争一个座位) · [投递语义](#投递语义) · [容量与调度](#容量与调度) · [公共 API](src/commonMain/kotlin/neton/actor/Actor.kt) · [A2 设计规范](SPEC.md)

> **A2 原型** · Kotlin/Native 2.5.0 · kotlinx.coroutines 1.11.0 · macOS ARM64 与 Linux x64/ARM64
>
> 当前仅提供源码，API 仍可能调整。运行 Actor 无须引入 Neton、网络库或数据库。

## 快速上手

写一个持有状态的计数器。键决定使用哪个实例，工厂负责提供初始状态。下面的代码直接使用默认容量和超时。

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

`withActorSystem` 返回代码块的结果，退出时自动关闭系统。常驻服务可使用 `actorSystem(scope)` 并显式调用 `shutdown()`。首次查找前要完成所有目录的注册。每个匿名目录都拥有独立的键空间。

### 只配置需要调整的项

沿用上面的计数器，将新增的 import 放在文件开头。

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

| 配置范围 | 默认值 |
| --- | --- |
| 系统 | 1,024 个实例、32 个并发加载、512 个解析等待者、16 个分片 |
| 共享容量 | 8,192 条消息、8 MiB 估算成本、2,048 个待回复请求 |
| 每个键 | 64 条消息、64 KiB 估算成本，每批 64 条或 2 毫秒 |
| 时间 | 查找、问答和单向投递有效期均为 3 秒，关闭宽限期为 5 秒 |

按键调用 `ask` 时，查找和投递共用一次超时预算。单次调用传入的时长优先于系统默认值。连续操作同一实体时，可通过 `resolve(key)` 取得 `Resolution.Ready(ref)` 或 `Resolution.Rejected(reason)`。成功后使用绑定当前代次的引用调用 `ask(message)` 或 `tryTell(message)`。

默认每条消息按 **256 字节** 估算。对于变长载荷，可传入 `sizeOf = { data: ByteArray -> 64L + data.size }`，根据实际格式调整固定开销。字节预算限制的是估算成本，进程内存仍需独立监控。

### 选择生命周期

| 场景 | 入口 | 退出行为 |
| --- | --- | --- |
| 一次任务、测试或独立程序 | `withActorSystem { … }` | 自动排空。关闭结果若为非 `Drained`，会抛出异常。已有业务异常时，关闭异常附加在原异常上。 |
| 常驻服务，需要分阶段停机 | `val system = actorSystem(scope)` | 宿主在退出前调用 `system.shutdown()` 并检查返回值。取消父作用域也会取消子任务。 |

在常驻服务中只注册一次目录，所有请求复用它。例如 `val counters = system.actors { _: String -> Counter() }`。需要显式命名时，`system.register("counters") { _: String -> Counter() }` 仍然可用。两种写法任选其一。

## 两个请求争一个座位

假设两个请求同时预订最后一个座位。第一个请求查到有票，挂起后再把座位标为已售。如果第二个请求在挂起期间也能进入，就可能把同一个座位卖两次。

```text
show-42/A7   [ 检查 ─── 挂起 ─── 写入 → 预订成功 ] [ 检查 → 已售出 ]
show-42/B3         [ 检查 → 写入 → 预订成功 ]
                   └─ 另一个座位可以独立处理
```

下面的测试故意在检查和写入之间调用 `yield()`。哪个请求先抢到座位并不确定，但最终只能有一个成功。

### 从源码运行

准备 JDK 17，使用仓库自带的 Gradle Wrapper。首次构建会下载 Kotlin/Native 工具链。

```sh
git clone https://github.com/netonframework/actor.git
cd actor
./gradlew macosArm64Test
```

在 Linux 上，根据主机架构执行 `./gradlew linuxX64Test` 或 `./gradlew linuxArm64Test`。把下面的代码保存到 `src/commonTest/kotlin/SeatTest.kt`，再次运行对应的测试任务。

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

两个请求都会收到 `Completed`，一个结果是 `Won`，另一个是 `Taken`。座位已售出也属于正常业务应答。示例只在内存中保存状态，重建实例后座位会恢复可用。真实订票服务应先持久化预订结果，再向调用方确认。

### 接入已有项目

将本仓库克隆到 Kotlin 2.5.0 多平台项目根目录下的 `actor/`。在宿主工程中引入该模块，配置 Maven Central，并声明兼容的 Native 目标。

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

同一份测试也可以放进宿主工程的 `commonTest`。`com.netonstream:actor:0.1.0-SNAPSHOT` 是本地构建坐标，尚未发布到 Maven 仓库。

## 投递语义

只需知道消息是否入队时，使用 `tryTell(message, ttl)`。它立即返回。`Admission.Accepted` 表示消息已进入内存，排队期间仍可能过期。需要处理结果时，使用 `ask(message, timeout)`。邮箱已满时，两者都会立即拒绝。

| `ask` 的结果 | 能确定什么 | 调用方怎么做 |
| --- | --- | --- |
| `Rejected(reason)` | 邮箱没有接纳这条命令。 | 遇到 `Full` 时退避，遇到 `StaleRef` 时重新获取引用，成本估算无效时先修正估算。 |
| `NotStarted(reason)` | 消息已入队，但从未进入 `receive`。 | 请求仍有效时可以考虑重试。 |
| `Completed(value)` | 处理器返回了业务结果。 | 根据业务提交规则判断是否成功。 |
| `Unknown(reason)` | 操作可能已经改变状态。 | 重试写入前，先用原操作 ID 查询结果。 |

**调用方超时，座位仍可能已经订好。** 一旦进入 `receive`，即使调用方停止等待，处理器仍可能完成。调用方主动取消会收到 `CancellationException`。这两种情况都无法证明事务已经回滚。需要持久化的写操作，应把操作 ID、处理结果和状态变更放进同一笔事务。

单次调用优先用 `seats.ask(key, Unit)`，它会自动扣除查找耗时。如果分开调用 `resolve` 和 `ref.ask`，请在每一步传入请求的剩余时间。两者都要求有限的正时长。

## 容量与调度

| 配置 | 作用范围 | 实际影响 |
| --- | --- | --- |
| `SystemLimits` | 系统内所有目录 | 限制实例总数、并发加载数、解析等待者、待回复请求数、消息总量和估算字节数。 |
| `MailboxLimits` | 每个活动键 | 限制消息数、估算总字节和单条大小。配置 `maxMessages = 1` 时，执行中的一条命令就占满了邮箱。 |
| `sizeOf` | 每次投递 | 快速返回正数形式的字节估算，计入消息持有的缓冲区。估算成本超过单条上限时拒绝投递。 |
| `shards` | 每个目录 | 默认 16，取值为 2 的幂。分片让不同键分摊查找和创建时的锁竞争，无须绑定线程。 |
| `ActorScheduler` | 单个系统 | 默认使用 `Dispatchers.Default`。每批达到 64 条或经过 2 毫秒时，在消息边界让出调度机会。 |

排队和执行中的消息都计入额度。即使等待方已经离开，队列里的消息也要等到实际移除才会归还容量。实体状态和回复需要单独控制内存。通过 `system.usage()` 可以查看当前用量，通过 `onFailure` 可以上报意外异常。

调度检查点无法打断正在运行的长任务。CPU 密集型工作应拆成更小的处理单元。如需替换调度策略，实现 `ActorScheduler`，提供调度器和响应取消的 `checkpoint()`。

## 状态归属与停机

1. **先注册，再查找。** 首次解析会冻结注册。同一个键的并发请求共享一次加载。键应保持不可变，并具备稳定的相等性和哈希值。
2. **把可变状态留在 Actor 内部。** 消息按成功入队的顺序处理。跨边界传递不可变数据，避免暴露可变缓冲区。处理器内不要等待其他 Actor。同一系统内嵌套调用 `ask` 或 `resolve` 会返回 `Reentrant`。
3. **显式回收实例。** 实体离开时调用 `directory.stop(ref, grace)`。重新创建的实例会获得新的代次，旧引用无法停止新实例。`close()` 失败会隔离该键。
4. **先排空，再释放依赖。** 调用 `system.withdraw()` 停止接纳新请求，再调用 `system.shutdown(grace)`。直接调用 shutdown 也会自动停止接纳。收到 `StillStopping` 时保留共享资源，继续等待任务真正结束。收到 `CleanupFailed` 时，先核实状态归属再重启。

顺序保证仅覆盖同一个系统、同一个目录和同一个键。多个进程需要额外协调写入权。跨键事务、持久化、自动重试和远程投递由应用负责。

## 阅读源码

| 想了解的问题 | 建议从这里开始 |
| --- | --- |
| 并发请求如何共享一次加载？ | [Directory.kt](src/commonMain/kotlin/neton/actor/Directory.kt) |
| 超时和开始执行同时发生时如何裁决？ | [Cell.kt](src/commonMain/kotlin/neton/actor/Cell.kt) |
| 系统如何协调准入和停机？ | [LocalSystem.kt](src/commonMain/kotlin/neton/actor/LocalSystem.kt) |
| 如何验证这些并发契约？ | [DefaultsTest.kt](src/commonTest/kotlin/neton/actor/DefaultsTest.kt) · [RuntimeTest.kt](src/commonTest/kotlin/neton/actor/RuntimeTest.kt) |

**验证范围**　A2 的 19 项测试已在 macOS ARM64 上通过。Linux x64 和 ARM64 已完成库与测试源码的交叉编译，仍需实机运行和吞吐量测试。

**参与贡献**　修改并发行为时，建议用 `CompletableDeferred` 等工具控制执行顺序，写出可以稳定复现竞争条件的测试。说明调用方应看到的结果，并验证停机后容量是否归还。

# 用 Rust 编写异步运行时

*通过从零构建一个简单的运行时来深入学习 Rust 异步编程*

> 原文地址：<https://michaelhelvey.dev/posts/rust_async_runtime>

如果你使用 Rust 构建过任何与 Web 相关的东西（或者任何需要通过网络与其他服务通信的东西），你几乎肯定遇到过 `async`/`await` 语法。你可能也安装过某个异步运行时（大概率是 `tokio`）。

大多数时候，像 `tokio` 这样的库在隐藏底层细节方面做得相当好；你只需要在 `main` 函数上方加一个 `[tokio::main]`，用 `tokio::net::TcpListener` 替代 `std::net::TcpListener`，你的服务器就能神奇地在仅使用几个线程的情况下处理数千个并发 TCP 连接了。

但这背后到底发生了什么？`tokio` 文档中的 ["async in depth" 部分](https://tokio.rs/tokio/tutorial/async) 很好地解释了 Rust 标准库提供的各种异步 trait 和辅助结构体，以及 `tokio` 是如何实现它们的。读完后你会了解到一些概念，比如什么是 Executor、Task、Waker 和 Future。但在文档的示例中，你仍然只是启动一个线程来休眠一段时间，然后使用另一个 crate 中的某个神奇的 `ArcWaker` trait 来调度任务。

这些年来我多次阅读过这些文档，一直是 Rust 异步编程的忠实用户。我读过大量文章，使用过大量库，也写过很多异步代码。但为了真正理解像 `tokio` 这样的运行时所涉及的设计决策和权衡（比如 `Send + 'static` 的 Future 确实很烦人——一个纯粹的单线程运行时会是什么样子呢？），我构建了[自己的 Rust 异步运行时](https://github.com/michaelhelvey/lilfuture)，几乎没有依赖（严格来说有两个；我使用了 `rustix` 来绑定所需的 POSIX API，当然还有 Rust 标准库）。它体积小巧、实现粗糙、可能在某些重要方面存在微妙的错误，除了教育目的外毫无实用价值，但它让我对 Rust 异步运行时有了深刻的理解。

在下面的文章中，我将逐步讲解这个运行时的工作原理以及各部分是如何组合在一起的，最后还会分享一些关于整个过程的思考。

> **注意：** 接下来的文章将是一篇相当深入的异步运行时编写教程，包含大段代码和详细解释。如果你只是想要一个关于 Rust 异步编程的简要概述，我强烈推荐上面提到的 Tokio 文档。

## 什么是异步 I/O？

（如果你已经熟悉非阻塞 I/O、绿色线程等概念，可以直接跳到下一节，因为这部分内容与 Rust 无关。）

在深入讨论这个库之前，我想先简要说明一下这一切的目标是什么。异步或非阻塞 I/O 并非 Rust 独有，大多数语言都有某种支持机制（即使在没有内建支持的语言中，比如 C，也没有什么能阻止你使用操作系统提供的异步 API，只是需要你自己做更多的工作）。

通常，当你进行诸如 `read` 之类的系统调用时，操作系统会暂停发起调用的当前线程，保存栈和其他上下文，换入另一个线程的上下文（可能完全来自另一个进程），然后在等待你请求的字节可用之前执行其他任务。当字节变得可用后，它会在下一次操作系统轮转到时重新调度你的线程执行。这就是多任务操作系统的工作方式。

然而，从你的线程角度来看，必须阻塞等待读取或写入完成是相当浪费的。毕竟，你可以做很多其他事情（比如从*另一个* socket 读取数据）。在等待客户端 1 的数据时，你完全可以处理客户端 2 的请求。

非阻塞 I/O 指的是能够在不阻塞当前线程的情况下进行 `read` 或 `write` 等系统调用，这样你就可以在等待的同时做其他工作。不同操作系统提供的异步 API 允许你发起 I/O 请求，但告诉操作系统你打算稍后再来获取结果，从而使你能够在同一线程上继续做其他工作。

让我们快速看看 macOS 上这个 API 是什么样的。macOS 基于 BSD，使用 `kqueue` API 来注册和轮询事件。它暴露的 API 工作方式如下（别担心，我们很快就会讲到 Rust）：

```c
// ...code to set up socketfd, create a TCP connection, etc

// (error handling etc elided in the following example)

// set O_NONBLOCK on the socket so that calls to read() do not block
int flags = fcntl(socketfd, F_GETFL, 0);
fcntl(socketfd, F_SETFL, flags | O_NONBLOCK);

// create a new queue for events:
int kqueuefd = kqueue();

// register a "readable" event with the queue:
struct kevent event;
EV_SET(&event, socketfd, EVFILT_READ, EV_ADD | EV_ONESHOT | EV_RECEIPT, 0, 0, (void *)1);
kevent(kqueuefd, &changelist, 0, NULL, 0, NULL);

// ... do other work on the thread

// now when we're done with everything we _can_ do, we can go back to to kqueue and say "block
// until one of the events we registered earlier comes available"
kevent(kqueuefd, NULL, 0, &event, 1, NULL);

// eventlist will now have all the events that are ready in it. in this case because we just
// have one, so we don't bother checking
char buf[1024];
read(socketfd, &buf, 1024);
printf("Received from socket: \n%s\n", (char *)&buf);
```

其他操作系统暴露了非常类似的 API，比如 Linux 上的 `epoll` 和 Windows 上的 IOCP。它们都遵循相同的主要模式：提供一种机制让我们在不实际等待的情况下告知操作系统我们关心哪些事件，然后提供一种方式让我们稍后回来检查之前请求操作系统为我们跟踪的事件。

> **注意：** 你可能会问，这一切看起来需要做很多工作，而操作系统似乎已经帮我们做了这些事。难道我们不能直接生成大量线程，让操作系统在线程阻塞时处理切换吗？
>
> 坦白说，确实可以，差不多是这样。很多 Web 服务器就是这样工作的。Apache 就是这样。至少到最近之前，地球上大多数 Java 应用都是这样工作的。你完全可以生成大量线程，每个线程处理一个请求。即使物理 CPU 核心数量非常少，操作系统调度器也能在一台性能强劲的机器上处理潜在的数千个线程。
>
> 然而，与用户空间的非阻塞 I/O 相比，操作系统线程的开销*非常*大。当你阻塞一个线程并将控制权交还给操作系统时，它必须将当前执行上下文（CPU 寄存器、程序计数器、栈指针、栈本身等）保存到内存中。它可能需要更新内存映射或页表，以将你线程的地址空间与即将调度的进程的地址空间隔离开来。当然还有调度器本身的开销：它必须选择下一个要运行的任务。最后，当切换*回*你的线程时，它还需要再做一遍上述所有操作。相比之下，用户空间的协程只是普通的用户空间函数，没有额外开销。
>
> 所以，就像操作系统线程让你将多个线程的工作分散到少数几个 CPU 核心上一样，非阻塞 I/O 让你将多个逻辑用户空间"任务"的工作分散到少数几个 CPU 线程上。

## Rust 中的异步 I/O

有了以上基础知识，让我们来看看在 Rust 中进行异步 I/O 是什么样的。大多数关于这个主题的文章从顶层开始讲起，即 `async`/`await` 语法和使用 Executor。相反，我想从底层开始，可以说是从第一性原理出发来构建整个系统。

### Rust 中的 Kqueue

我们已经看了如何在 C 中使用 `kqueue` 的代码片段，现在让我们在 Rust 中使用它。`rustix` 是一个第三方 crate，提供了 \*nix API 的绑定，我们将使用它（自己调用 C 并不特别困难，但我想专注于 API 的使用，而不是 Rust 中通过 FFI 调用 C 的细节，这有点超出范围）。

首先，我们需要一种方式来注册事件，然后稍后回来查询自上次检查以来是否有事件变得可用。为此，我们将创建一个名为 `Poller` 的结构体来封装 `kqueue` 文件描述符。

```rust
impl Poller {
    /// Creates a new poller with an underlying kqueue
    pub(crate) fn new() -> io::Result<Self> {
        let queue = kqueue::kqueue()?;

        Ok(Self { queue })
    }
// ... to be continued
```

虽然 kqueue 支持很多事件类型，但在我们的例子中，我们将重点关注 socket 事件和定时器。

首先，我们将创建一个结构体来表示我们关心的 socket 事件类型，名为 `SocketEvent`。

```rust
#[derive(Debug)]
pub(crate) struct SocketEvent {
    pub(crate) key: usize,
    pub(crate) readable: bool,
    pub(crate) writable: bool,
}
```

这是底层 C 库中 `kqueue::event` 结构体的逻辑表示（就是我们在第一个例子中用 `EV_SET` 宏创建的东西）。现在我们来编写一个将这种事件注册到 `Poller` 的方法：

```rust
// pub struct Poller {
    /// Registers interest in events descripted by `Event` in the given file descriptor referrred to
    /// by `file`.
    pub(crate) fn register_socket(
        &self,
        socket: BorrowedFd<'_>,
        event: SocketEvent,
    ) -> io::Result<()> {
        let read_flags = if event.readable {
            kqueue::EventFlags::ADD
        } else {
            kqueue::EventFlags::DELETE
        };

        let write_flags = if event.writable {
            kqueue::EventFlags::ADD
        } else {
            kqueue::EventFlags::DELETE
        };

        // Because all of our events are ONESHOT we don't need to provide a de-registration API.
        let common_file_flags = kqueue::EventFlags::RECEIPT | kqueue::EventFlags::ONESHOT;

        let changelist = [
            kqueue::Event::new(
                kqueue::EventFilter::Read(socket.as_raw_fd()),
                common_file_flags | read_flags,
                event.key as _,
            ),
            kqueue::Event::new(
                kqueue::EventFilter::Write(socket.as_raw_fd()),
                common_file_flags | write_flags,
                event.key as _,
            ),
        ];

        // Create our buffer on the stack that kqueue will use to write responses into for each
        // event that we pass in our changelist
        unsafe {
            register_events(&self.queue, &changelist, None)?;
        };

        Ok(())
    }
// ... to be continued
```

这里，我们根据 `SocketEvent` 中的 `readable` 和 `writable` 属性计算要设置的标志，并用它来构建传递给 `kevent` 函数的变更列表。注册事件的调用方可以使用 `key` 来标识事件——当我们稍后轮询时，就能通过这个 key 识别变得可用的事件。最后，我们调用 `register_events`，这只是 `kevent` 函数的一个薄封装，允许我们在栈上而不是堆上传递变更列表，作为一种优化（这样做只是因为 `rustix` 要求我们传入 `&mut Vec<T>` 作为变更列表，而我不想进行堆分配，所以我做了一些 unsafe 操作来创建一个 `rustix` 认为是 Vec 但实际上在栈上的东西。你可以在 [Github](https://github.com/michaelhelvey/lilfuture) 上查看完整代码。

注册定时器的代码几乎完全相同，只是我们注册的是 `Timer` 过滤器而不是 `Read` 或 `Write` 过滤器。

搞定这些后，我们最后还需要一种方式来回头检查之前注册的事件。我们可以通过简单地调用 `kevent` 来实现：

```rust
/// Blocks until at least one of the previously registered events becomes available.  Places
/// found events into the `events` struct which can then be iterated over using `events.iter()`.
pub(crate) fn wait(&self, events: &mut Events) -> io::Result<()> {
    unsafe { kqueue::kevent(&self.queue, &[], &mut events.eventlist, None)? };

    Ok(())
}
```

这里的 `&mut Events` 是对我们 Poller 模块中名为 `Events` 的结构体的引用，它提供了一个接口，用于将从 kqueue 获取到的 `kqueue::event` 结构体映射成我们更简洁友好的 `SocketEvent` 或 `TimerEvent` 结构体，这样 `Poller` 的使用者就不必自己解析标志和过滤器了。

### 事件循环与状态机

完成以上所有工作后，我们距离一个事件循环已经不远了。让我们来看一个 `Poller` 结构体的实际使用示例：

```rust
// Create a poller
let poller = Poller::new().unwrap();

// Create a new blocking Tcp listener on a un-allocated port:
let addr = "127.0.0.1:3456";
let listener = TcpListener::bind(addr).unwrap();
listener.set_nonblocking(true).unwrap();

// Register that we want to know when that listener is readable:
poller
    .register_socket(listener.as_fd(), SocketEvent::readable(1234))
    .unwrap();

let mut events = Events::new();

// connect to the listener from another thread to trigger an event:
std::thread::scope(|s| {
    s.spawn(|| {
        let _ = TcpStream::connect(addr).unwrap();
    });
});

// ######### This is where we could do any other work if we had any ###########

// Block until we get an event:
poller.wait(&mut events).unwrap();

// Assert that the event that we found was the event that we registered for earlier.  This
// should work because we only registered a single event.
let found_events: Vec<Event> = events.iter().collect();
assert_eq!(found_events.len(), 1);

let Some(Event::Socket(event)) = found_events.first() else {
    panic!(
        "Expected to receive Some(SocketEvent) as first event, but got {:?}",
        found_events.first()
    );
};

assert_eq!(event.key, 1234);
assert!(event.readable);
assert!(!event.writable);
```

我们在 Rust 中实现了非阻塞 I/O！但还不够令人印象深刻，因为我们还没有一种好的方式来协调在等待事件之前应该做什么。代码中只有一条注释说我们*可以*在那个时刻做更多工作，但我们实际上如何确定该做什么呢？

我们需要一种方式来建模增量完成的工作，还需要一种方式在等待更多事件之前循环处理队列中的所有工作。

#### 题外话：用 JavaScript 构建事件循环

正如那句经常被误引的格言所说："如果你不能简单地解释某件事，说明你还没有真正理解它。"我认为用一种更高级的语言来写出我们要构建的基本逻辑会很有帮助。我们可以用大约 100 行 JavaScript 代码构建一个完整的非阻塞事件循环。（不是*使用* JavaScript 内建的事件循环，而是编写我们自己的事件循环。）这个示例将包含我们即将在 Rust 中构建的系统的所有实际组件，因此在后面深入 Rust 实现细节时，它会是一个很好的参考。

让我们先做一些准备工作。对于我们的模拟器，我们需要创建一个模拟文件系统。我们用一个数组和一个函数来实现，该函数要么返回文件内容，要么返回一个 "would_block" 错误——就像真实操作系统中非阻塞 socket 的 `read` 系统调用那样。

```js
const files = {
    1: { fd: 1, contents: "contents of file 1" },
    2: { fd: 2, contents: "contents of file 2" },
}

function readFile(fd) {
    const isReady = Math.random() >= 0.5

    if (isReady) {
        return files[fd].contents
    }

    return "would_block"
}
```

因为这是 JavaScript，我们需要一种方式来强制主线程阻塞。由于使用的是 Node.js，我不得不作弊写一个自旋循环。显然这是很糟糕的 JavaScript 代码，但我们是在模拟别的东西。

```js
function blockFor(seconds) {
    const now = new Date().getTime()
    const deadline = seconds * 1000 + now
    while (new Date().getTime() < deadline) {}
}
```

搞定这些后，我们可以开始编写事件系统了。我们有两个顶层数组，一个用来保存我们关心的事件，另一个用来保存任务（我们马上就会定义任务，它只是一个我们可以调用以推进某项工作进度的对象）。

然后我们有两个函数，就像我们的 Rust `Poller` 一样——一个用于注册对事件的兴趣，另一个用于等待事件就绪。但在等待事件时，我们多做了一件事：存储对该事件感兴趣的任务的引用，并通过将其推入 `tasks` 数组来"调度"它：

```js
const events = []
const tasks = []

function registerInterest(event, task) {
    events.push({ event, task })
}

function waitForEvents() {
    if (events.length === 0) {
        return
    }
    console.log("waiting for events for %s seconds", 1)
    blockFor(1)

    let entry = events.pop()
    while (entry) {
        tasks.push(entry.task)
        entry = events.pop()
    }
}
```

现在我们有了一个迷你文件系统和一种调度工作并注册事件兴趣的方式，让我们编写一个名为 `Task` 的类，它有一个 `poll()` 函数，我们可以用它来说"尝试在你应该做的事情上推进一些进度"。我们还需要跟踪任务的状态，这样我们才知道应该在*什么*上推进进度。这是一种非常专用的任务，只能读取文件并打印其内容，但我们将在后面用 Rust 构建时再编写更通用的任务抽象。（提前剧透一下，这个类相当于 Rust 中 `Task` 和 `Future` 的组合。）

```js
class Task {
    constructor(fd) {
        this.fileDescriptor = fd
        this.state = { type: "init" }
    }

    poll() {
        // Loop until we return either ready or pending:
        for (;;) {
            switch (this.state.type) {
                case "init": {
                    console.log({ task: this.fileDescriptor, state: "init" })

                    // Ask to be notified when something has happened to our file:
                    registerInterest({ type: "ReadFile", fileDescriptor: this.fileDescriptor }, this)
                    this.state = { type: "waiting_for_file", fileDescriptor: this.fileDescriptor }

                    return "pending"
                }
                case "waiting_for_file": {
                    console.log({ task: this.fileDescriptor, state: "waiting_for_file" })

                    // Check in on the actual state of our file:
                    const fileContents = readFile(this.state.fileDescriptor)

                    // If it would still block, we just say "too bad, wake me up next time", and go back to
                    // sleep by retunring "pending"
                    if (fileContents === "would_block") {
                        registerInterest({ type: "ReadFile", fileDescriptor: this.fileDescriptor }, this)
                        return "pending"
                    }

                    // Otherwise, we successfully got some bytes out of our file, so we're done
                    this.state = { type: "done", fileContents }
                    break
                }
                case "done": {
                    // Here, we don't register interest in anything, so the event system will never schedule
                    // us again after this.
                    console.log({ task: this.fileDescriptor, state: "done" })
                    console.log(
                        "Task %d read file contents: %s",
                        this.fileDescriptor,
                        this.state.fileContents,
                    )
                    return "ready"
                }
            }
        }
    }
}
```

现在我们有了：1) 一个事件系统，当任务感兴趣的事件就绪时，通过将任务推入队列来调度它们；2) 一个跟踪自身内部状态并暴露 `poll()` 方法的任务，我们可以用它来推进任务所代表的工作进度。

现在我们只需要在循环中轮询所有任务，当没有任务时，阻塞等待事件系统返回至少一个事件（这意味着有更多工作被调度了）。

```js
// Push a couple of tasks up front so our event loop has something to do:
tasks.push(new Task(1))
tasks.push(new Task(2))

for (;;) {
    console.log("event loop tick")
    let currentTask = tasks.shift()
    while (currentTask) {
        currentTask.poll()
        currentTask = tasks.shift()
    }

    // We're all out of tasks, so at this point it's safe to block and yield control back to the OS.
    // There is literally nothing else for this thread to do at this moment in time.
    waitForEvents()

    // If we waited for events and nothing got scheduled, then the whole program has nothing
    // to do, so we should just exit the whole program.
    if (tasks.length === 0) {
        break
    }
}
```

因为 `readFile` 有一定的随机性，每次运行不会得到完全相同的输出，但刚才在我的机器上运行的结果如下：

```plaintext
❯ time node event_loop.js
event loop tick
{ task: 1, state: 'init' }
{ task: 2, state: 'init' }
waiting for events for 1 seconds
event loop tick
{ task: 2, state: 'waiting_for_file' }
{ task: 2, state: 'done' }
Task 2 read file contents: contents of file 2
{ task: 1, state: 'waiting_for_file' }
waiting for events for 1 seconds
event loop tick
{ task: 1, state: 'waiting_for_file' }
waiting for events for 1 seconds
event loop tick
{ task: 1, state: 'waiting_for_file' }
{ task: 1, state: 'done' }
Task 1 read file contents: contents of file 1
node event_loop.js  2.96s user 0.02s system 97% cpu 3.043 total
```

在事件循环的第一个 tick 中，两个任务都进行了初始化并注册了对各自文件描述符的兴趣。然后运行时等待了 1 秒，之后事件系统调度两个任务重新被轮询。任务 #2 的下一次文件读取没有阻塞，因此它立即打印了文件内容并退出。任务 #1 就没那么幸运了，需要再被轮询 2 次才能获取到想要的输出并退出。

（为什么即使事件系统说不会阻塞，`readFile` 有时仍然返回 `would_block`？不幸的是，这也是为了模拟现实世界：`kqueue` 认为可以读取的东西不一定*真的*可以读取，所以任务需要能够处理虚假唤醒。此外，在现实世界中，你不会总是像这样进行一次性的读写操作，你可能会想将文件的 N 个字节读入缓冲区，处理缓冲区，然后再循环读取文件的下 N 个字节，直到 `read` 返回 0 字节时才最终返回。我们模拟器中 `readFile` 的随机性同时代表了这两种情况。）

分析这个系统的耗时，我们可以看到：

1. 文件描述符 2 的读取花费了 1 秒。
2. 文件描述符 1 的读取花费了 3 秒。

如果按顺序处理，系统总处理时间将是 4 秒，但正如上面 `time` 命令的输出所示，实际处理时间是 3 秒，就好像两个过程是并行进行的一样。这就是并发！

你可以在[这里](https://gist.github.com/michaelhelvey/68a8de59c2fa5e702d36d0759b620419)获取上面的完整代码。

如果以上内容你都能理解，那么你已经掌握了关于非阻塞 I/O 的几乎所有必要知识，足以理解我们在 Rust 中要构建的东西。不同语言有不同的语法来编译成类似我们 `Task` 类的东西，有些语言在幕后运行事件循环（JavaScript），而另一些语言让你自己运行（Rust），但基本原理都与上面一样。

我们现在要做的就是在 Rust 中实现上面的逻辑，这样我们就拥有了一个异步运行时。

> **注意：** 附带说明：你可能会想，"那从任务中返回值怎么办？"在 Rust 中我们可以这样做：`let some_value = some_future().await;`。这就是 poll 函数中 "pending" 和 "ready" 返回值的用途，只是在这个例子中我们没有用它们做任何事情。
>
> 在现实世界中，像这样的任务可能*包含*另一个状态机，它可以反过来对其进行轮询。因此，它不是询问操作系统"这个文件准备好读取了吗"，而是可能询问它的子状态机"*你*准备好读取了吗"。所以实际上，事件循环中的大多数任务都是状态机套状态机的俄罗斯套娃的最外层。我们在用 Rust 构建时会更详细地看到这一点。

### 用 Rust 构建事件循环

在构建我们的异步运行时时，上面有许多不同的组成部分可以作为起点。我们需要讨论的 3 个主要组件是：1) Task（包括 `Waker`——事件系统用来调度任务进行轮询的句柄），2) Reactor 或某种任务与我们之前编写的 `Poller` 之间的集成，最后是 Executor，这可能是最简单的组件，因为它只需要拥有一个任务队列并在循环中轮询它们。

## Task

我将从 Task 开始，因为我们讨论的其他所有内容都需要与它们交互。一个 Task 实际上需要能够做两件事：

1. 实现 `Waker` 接口，这样我们就可以将指向它的句柄沿着 Future 的俄罗斯套娃层层传递下去，当某个 Future 需要向事件系统注册自己时，它可以给事件系统一个指向拥有它的 Task 的指针，这样我们就知道事件到来时应该唤醒什么。
2. 持有俄罗斯套娃的最外层，这样当 Executor 说"尝试推进一些进度"时，我们知道该轮询什么。

让我们从定义 `Task` 开始：

```rust
/// Logical piece of work that can be scheduled on a single-threaded executor.
pub struct Task<'a> {
    /// A pointer to the executor's queue of tasks.  A `Task` can push itself onto this queue when
    /// it is woken up in order to schedule itself to be polled.
    executor_queue: ConcurrentQueue<Arc<Task<'a>>>,
    /// A pointer to the top-level future that this `Task` must poll in order to make progress.
    task_future: RefCell<TaskFuture<'a>>,
}
```

在这个定义中，`executor_queue` 只是一个工作队列，我们可以将自己推入其中以向 Executor 调度自己。`ConcurrentQueue` 是 `Arc::RwLock<VecDeque>` 的一个薄封装。`task_future` 是我们需要能够轮询的顶层 Future 的句柄。以下是它的定义：

```rust
/// Wraps a top-level task future to 1) `Pin` it so that it can be polled across multiple
/// iterations of the executor's event loop and 2) track the last poll() response so that we can
/// protect the underlying future from spurious Task wakeups by the executor.
struct TaskFuture<'a> {
    future: Pin<Box<dyn Future<Output = ()> + 'a>>,
    poll: Poll<()>,
}

impl<'a> TaskFuture<'a> {
    fn new<F>(future: F) -> Self
    where
        F: Future<Output = ()> + 'a,
    {
        Self {
            future: Box::pin(future),
            poll: Poll::Pending,
        }
    }

    fn poll(&mut self, cx: &mut Context<'_>) {
        // While `impl Future`s are NOT allowed to be polled after they return `Poll::Ready`, our
        // `Task` _is_ allowed to be woken up spuriously after completion (the scheduling of Tasks
        // is an implementation detail of the executor, which is free to schedule any task whenever
        // it wants), so we need to check the previous Poll result of the underlying future before
        // calling it.
        if self.poll.is_pending() {
            self.poll = self.future.as_mut().poll(cx);
        }
    }
}
```

正如注释中提到的，创建这种特殊的顶层 Future 指针的主要目的是处理来自 Executor 的虚假唤醒（因为真正的 `impl Future` 在返回 `Poll::Ready` 之后不允许再被轮询，但我们需要 Executor 能够在任务完成后仍然轮询它们），同时也使顶层 Future 变为 `Unpin` 以避免后续的一些麻烦。如果你对这些麻烦是什么感兴趣，我推荐 [fasterthanlime 的博客文章 "Pin and Suffering"](https://fasterthanli.me/articles/pin-and-suffering)，它对 Pin（以及 Pin 在 Future 方面的意义）的解释比我在这里能做到的要好得多。将每个顶层 Future 包装在 `Pin<Box>` 中的缺点是我们无法再将任务存储在栈上，但好处是代码更简洁，需要更少的 `unsafe` 块。

回到我们的 `Task` 结构体定义，我们实际上只需要 3 个函数：`poll`——Executor 在事件循环的每个 tick 中调用的方法（如果任务被调度了的话）；`spawn`——一个构造函数，用于创建新任务并将其推入 Executor 的工作队列；最后是 `schedule`——将从事件系统中被调用。

以下是这 3 个函数的定义：

```rust
impl<'a> Task<'a> {
    /// Polls the underlying top-level future to make progress on the task's work.
    pub(crate) fn poll(self: Arc<Self>) {
        let self_ptr = Arc::into_raw(self.clone()).cast::<()>();
        let waker = unsafe { Waker::from_raw(RawWaker::new(self_ptr, create_arc_task_vtable())) };
        let mut context = Context::from_waker(&waker);

        self.task_future.borrow_mut().poll(&mut context);
    }

    /// Creates a new task and places it onto the executor's event loop by pushing onto the passed
    /// `executor_queue`.
    pub(crate) fn spawn<F>(future: F, executor_queue: &ConcurrentQueue<Arc<Task<'a>>>)
    where
        F: Future<Output = ()> + 'a,
    {
        // Safety(clippy::arc_with_non_send_sync): it is safe for `Task` to not be Send + Sync,
        // because it will only ever be mutated (polled) from a single thread (the thread the executor
        // is on).  It still needs to be wrapped in an `Arc`, however, for following reasons:
        //
        // This task implements `Waker` by means of the RawWakerVTable struct formed in the
        // `schedule` function.  `Waker` is Send + Sync, meaning that the following operations can
        // be called from multiple threads: `clone()` (in `schedule()`) above, and `wake_by_ref()`,
        // which maps via the VTable to `schedule`.  So even though multiple threads can never poll
        // a Task at the same time, or schedule a task at the same time (because `ConcurrentQueue`
        // protects its operations with a `RwLock`), multiple threads _can_ increment the reference
        // count on this smart pointer, and it therefore must be an Arc.
        #[allow(clippy::arc_with_non_send_sync)]
        let task = Arc::new(Task {
            task_future: RefCell::new(TaskFuture::new(future)),
            executor_queue: executor_queue.clone(),
        });

        executor_queue.push(task);
    }

    /// Schedules the task onto the executor queue so that it will be polled on the next tick of the
    /// executor's event loop.
    fn schedule(self: &Arc<Self>) {
        self.executor_queue.push(self.clone());
    }
}
```

### 题外话：Waker 与多线程

你会注意到，我们在将每个 Task 推入 Executor 队列之前都将其包装在 `Arc` 中，而且我们有大量关于使 `Waker` 满足 Send + Sync 的注释。这里有两个问题：

1. 在单线程运行时中，为什么我们的任务需要原子引用计数？
2. `Waker` 的 `Send + Sync` 特性与我们有什么关系，毕竟我们写的是 Task，不是 Waker？

#### 多线程任务调度

首先，虽然我们正在编写单线程运行时（意味着每个任务都将在单一线程上*执行*），但这并不一定意味着所有任务都只会从单一线程上被*调度*。

一个很好的例子是对普通文件的 I/O 操作。虽然我们有一个很好的 API 可以通过 `kqueue` 获取文件的可读事件，但不幸的是，对于普通文件来说它并不像我们期望的那样工作。从 `kqueue` 手册页关于 `Vnodes` 部分的说明：

> 当文件指针不在文件末尾时返回。data 包含从当前位置到文件末尾的偏移量，可能为负数。

所以 kqueue 会在文件指针不在文件末尾时报告文件可读——*而不是*在文件的 `read()` 不会阻塞时：如果文件系统是 NFS，实际字节可能在你建筑物另一端的另一台计算机上怎么办？`read()` 可能会阻塞很长时间。由于 `kqueue` 和类似 API（如 `epoll`）的这些限制，大多数异步 I/O 库都有一个阻塞线程池来处理我们不得不"作弊"的这类操作。即使 glibc 实现的 `aio` 接口（号称是"用于异步 I/O 的系统调用"）在我的机器上也只是在底层管理一个线程池来模拟内核级异步 I/O。

因此，即使我们承诺只在一个线程上运行任务，我们也需要支持从多个线程*调度*任务。

#### Waker

什么是 `Waker`？在上面的 JavaScript 示例中，每当我们注册一个事件时，我们也注册了当事件发生时应该被唤醒的任务。这就是 `Waker` 的全部含义：一个*东西*，它有像 `wake()` 和 `wake_by_ref()` 这样的方法，用于调度一个 Future 被轮询。在我们的实现中，`Waker` 只是一种特殊的智能指针，当它被唤醒时会调用 Task 的 `schedule` 方法。

`Waker` 可以通过传递给每个 `Future` 的 `poll` 方法的 `Context` 结构体引用来访问：`fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output>`。`Context` 有一个名为 `waker()` 的方法，它返回应该用于唤醒正在被轮询的 Future 的 `Waker` 结构体。

当你听到"实现 `Waker` 接口"时，你可能会想 `Waker` 是一个我们可以实现的 trait。虽然一些第三方 crate 确实为 Waker 提供了 trait，比如 `futures` 中的 `ArcWaker` trait，但我们不想使用任何第三方依赖，所以我们需要自己创建它，使用一种叫做虚函数表（v-table）的东西。虚函数表就是一组指向实现给定接口的函数的指针集合。这是每种语言中动态分发的工作方式，但由于 Trait 的存在，Rust 在日常使用中大多向你隐藏了这些细节。尽管如此，请记住，每当你将诸如 `Box<dyn Trait>` 之类的东西传递给函数时，你传递的是一个堆分配的虚函数表。如果你曾经听到有人讨论 Rust 中泛型和单态化比动态分发和胖指针更便宜，那就是背后的原理。不过对于 `Waker`，我们需要自己通过 Rust 标准库在 `std::task` 模块中提供的 `RawWakerVTable` 来实现虚函数表。

总结一下我们的目标：我们需要创建一个 `std::task::Waker` 实例，其中包含指向虚函数表的指针，虚函数表中的函数要使得当一个 Future 调用 `waker.wake_by_ref()` 时，*实际上*被调用的是我们的 `Task::schedule` 函数。我们将要实现的是以下这几行代码：

```rust
/// Polls the underlying top-level future to make progress on the task's work.
pub(crate) fn poll(self: Arc<Self>) {
    let self_ptr = Arc::into_raw(self.clone()).cast::<()>();
    let waker = unsafe { Waker::from_raw(RawWaker::new(self_ptr, create_arc_task_vtable())) };
    let mut context = Context::from_waker(&waker);

    self.task_future.borrow_mut().poll(&mut context);
}
```

`create_arc_task_vtable` 函数返回以下标准库定义的结构体：

```rust
pub struct RawWakerVTable {
    clone: unsafe fn(*const ()) -> RawWaker,
    wake: unsafe fn(*const ()),
    wake_by_ref: unsafe fn(*const ()),
    drop: unsafe fn(*const ()),
}
```

你会注意到，它基本上期望我们的定义表现得像一个智能指针，这正是 `Waker` 的本质。它是一个智能指针，维护着对其指向的对象的引用计数，这样我们就可以廉价地克隆 Waker 而无需克隆它指向的整个底层 `Task`（我们稍后在开始将 Waker 传递给事件系统时会看到这一点）。所以我们首先需要做的是将我们拥有的 `Arc` 转换成虚函数表期望的原始 `*const ()`（Rust 版本的 `void *`）。这就是 `Arc::into_raw()` 所做的。

接下来我们需要从 `RawWaker` 实例创建一个 `Waker`，它只需要一个原始指针（虚函数表函数将用它来调用）和虚函数表本身。这就是 `Waker::from_raw(RawWaker::new(self_ptr, create_arc_task_vtable()))` 所做的。

现在让我们实现这些函数。首先我们需要实现 `clone`。你可能会想，`Arc` 已经有一个 `clone` 方法了，这应该不太难吧？但是 `Arc` 还有另一个特殊行为，即它的 `Drop` 实现（在超出作用域时被调用）会*递减*被 `clone` 递增的引用计数。

所以虽然我们可能会想这样写：

```rust
unsafe fn clone_arc_task_raw(data: *const ()) -> RawWaker {
    let _arc = Arc::from_raw(data.cast::<Task>())).clone();
    RawWaker::new(data, create_arc_task_vtable())
}
```

但这什么也没做到，因为一旦 `_arc` 超出作用域，`clone` 递增的引用计数就会被递减回来。幸好我们可以使用一个叫做 `ManuallyDrop` 的内建工具来告诉 Rust 编译器永远不要自动调用 `Drop`。任何包装在 `ManuallyDrop` 中的类型都不会被自动 drop：你是在告诉编译器你会手动处理调用 drop 实现（我们将在后面的 drop 函数中这样做）。

搞定这个后，我们虚函数表的 `clone` 函数的最终版本如下：

```rust
unsafe fn clone_arc_task_raw(data: *const ()) -> RawWaker {
    // Create an arc, then increase the underlying refcount by calling `clone`, but wrap in
    // `ManuallyDrop` so that Arc::drop isn't called with these `_arc` and `_arc_clone` variables
    // goes out of scope at the end of the function.
    let _arc = mem::ManuallyDrop::new(Arc::from_raw(data.cast::<Task>()));
    let _arc_clone: mem::ManuallyDrop<_> = _arc.clone();
    RawWaker::new(data, create_arc_task_vtable())
}
```

现在我们可以编写对应的函数，在这里我们兑现向编译器做出的手动处理 `drop` 调用的承诺：

```rust
unsafe fn drop_arc_task_raw(data: *const ()) {
    drop(Arc::from_raw(data.cast::<Task>()));
}
```

这处理了 `Waker` 的智能指针功能，现在我们只需要实现 `wake` 和 `wake_by_ref`。两者都只需要调用 `Task::schedule`，唯一的区别是 `wake` 接受一个拥有所有权的 `self` 参数，所以这些函数的语义是："如果你调用 `wake()`，你就是在*消费*这个 Waker（意味着我们期望智能指针的引用计数被递减），但如果你调用 `wake_by_ref()`，你拥有的是 `Waker` 的*共享引用*，所以总引用计数不应该改变。"我们可以再次使用 `ManuallyDrop` 来强制执行这些语义：

```rust
unsafe fn wake_arc_task_raw(data: *const ()) {
    let arc = Arc::from_raw(data.cast::<Task>());
    // We don't have any special difference between wake_by_ref() and wake() in our task because
    // we're using Arc, so we just call the same function both times.
    Task::schedule(&arc);

    // This function is called when you use the `wake(self)` function, so the expectation is that
    // you have consumed the Waker by calling this function.  Therefore we _want_ `Drop` to be
    // called on this Arc in order to decrement the ref-count after this function is called.
}

unsafe fn wake_arc_task_by_ref_raw(data: *const ()) {
    // This function is basically identical to `wake_arc_task_raw` but it means that you called
    // `wake_by_ref(&waker)`, which means that you _aren't_ consuming the `Waker`, which means we
    // should _not_ decrement the underlying Arc refcount when you call this function.  So we do the
    // same as above, but we wrap the Arc in a ManuallyDrop.
    let arc = mem::ManuallyDrop::new(Arc::from_raw(data.cast::<Task>()));
    Task::schedule(&arc);
}
```

除了一个使用了 `ManuallyDrop` 而另一个没有之外，它们完全相同，这是为了根据函数的语义来设置引用计数。

完成所有这些后，我们只需要返回指向这 4 个函数的指针来创建一个 `&'static RawWakerVtable`：

```rust
fn create_arc_task_vtable() -> &'static RawWakerVTable {
    &RawWakerVTable::new(
        clone_arc_task_raw,
        wake_arc_task_raw,
        wake_arc_task_by_ref_raw,
        drop_arc_task_raw,
    )
}
```

现在我们可以从 Task 创建 Waker 了！它的用处很快就会变得清晰。

#### 题外话中的题外话：原始指针与地址敏感状态

我们到底是如何从原始指针创建 `Arc` 的？这一切与 Pin 有什么关系？如果你读了[上面提到的](https://fasterthanli.me/articles/pin-and-suffering) "Pin and Suffering" 文章（我强烈推荐），其中接近结尾处有一个例子展示了如果你交换两个 `!Unpin` Future 然后轮询它们会发生什么。现在你知道了 Waker 的工作原理，我们可以看看那个例子中底层到底发生了什么。

`Arc::from_raw` 接受一个 `*const ()`，它本质上只是一个包含地址的 `usize`。我们姑且称其为 `0x1234`，忽略现实世界中对齐等约束。编译器知道 `Arc` 的精确大小。假设 `Arc` 的定义大致如下：

```rust
struct Arc<T> {
    ref_count: AtomicUsize,
    data: *const T
}
```

我们再假设 `ref_count` 占 4 个字节。这意味着如果我们有 `data` 的地址，只需减去 4 就能得到 `Arc` 的起始位置（同样天真地忽略了对齐问题）。所以（在 unsafe 的情况下），给定一个值为 `0x1234` 的原始指针，我们可以很容易地回溯到位于 `0x1230` 的原始 `Arc`。

然而，这也清楚地展示了原始指针的危险：如果指针指向的东西*移动了*会怎样？那么你从 `0x1234` 减去 4 个字节得到的是……某块随机的堆内存。可能是指向某个其他结构体中间位置的指针。可能什么都没有。谁知道呢。几乎可以肯定不是一个有效的 `Arc`。即使你幸运地得到了一个 `Arc`，那也不会是*你的* Arc，而是来自其他某个任务的 Arc。

确保东西不会这样移动正是 Rust `Pin` API 的意义所在。大多数时候你不需要它，因为你的结构体不处于这样的"地址敏感状态"。但当它们处于这种状态时，比如当你分发对原始指针的引用时，你可以使用 `Pin` 来强制保证指针指向的东西不能被移动。为了简单起见，我在运行时中基本上回避了围绕 Pin 的设计，但在现实世界中它很重要，尤其是当你不将任务的 Future 包装在 `Pin<Box>` 中的时候，这也是 `Future` trait 的 `poll` 方法接受 `Pin<&mut Self>` 而不只是 `&mut self` 的原因。

## Reactor：关联 Waker 和事件

现在我们知道了如何创建 Waker，我们可以在某处使用它们了。我们已经有了 `Poller` 接口，但我们还不知道当事件就绪时应该唤醒哪个 `Task`。我们将使用一个名为 `Reactor` 的新结构体来编写这个功能，它将维护一个从事件到 Waker 的映射。当然，我们可以将这个功能直接构建到 `Poller` 中，但我认为当职责分离时更容易维护。

老样子，我们先从 `Reactor` 的定义开始：

```rust
/// Represents a struct that maps events to wakers.  Futures can get a reactor in order to register
/// their waker with some event that they care about.
pub(crate) struct Reactor {
    /// Binding to OS async I/O implementation
    poller: Poller,

    /// Storage for events when polling the `Poller`.  Has to be wrapped in a Mutex because we need
    /// Reactor to be a static singleton, and so Rust expects it to be Sync.  In practice, because
    /// this is a single threaded runtime, this lock could never be competed for.
    events: Events,

    /// Maps from event keys to wakers to wake up when we get an event of that key
    waker_map: HashMap<usize, Waker>,

    /// The current event key to use for new events
    current_key: usize,
}

thread_local! {
    /// Thread-local Reactor. This type is not Sync: it's not safe to share between threads.  That's ok
    /// because when a Waker (which can be shared between threads) schedules work, that's all it
    /// ever does: schedules the work.  Because we have a single-threaded runtime, we can guarantee
    /// that all futures in our system will only ever be polled from a single thread, and it's the
    /// act of _polling_ (not scheduling) a future which uses the Reactor.  Therefore we can
    /// conclude that this type will never be accessed from anything other than the main futures
    /// thread, and this is safe.
    pub static REACTOR: RefCell<Reactor> = RefCell::new(Reactor {
        poller: Poller::new().expect("could not initialize OS async i/o context"),
        events: Events::new(),
        waker_map: HashMap::new(),
        current_key: 0
    });
}
```

这里最值得关注的是 `thread_local!` 和相关的注释。当一个 Future 想要向事件系统注册自己时，它需要一种方式来获取 Reactor 所拥有的映射的引用。我们还需要确保每个事件都有一个唯一的 key 来向 `Poller` 注册。满足这两个约束最简单的方式是将 Reactor 设为线程局部单例。它是线程局部的，意味着一个给定的实例将局限于单一线程，因此使用 `RefCell` 而不是 `RwLock` 是安全的，而且由于 Reactor 反正只会从单一线程使用，我们永远只会有一个实例。

现在 Reactor 只需要几个函数来向它拥有的 `Poller` 注册和取消注册事件，最后还有一个方法用于阻塞等待直到其映射中的某个任务有关联事件变为活跃状态：

```rust
impl Reactor {
    /// Registers a socket file descriptor with the reactor to wake up the passed `Waker` when an event of
    /// type `Event` becomes availble on the socket.
    pub(crate) fn register_socket(
        &mut self,
        waker: Waker,
        socket: BorrowedFd<'_>,
        event: SocketEvent,
    ) -> io::Result<()> {
        let key = event.key;
        self.poller.register_socket(socket, event)?;
        self.waker_map.insert(key, waker);

        Ok(())
    }

    /// Registers a timer with the reactor to wake up the passed `Waker` when the amount of time
    /// specified by the `TimerEvent` elapses.
    pub(crate) fn register_timer(&mut self, waker: Waker, event: TimerEvent) -> io::Result<()> {
        let key = event.key;
        self.poller.register_timer(event)?;
        self.waker_map.insert(key, waker);

        Ok(())
    }

    /// Deletes interest in a particular event key.  Once all event keys are de-registered,
    /// Reactor::block_until_events becomes a no-op until more events are registered.
    pub(crate) fn deregister_waker(&mut self, key: usize) {
        self.waker_map.remove(&key);
    }

    /// Block until we receive at least one event that we care about, and call `waker.wake_by_ref()`
    /// on the corresponding `Waker` in our map from event IDs to wakers.  If our map from event IDs
    /// to `Waker`s is empty, this function returns immediately, since even if we had events to get
    /// at the OS level, we would have no tasks to schedule when we got them, so calling this
    /// function without having registered any `Wakers` with it (e.g. through having polled at least
    /// one future that uses this `Reactor` to schedule work), is a no-op.
    pub(crate) fn block_until_events(&mut self) -> io::Result<()> {
        if self.waker_map.is_empty() {
            // if our waker map is empty, then we don't have anything to notify, so there's no point
            // asking the poller to wait forever for no events.
            return Ok(());
        }

        self.events.clear();
        self.poller.wait(&mut self.events)?;

        for event in self.events.iter() {
            if let Some(waker) = self.waker_map.get(&event.key()) {
                waker.wake_by_ref();
            }
        }

        Ok(())
    }

    /// Returns the next event key in a sequence.  This is useful because any given future needs to
    /// get a unique event key for itself, but it doesn't know what other event keys have already
    /// been used, so it can get one from the global Reactor.
    pub(crate) fn next_key(&mut self) -> usize {
        let x = self.current_key;
        self.current_key += 1;

        x
    }
}
```

## Executor：最后一块拼图

我们现在有了 Task 抽象，它代表一个可以执行的顶层工作单元。我们也有了 Reactor，可以用来注册一种指向 Task 的特殊智能指针（称为 `Waker`），并将这些 `Waker` 与其关联的 I/O 事件关联起来。所以，上面 JavaScript 示例中我们需要实现的最后一部分就是底部那个 for 循环——它实际上轮询任务通过 `schedule` 函数推入的工作队列。

这可以说是整个运行时中最简单的部分。（至少对于我们的运行时来说是这样。请注意，一般而言"如何最高效地调度任务"这个问题可能变得很复杂，所以像 `tokio` 的 Executor 就要复杂得多。）对于我们的用例，我们只需要一个 `ConcurrentQueue` 来存储任务，然后一个函数来循环处理任务，当我们完全没有工作可做时阻塞在事件系统上：

```rust
/// Executor for our `Task`s that maintains a work queue of top-level `Tasks` and polls whichever
/// ones are scheduled, in response to OS events from our Reactor.  Note that tasks are responsible
/// for scheduling themselves when their `Waker` is woken up by the Reactor during
/// `block_until_events`.
pub struct Executor<'a> {
    queue: ConcurrentQueue<Arc<Task<'a>>>,
}

impl<'a> Executor<'a> {
    /// Creates a new `Runtime` that can execute `Task` instances.
    pub fn new() -> Self {
        Self {
            queue: ConcurrentQueue::new(),
        }
    }

    /// Spawns a new top-level `Task` by pushing it onto our queue of work that will be polled on
    /// the next tick of the event loop
    pub fn spawn<F>(&self, future: F)
    where
        F: Future<Output = ()> + 'a,
    {
        Task::spawn(future, &self.queue)
    }

    /// Blocks the thread until all scheduled work has been run to completion: i.e. every `Task` we
    /// know about has returned Poll::Ready
    pub fn block_until_completion(&self) {
        loop {
            // Make progress on everything that we can:
            while let Some(task) = self.queue.pop() {
                task.poll();
            }

            // Then block until we have at least one event that we care about:
            reactor::REACTOR.with_borrow_mut(|r| r.block_until_events().unwrap());

            // Finally, if blocking for events didn't result in any work being pushed onto our
            // queue, then we are done:
            if self.queue.empty() {
                break;
            }
        }
    }
}
```

## 实际运行效果

完成这些后，我们现在拥有了一个完整的异步运行时。但在我们实际编写程序之前，我想再次插入一些关于 `Future` trait 和 `async`/`await` 关键字的语法细节。

在我们简单的 JavaScript 示例中，我们有一个叫 `Task` 的类来维护状态机。如果你写过 Rust 异步代码，你可能从未写过任何看起来像那个类的东西，所以你可能会想这些状态机从哪里来。这实际上就是 `async/await` 语法的意义所在：它们帮你省去了构建状态机的工作。你当然可以安装一个底层的异步 I/O 库（比如 `mio`），自己写出状态机，不使用任何 `async` 或 `await` 就能完成今天能做的一切，但使用 `await` 这样的关键字来给代码一种线性的错觉会让你的代码简洁很多。为了说明这一点，让我们看一个简单的 `tokio` 程序：

```rust
use tokio::time::{sleep, Duration};

#[tokio::main]
async fn main() {
    sleep(Duration::from_secs(1)).await;
    sleep(Duration::from_secs(2)).await;
}
```

async 函数本质上只是一个普通的 Rust 函数，它返回一个 `impl Future`，即某个实现了 `Future` trait 接口的类型，而这个接口正是包含我们一直在引用的 `poll` 函数的地方。这个特定 async 函数返回的 Future 是一个状态机，很像我们 JavaScript 中的 `Task` 类，但由 Rust 编译器自动生成。

`tokio` 文档[有一个很好的示例展示了这会编译成什么](https://tokio.rs/tokio/tutorial/async#async-fn-as-a-future)。为了进一步说明，我们可以使用 Rust 编译器来生成这种语法所生成的 IR 的高层表示。在 Rust 编译器的 nightly 版本中编译为 HIR（高层中间表示），我们得到如下输出：

```rust
#[prelude_import]
use std::prelude::rust_2021::*;
#[macro_use]
extern crate std;
use ::{};
use tokio::time::sleep;
use tokio::time::Duration;

fn main() {
  let body =
    |mut _task_context: ResumeTy| {
      match #[lang = "into_future"](sleep(Duration::from_secs(1))) {
        mut __awaitee =>
          loop {
            match unsafe {
              #[lang = "poll"](#[lang = "new_unchecked"](&mut __awaitee),
              #[lang = "get_context"](_task_context))
            } {
              #[lang = "Ready"] {  0: result } => break result,
              #[lang = "Pending"] {} => { }
            }
            _task_context = (yield ());
          },
      };
      match #[lang = "into_future"](sleep(Duration::from_secs(2))) {
        mut __awaitee =>
          loop {
            match unsafe {
              #[lang = "poll"](#[lang = "new_unchecked"](&mut __awaitee),
              #[lang = "get_context"](_task_context))
            } {
              #[lang = "Ready"] {  0: result } => break result,
              #[lang = "Pending"] {} => { }
            }
            _task_context = (yield ());
          },
      };
    };

  #[allow(clippy::expect_used, clippy::diverging_sub_expression)]
  {
    return tokio::runtime::Builder::new_multi_thread().enable_all().build().expect("Failed building the Runtime").block_on(body);
  }
}
```

撇开 HIR 中晦涩的 `lang_items` 不谈，不难看出整体的状态机模式。

换句话说，`async`/`await` 关键字只是 Rust 语言提供给我们的工具，用于将看起来像简单函数的代码编译成 `impl Future`。

了解了这一点，我们可以通过自己构建一个简单的 Future 来测试我们的运行时。我们可以从一个 `Timer` 开始：

```rust
/// Future returned by [`sleep`](sleep).
pub struct TimerFuture {
    deadline: Instant,
    event_key: Option<usize>,
}

impl Future for TimerFuture {
    type Output = ();

    fn poll(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Self::Output> {
        if Instant::now() >= self.deadline {
            if let Some(key) = self.event_key {
                reactor::REACTOR.with_borrow_mut(|r| {
                    r.deregister_waker(key);
                });
            }

            Poll::Ready(())
        } else {
            // Register an event with the global reactor that says "wake me up when this timer
            // fires"
            reactor::REACTOR.with_borrow_mut(|r| {
                let duration_until_deadline = self.deadline - Instant::now();

                let key = self.event_key.unwrap_or_else(|| {
                    let key = r.next_key();
                    self.event_key = Some(key);
                    key
                });

                r.register_timer(
                    cx.waker().clone(),
                    TimerEvent::new(key, duration_until_deadline),
                )
                .expect("could not register timer with async i/o system");
            });

            Poll::Pending
        }
    }
}

/// Puts the current task to sleep for at least the specified `Duration`.  Note that waking up the
/// task after this duration has elapsed is done on a best effort basis: if some other task is
/// greedily blocking the thread then this future will not be polled again until after that other
/// task relinquishes its hold on the thread.
pub fn sleep(duration: Duration) -> TimerFuture {
    // Check if the duration is representable with an `Instant` and if not replace it with some
    // ridiculously long time
    match Instant::now().checked_add(duration) {
        Some(deadline) => TimerFuture {
            deadline,
            event_key: None,
        },
        // 30 years
        None => TimerFuture {
            deadline: Instant::now()
                .checked_add(Duration::from_secs(36400 + 365 + 30))
                .unwrap(),
            event_key: None,
        },
    }
}
```

我们有一个叫 `sleep` 的函数，它返回一个名为 `TimerFuture` 的结构体，该结构体向 `Reactor` 注册自己，说"请在以下定时器事件可用时唤醒我"。我们调用 `cx.waker().clone()` 将之前创建的特殊智能指针和虚函数表传递给 Reactor。然后在我们指定的持续时间过去后的下一个事件循环 tick 中，Reactor 在其 `block_until_events` 函数（由 Executor 调用）中会调用 `waker.wake_by_ref()`，后者会调用 `Task::schedule()`，后者会推入 Executor 持有的 `executor_queue`，Executor 随后会轮询它，轮询我们的顶层 Task，Task 又会轮询它通过 `task_future` 属性持有的这个 Future，这个 Future 发现 `Instant::now()` 已经超过了指定的截止时间，于是返回 `Poll::Ready`。我们的鲁布·戈德堡机械就这样完成了它的使命。

完成这些后，我们终于可以用 Rust 编写一个简单的程序了，使用 `async/await` 和所有其他特性，做的事情和我们之前的 JavaScript 程序差不多：并发运行一对 Future。

```rust
use std::time::{Duration, Instant};

fn main() {
    let runtime = lilfuture::executor::Executor::new();

    runtime.spawn(async {
        println!("starting timer 1");
        lilfuture::time::sleep(Duration::from_secs(1)).await;
        println!("timer 1 is done");
    });

    runtime.spawn(async {
        println!("starting timer 2");
        lilfuture::time::sleep(Duration::from_secs(1)).await;
        println!("timer 2 is done");
    });

    let now = Instant::now();
    runtime.block_until_completion();

    println!(
        "Runtime ran two timers for 1 second each, but total runtime was {}ms, meaning they ran 'concurrently'",
        now.elapsed().as_millis()
    )
}
```

运行这个程序，你会看到系统总耗时大约是 1 秒，即使我们运行了两个 1 秒的定时器。这就是并发！

## 总结

以上讲解的所有组件的完整代码都可以在 [lilfuture](https://github.com/michaelhelvey/lilfuture) 仓库中找到，还有很多额外的代码来支持一些更有趣的演示，比如构建在异步 TCP 流之上的回显服务器。

虽然我很确定我的小运行时可能在某些我还没有意识到的方面存在微妙的错误，虽然我已经使用异步系统多年，对绿色线程、协程等概念有相当好的理解，但在 Rust 中第一次构建一个异步运行时让我学到了很多以前从未需要深入了解的 Rust 知识。例如，以下是对我来说的几个亮点：

- Pin。我了解到，作为 Rust 用户需要了解的 Pin 知识与作为 Rust 库作者需要了解的 Pin 知识之间有相当大的差距。坦白说，我认为自己在这方面还有不少要学。
- 在 Rust Playground 中阅读 HIR。这是我以前没做过的。
- 使用原始指针实现虚函数表。这是我在 C 或 Zig 等语言中做过很多次的事情，但从未在 Rust 中做过。说实话，体验还是挺符合人体工程学的。
- 学习 `kqueue` API。我以前读过 `epoll` 和 `kqueue` 的文档，但从未直接用它们编程过。
- 更深入地阅读 `tokio` 源码，了解它如何与 `mio` 等底层库集成。同样还有 `smol-rs` 等替代运行时，我从中学到了很多（我的 `Poller` 和 `Reactor` 代码在很大程度上也是松散地基于它的）。总的来说，我认为经过这个项目，我成为了这些库更好的使用者。

最后，我认为理解某个东西确实有不同的层次，从零构建一个异步运行时让我对异步编程有了更好的直觉——无论我以为自己从其他语言中已经了解了多少。如果你想要提升 Rust 异步编程的技能，我绝对推荐这个项目。让一个真正能工作的东西跑起来是完全可行的，而且非常有成就感。

### 参考资料

以下是我在这些年来或在这个项目期间阅读过的博客文章、项目和文档的集合，它们影响了我对 Rust 异步编程的思考方式，排列无特定顺序：

**文章**：

- <https://blaz.is/blog/post/future-send-was-unavoidable/>
- <https://matklad.github.io/2023/12/10/nsfw.html>
- <https://blaz.is/blog/post/lets-pretend-that-task-equals-thread/>
- <https://without.boats/blog/why-async-rust/>
- <https://without.boats/blog/thread-per-core/>
- <https://fasterthanli.me/articles/pin-and-suffering>
- <https://corrode.dev/blog/async/>
- <https://maciej.codes/2022-06-09-local-async.html>

**代码：**

- <https://github.com/smol-rs>
- <https://github.com/tokio-rs/mio>
- <https://github.com/tokio-rs/tokio>

**视频**：

- <https://www.youtube.com/watch?v=DkMwYxfSYNQ>
- <https://www.youtube.com/watch?v=ThjvMReOXYM>

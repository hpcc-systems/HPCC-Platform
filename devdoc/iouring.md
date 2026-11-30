# io_uring in the HPCC platform

This describes how the io_uring support in `system/jlib/jiouring.*` is configured
and how it behaves, and lists the areas that still need investigation. It is used
by the Roxie TCP listeners and the worker-result sender (see
`system/security/securesocket/socketutils.cpp` and `roxie/udplib/tcptrs.cpp`).

## Configuration

### The `iouring` subtree

Listener and worker-result sender creation use the component's `iouring` subtree.
An absent subtree uses the defaults:

| Property | Default | Meaning |
|---|---|---|
| `@disabled` | false | Do not create the processor, even when `expert/@useIOUring` is enabled |
| `@queueDepth` | 128 | Requested submission queue (SQ) size; the completion queue (CQ) is twice this |
| `@poll` | true | Enable kernel submission-queue polling (SQPOLL) |
| `@sharePollThread` | false | Share the kernel polling thread among opted-in rings in this process |
| `@singleThreaded` | false | Disable request locking; unsafe when requests can originate from multiple threads |

For bare metal, add the child to the existing `RoxieCluster` element; topology
generation preserves it:

```xml
<iouring queueDepth="128" poll="true" sharePollThread="true"/>
```

For Helm, add it to the relevant `roxie` entry:

```yaml
iouring:
  queueDepth: 128
  poll: true
  sharePollThread: true
```

Changes apply to newly created processors, not existing rings. `poll=false` disables
SQPOLL even if `sharePollThread=true`. The completion mode (threaded or
caller-driven) is chosen by the factory argument, not by configuration.

If no SQE becomes available after 100 retries with a 1ms delay,
`allocRequest()` logs the exhaustion and throws
`JLIBERR_SystemIOUringQueueExhausted`. A ring-setup failure is handled by
`createURingProcessor()`, which logs the exception and returns null, and callers
fall back to non-io_uring I/O. In particular, on kernels or deployments that
disallow SQPOLL, creation logs an error and returns null; use `poll=false` to
request non-polling io_uring explicitly. Callers that omit `@poll` (including
direct factory users outside Roxie) get SQPOLL.

### Shared polling thread

Sharing uses `IORING_SETUP_ATTACH_WQ`, which also shares the kernel asynchronous
worker backend. A small idle anchor ring retains the polling thread until the last
attached processor terminates; it does not add a userspace completion thread. Each
processor still has its own queues and, when requested, completion thread. Sharing
does not extend across Roxie processes and can introduce contention, so CPU and
latency need benchmarking.

### Other ring setup

The ring is set up with `IORING_SETUP_CQSIZE`, plus `IORING_SETUP_SQPOLL` when
polling. `sq_thread_idle` and `sq_thread_cpu` are not tuned (no
`IORING_SETUP_SQ_AFF`), and `IORING_SETUP_COOP_TASKRUN` is disabled. Returned
feature bits are not checked. Memory registration (`lockMemory`) is currently a
no-op, so registered buffers are not an active optimization.

### Enabling and disabling

| Setting | Scope |
|---|---|
| `expert/@useIOUring` (default true) | Component expert section; checked by `createURingProcessorIfEnabled()`. Disabling it prevents creation of both the listener and the result-send processors |
| `iouring/@disabled` (default false) | Component `iouring` subtree; alternative way to prevent creation of processors that use this subtree |
| `@workerSendUseIOUring` (default true) | Roxie topology; controls only the worker-result sender. Turning it off does not disable listener rings |
| `expert/@useTLSIOUring` (default false) | Enables io_uring for TLS sockets; only effective when `useIOUring` is also true |

`expert/@useIOUring` follows the usual component-scoped expert-setting
semantics: the factory reads it from the component configuration and defaults
to true. A value present only in `Software/Globals` is not a global override
for this path. To disable io_uring for a component, set its expert option:

```xml
<RoxieCluster name="myroxie" workerSendUseIOUring="false">
    <expert useIOUring="false"/>
</RoxieCluster>
```

As an alternative, disable processors created from that component's `iouring`
subtree:

```xml
<iouring disabled="true"/>
```

This is a fragment to integrate with the existing cluster configuration. Preserve
existing attributes, children and expert settings, and verify the generated
configuration consumed by each process.

## Behaviour

### Submission errors

SQE allocation exhaustion is reported by throwing an exception before the
individual operation's SQE is prepared, so its callback will not be invoked and
the caller remains responsible for cleanup. `enqueueCallbackCommands()` can
submit earlier callbacks before a later allocation fails; those callbacks may
still complete.

| Code | Name | Cause |
|---|---|---|
| 6076 | `JLIBERR_SystemIOUringQueueExhausted` | No SQE became free after 100 retries |

When the submission queue is full, `allocRequest()` submits pending entries once,
then retries SQE allocation with a fixed 1ms delay. It never drains completions
itself, so the completion thread remains the sole consumer of the completion
queue.

`io_uring_submit()` retries `EINTR` immediately and retries `EAGAIN` with the same
fixed delay, up to 100 retries. Other errors, or either retryable error after
exhausting retries, are reported with `OERRLOG` and do not throw. A nonnegative
return is treated as no submission error; completion is not guaranteed after a
logged terminal error.

Socket callers handle SQE exhaustion according to the operation: a failed read
rearm closes that connection, a failed accept is retried, and failed connect or
write submissions release queued write buffers and wake blocked writers.
Exceptions thrown by completion callbacks are logged and contained so the
completion thread can continue. Its CQ wait is bounded to 100ms so shutdown can
join the thread if its wake-up NOP cannot be queued.

The retry and submission-error paths are covered by `IOURingSubmissionTest` in
`testing/unittests/jlibtests2.cpp`, which derives a test processor from
`URingProcessor` (declared in `jiouring.ipp`). The tests cover individual
enqueues, not batch performance.

### Accept completion lifecycle

Completion flags are passed to callbacks (`onAsyncComplete(result, flags)`), and
`asyncCompletionMore` corresponds to `IORING_CQE_F_MORE`. The listener
(`CSocketConnectionListener`) uses it as follows:

- A completion with `F_MORE` means the multishot accept is still active; no
  replacement is submitted.
- A terminal completion rearms the accept: multishot is resubmitted, and `EINVAL`
  from a multishot accept falls back to single-shot.
- `EAGAIN`, `EWOULDBLOCK` and `ECONNABORTED` rearm immediately; `EMFILE`, `ENFILE`,
  `ENOBUFS`, `ENOMEM` and other errors rearm after a backoff.
- A successful accept completing during shutdown closes the new descriptor.

### Queue sizing

Do not size the SQ as "number of nodes multiplied by queued messages". The SQ
holds requests staged for kernel submission, not the number of operations in flight;
normal enqueues submit promptly, so an outstanding read does not occupy an SQ slot.

Each listener and sender has its own ring, so counts must not be summed across
rings. Sending is limited to one active write per target, up to 40 queued requests
per target and five iovecs per write batch (see `socketutils.hpp`). With 99 peers
that is roughly 3,960 queued buffer requests but not 3,960 simultaneous SQEs;
queue memory and backpressure matter independently of ring depth.

Approximate outstanding operations per ring, assuming one connection per peer:

| Ring | Approximate outstanding operations |
|---|---|
| Each receive/listener ring | 99 socket reads plus one multishot accept |
| Worker-result send ring | Up to 99 active connect/write operations, one per target |

Shutdown can briefly add cancellation SQEs, and termination adds a wake-up NOP.
These are simplified counts, not SQ capacity requirements or CQ backlog bounds.
Accept callbacks must run before the first read on a new connection is posted, so
"99 accepts plus 99 first reads" is not a valid worst-case CQ burst.

There is no defensible optimal depth from node count alone. 128/256 is a reasonable
baseline, not a validated optimum; measure backlog and latency before changing it.

## Deployment checks

- **Check the actual kernel.** Multishot accept needs Linux 5.19. Ubuntu 22.04 GA
  uses 5.15; HWE kernels are newer. On older kernels the listener falls back to
  single-shot accept.
- The packaged systemd unit sets `LimitNOFILE=8192:32768` and `LimitMEMLOCK=infinity`,
  and Roxie start-up raises the soft descriptor limit to the hard limit. Check the
  running process's limits in `/proc/<pid>/limits`.
- A full mesh of one connection per peer in each direction across two TCP planes
  is about 396 descriptors per process, which does not threaten the packaged limit.
- TCP socket buffer sizes (`tcpServerWorkerSendBufferSize`,
  `tcpServerWorkerRecvBufferSize`) and UDP queue settings are separate from ring depth.

## Known limitations and open investigations

### Needs investigation

- **SQPOLL CPU cost with 2 to 5 CPUs per Roxie.** Each threaded SQPOLL processor
  has a kernel polling thread and a completion thread. With the listener,
  result-receive and result-send paths, that is about three of each per Roxie
  process unless `sharePollThread` is used. Compare io_uring enabled against
  disabled, and shared against unshared polling, on both CPU shapes, measuring
  total CPU, SQPOLL-thread CPU, throughput and p99 latency. Affinity and idle time
  are not configured.
- **Completion-queue pressure is not observable.** Feature flags
  (`IORING_FEAT_NODROP`) are not checked, and CQ backlog/overflow is not exposed.
  Verify `NODROP` on the deployed kernel and expose CQ backlog, overflow and
  completion-processing delay, particularly under CPU saturation.
- **Terminal accept completions on the production kernel.** Handling is implemented,
  but it is not established that each of `EMFILE`, `ENFILE`, `ENOBUFS` and `ENOMEM`
  produces a terminal completion on the production kernel. There are no tests that
  force a terminal error completion or unsupported-multishot fallback.
- **Whole-system behaviour.** There is no 100-process all-to-all test covering
  simultaneous connection establishment, reconnect storms, saturated CPUs, or
  descriptor/buffer stability.

### Known issues

- **Terminal submission errors are not recovered:** they are logged with `OERRLOG`,
  but the affected operation is not guaranteed to complete.

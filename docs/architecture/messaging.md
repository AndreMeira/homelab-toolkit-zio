---
title: Messaging — the two ports everything else is built from
type: architecture
status: current
updated: 2026-12-04
tags: [messaging, producer, consumer, pipe, partitioner, hub, router, inmemory, pollconsumer, polling]
---

# Messaging

`homelab.common.messaging` — the transport seam. Two ports, a conduit that is both, three producers that do
something other than send, an in-memory family that implements all of it without a broker, and one consumer
for substrates that never call you.

Code: `modules/common/src/main/scala/homelab/common/messaging/`
Adapters: `homelab.nats` (Core + JetStream), `messaging/inmemory/` (queues), `PollConsumer` (leased stores)

## The two ports

```scala
trait Producer[+E, -A]:  def emit(value: A): IO[E, Unit]
trait Consumer[+E, +A]:  def consume[E2 >: E](logic: A => IO[E2, Unit]): IO[E2, Unit]
```

**`Consumer` takes the logic rather than handing back a value**, and that is the load-bearing choice. The
adapter wraps `logic` in whatever commit boundary the substrate has — a JetStream ack, a nak, a term — so
offsets and acknowledgement never surface in a caller's code. One `consume` processes one message; a run loop
calls it repeatedly. The cost is stated on the port: a message may be redelivered, so **`logic` must be
idempotent**.

**Variance is not decoration.** `Producer` is contravariant in what it accepts and `Consumer` covariant in
what it yields, which is what makes `contramap` and `map` type-check and lets a `Producer[Nothing, A]` stand
in anywhere. It is also why `Pipe[+E, A]` — both ends over one type — must be **invariant** in `A`: the same
parameter sits in both positions, so neither variance survives.

Combinators are the whole API surface: `contramap` on the emitting side, `map` / `mapZIO` on the receiving
side, and `serial` to force one `consume` at a time. Layering a codec over a transport is `contramap` one way
and `mapZIO` the other — which is exactly how `homelab.nats` turns a `Producer[E, Message]` into a
`Producer[E, A]`.

The codec itself is `homelab.nats.Codec`: an `Encoder[A]` that builds the whole message, subject included,
and a `Decoder[A]` that reads one back, or gives the reason it cannot. For a type with a zio-schema `Schema`,
both come from the schema:
- **Protobuf, the default:** `Codec.Encoder.fromSchema[A](subjectOf)` and `Codec.Decoder.fromSchema[A]`.
- **JSON, readable on the wire:** `Codec.Encoder.json.fromSchema[A](subjectOf)` and
  `Codec.Decoder.json.fromSchema[A]`.
- **Any other zio-schema format:** `fromBinaryCodec(codec)` (with `subjectOf` for the encoder) takes a
  `BinaryCodec[A]` directly.

The encoder always needs `subjectOf`, because a NATS message cannot exist without a subject and a `Schema`
cannot supply one.

## Emission is where topology lives

Three of the types here are `Producer`s that do something other than send, which means fan-out and routing
compose with everything that already accepts a producer — no separate concept:

| Type | `emit(v)` does |
|---|---|
| `Hub[E, A]` | sends to *every* subscribed producer, uninterruptibly — all or the fan-out fails |
| `Router[E, A]` | sends to *one* producer chosen per value by `route`, possibly rewriting the value |
| `Producer.noop` | discards |

A dead-letter sink, a mailbox's `forward`, a tee for observability: all of them are "somewhere to emit", so
none of them needs a new abstraction.

## Keying

**`emit` never carries a key.** Where a substrate partitions, the key is derived from the message itself by a
pure `A => K` fixed at construction — so a caller cannot accidentally send two related messages to different
partitions, and a producer's signature stays the same on every substrate. `Partitioner[K, V]` is the port for
that derivation, with `Partitioner.Key[A]` as its typeclass form.

`Pipe.KeySafe[+E, A]` is a marker with no members: a pipe that claims **it keeps at most one value per key in
flight**. It exists so that a type can *require* the guarantee — `Stateful.Parallel` does — rather than
trusting a comment. `Pipe.fromKeyedQueue` is the in-memory pipe that can honestly claim it.

## The in-memory family

Not a test double — the same ports, over ZIO queues, used wherever a process talks to itself:

- **`Wire`** — one queue, both ends: the in-process stand-in for a broker topic.
- **`QueueProducer` / `QueueConsumer` / `QueueSource`** — the halves separately. A source is a tree: `Pure`
  (one queue), `Mapped` (transformed), `Merged` (a fair interleave behind one buffer).
- **`Distributer`** — the keyed channel, the `Producer`/`Consumer` face of a `KeyedQueue`: `emit` enqueues
  under the value's key, and one `consume` claims the head of one claimable key, holds the key while `logic`
  runs, and frees it after. Per-key FIFO with concurrency across keys — this is what `KeySafe` promises.

None of them fail (`E = Nothing`), which is why they compose with any error type.

## Polling a store that will not call you

`PollConsumer[E, A]` is a `Consumer` over a substrate with no delivery: a table used as a work queue, rows
claimed with `SELECT … FOR UPDATE SKIP LOCKED`, a `claimed_until` lease and a `visible_at` retry delay. It
asks for work rather than being told about it, and everything below exists to make asking cheap.

**Reach for it only when the substrate has no consumer client.** NATS, Kafka and SQS already solve delivery,
flow control and liveness; wrapping them here would buy a second layer of queues and nothing else.

The store side is one port, three non-blocking methods, one statement each:

```scala
trait Source[E, A]:
  def claim(upTo: Int): IO[E, Chunk[A]]
  def ack(elements: Chunk[A]): IO[E, Unit]
  def nack(elements: Chunk[A], wait: Duration): IO[E, Unit]
```

**Four queues, four owners**, and the consumer itself touches the store not at all — a caller's fiber owns
nothing but the work:

| Fiber | Takes | Owns |
|---|---|---|
| fetcher | demand | the read, batched by `LIMIT` |
| caller | supply | `logic`, then files a verdict |
| settler | verdicts | the write, batched by `WHERE id = ANY` |
| canceller | cancellations | handing back one element per debt |

**Capacity is a token held, not a number computed.** A caller ready to run offers a *demand* token and the
fetcher claims only as much demand as it holds, so no row is ever marked claimed with nobody free to run it.
Because `consume` returns only once the outcome is *written*, a caller cannot spend a second token while its
first element is recorded only in memory — so **outstanding leases never exceed the number of fibers calling
`consume`**, end to end. There is no `concurrency` setting: the callers are the concurrency, and `writeSize`
only caps how many verdicts one statement writes. The exceptions are callers that leave early, whose leases
are still out but held by nobody who counts against the bound. A caller interrupted while waiting for its
verdict leaves that verdict queued, and the lease stays out until the settler writes it. A caller interrupted
while waiting for work leaves its demand behind, which can still buy a claim, and that lease stays out until
the canceller hands it back.

**The fourth queue exists because demand is anonymous.** A token says somebody wants work, not *who*, so a
caller interrupted while parked may already have had an element claimed for it. It cannot settle that element
— it never received one — and it cannot wait to find out, because waiting inside an interrupt finalizer
deadlocks. So it posts a debt and the canceller, which *can* block, redeems it against whatever element turns
up, nacking with zero delay. The guarantee: **every claimed element either reaches a worker or is handed
back**, promptly rather than at lease expiry.

> **This is the batched variant, and the name doesn't say so.** All of the above follows from `Source`
> claiming, acking and nacking in *batches* — which forces the claim out of the fiber that will do the work.
> A consumer over a single-element `Source` needs no demand tokens, no supply queue and no canceller, because
> the claimant is the worker; batching then lives in the `Source` implementation, where a `Batcher` can
> coalesce claims and settlements on the store's terms. Which of the two deserves the name `PollConsumer` is
> unfinished business.

**Batching is `takeBetween(1, batchSize)` and nothing else** — no timer, no flush interval. A quiet consumer
writes one element per statement with no added latency; a busy one batches exactly as hard as it is being
pushed, because the batch is whatever finished while the previous write was in flight.

**Nothing calls a polling consumer**, so liveness is the caller's to arrange: a periodic tick is what keeps it
correct, and `wakeUp` is the latency shortcut for a writer in the same process (call it after the insert
commits). With neither, it polls once, finds nothing, and parks forever.

**Teardown is ordered, and the order is load-bearing**: callers interrupted → fetcher stopped → claims nobody
received handed back → settler closed. Every stage that can still produce a verdict stops before the stage
that writes them, which is what lets a caller interrupted mid-wait still have its verdict recorded. The
settler is the one fiber here that is *never* interrupted — a queue hands an offered item straight to a parked
taker, so interrupting there would destroy the very verdict being delivered; it is stopped through its own
FIFO instead. A dead fetcher or settler fails every caller rather than going quiet, because a silent settler
would process work forever and record none of it.

Specs: `PollConsumerSpec`, `PollConsumerTeardownSpec`, `PollConsumerConcurrencySpec`,
`PollConsumerTeardownStressSpec`, plus `ScopeOrderingSpec` for the two ZIO behaviours the teardown rests on.

## Batched

`Consumer.Batched[+E, +A]` is `Consumer[E, Chunk[A]]` — an alias, not a subtype. The batch shape is carried
by the type, and the size is fixed where the adapter is built rather than at the call site. Because it names
the plain form, a `map` or `mapZIO` from one chunk to another is still a `Batched`: `homelab.nats` turns a
`Batched[NatsError, Message]` into a `Batched[NatsError, A]` with one `mapZIO` and nothing else.

`Pipe.Batched[+E, A]` is likewise `Consumer[E, Chunk[A]] & Producer[E, A]` — chunks out, single values in, so
not a `Pipe[E, Chunk[A]]`; `Distributer.Batched` is the in-memory one. The same rule names
`Processor.Batched` (see [`processing.md`](./processing.md)). Why aliases and not traits:
`../research/batched-is-a-type-not-a-trait.md`.

## Settling a handler that was interrupted

An adapter settles by how `logic` *ended*, and interruption is one of the endings. The JetStream consumers
(`stream.Consumer`, `stream.BatchConsumer`) run `consume` inside `uninterruptibleMask`, restoring only the pull
and `logic`, and settle the captured `Exit`:

| `logic` ended by | Settlement |
|---|---|
| success | `ack` |
| typed failure | `HandlerFailurePolicy` — `nak` after `retryAfter`, `term`, or surface unsettled |
| interruption | `nak` at once, whatever the policy, then the interruption carries on |
| defect | `nak` after `retryAfter` |

Two things follow. **A closing scope hands work back immediately**: an interrupted handler is `nak`ed, so its
message is redelivered in milliseconds rather than after `ackWait` (30 s by default) — on every rolling restart,
not only on failures. And **a handler that finished as the interrupt arrived is still acked**, because the step
from its result to the settlement cannot be interrupted. Interruption is not a failure of the work, which is why
it ignores the policy: `Discard` would drop a message nobody finished, `Surface` would leave it waiting out
`ackWait`.

`PollConsumer` follows the same rule with its own verdicts: a handler that answered is acked, one that failed
is nacked after `nackDelay`, and one that was interrupted is nacked with no delay, since the backoff is for work
that ran and failed. Interrupted, failed and done elements of one batch are still written together, at most one
statement each.

**What a consumer still holds when its scope closes is handed back too.** Each JetStream consumer keeps the
messages it has received and not yet settled; the release of its scope `nak`s whatever is left, so it is
redelivered at once. Normally nothing is left — an interrupted `consume` settles its own message — so this is
the backstop for a settle that did not land. It assumes the scope outlives the `consume` calls on it, or a
message could be handed back while its handler still runs.

This rule is what a draining shutdown builds on: a value refused after shutdown has begun is settled as an
interrupted one, so it is handed back at once. See [shutdown](shutdown.md).

One gap is left, the same one `PollConsumer` documents: an interrupt landing as the pull returns drops that
message on the client, and it comes back after `ackWait`. Covered in `NatsSpec` ("an interrupted handler's
message is nacked…", "a handler that completes while being interrupted is still acked", and the batched
variant).

## Closing a resource that lives inside one blocking call

An adapter that pulls a batch from a blocking client has a resource to close, and the reflex is
`ZIO.acquireRelease`. That is right where the resource outlives the effect that made it and belongs to a
`Scope` — a connection, a subscription. It is the wrong reach where the resource is opened, drained and
closed inside a single blocking call, which is the shape `homelab.nats`'s JetStream `BatchConsumer.fetch`
has: the fetch consumer exists only for the duration of that call.

So open, drain and close all happen inside that call, with the close in a `try`/`finally`.
`ZIO.acquireReleaseWith(open)(close)(drain)` would be correct too: ZIO does not run a release while an interrupted
blocking body is still running. Measured on ZIO 2.1.23, interrupting the drain 200 ms into a 1.5 s body:

| The drain | Order of events |
|---|---|
| `attemptBlockingInterrupt`, body answers `Thread.interrupt` (as `nextMessage` does) | body interrupted at 201 ms → release → interrupt returns |
| `attemptBlockingInterrupt`, body ignores `Thread.interrupt` | body ends at 1503 ms → release → interrupt returns |
| `attemptBlocking`, body ignores it | body ends at 1500 ms → release → interrupt returns |
| `attemptBlocking(…).disconnect`, body ignores it | release at 205 ms → interrupt returns → body ends at 1501 ms |

The release waits for the body to end, whether or not the body answers the interrupt. Only `.disconnect`
abandons the thread, and only then does a release run while the body is still going: that is the one way
`close` could race a thread still inside `nextMessage`. So the choice is not about a race. A resource that
lives for exactly one blocking call stays inside that call, with no `Scope` to carry for it.

Two facts make the `try`/`finally` work. `FetchConsumer.nextMessage` declares
`throws InterruptedException`, so `attemptBlockingInterrupt` delivers an interrupt as an exception and the
`finally` runs. And `expiresIn` is what makes the interruptible variant necessary at all: the call can block
for that long, so a scope closing without interrupting the thread would leave it parked.

Thread affinity is not the reason: creating the fetch consumer on one blocking thread and draining it on
another works against a live server. `FetchConsumeOptions` is immutable and built once on the class, since
it needs neither the thread nor rebuilding.

## A Core NATS connection that closes for good

The NATS client reconnects on its own and re-sends every subscription once it is back, so a short outage resumes
by itself. It gives up after its reconnect budget (jnats's default: 60 attempts 2 s apart, about two minutes) and
closes the connection for good. A Core consumer waiting for a message then **fails with `NatsError.Closed`**: each
`poll` or `pollUpTo` of a `CoreSubscriber` subscription races its take against a listener for the connection's
`CLOSED` event. `Closed` is not a `TransientError`, so `retryTransient` does not retry it: nothing on that connection
can succeed again, and the way out is for the process to stop and start over with a new connection (a pod restart,
under Kubernetes). On the same connection, a publish fails with `NatsError.Publish` and a new subscription with
`NatsError.Connect`. Messages still buffered when it closes may go unread. Covered in `SubscriptionSpec`. The JetStream
consumers pull explicitly and are not part of this.

## Deliberately absent

- **No streams in the ports.** A `ZStream` would put the run loop in the caller's hands and the commit
  boundary out of the adapter's. Adapters use streams internally where it helps; it never surfaces.
- **No ack/offset surface.** Settlement is the adapter's, driven by whether `logic` succeeded.
- **No key parameter on `emit`.** See *Keying*.
- **No topology description.** There is no graph of channels here — wiring is ordinary code, and what *runs*
  an endpoint is a [`processing.md`](./processing.md) `Processor`, started by whoever owns it.

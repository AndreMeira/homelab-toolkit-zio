package homelab.nats.core


import homelab.nats.{ NatsConnection, NatsError }
import io.nats.client.{ Connection, ConnectionListener, Dispatcher, Message, MessageHandler }
import zio.*
import zio.stream.ZStream


/**
 * Owns one shared Core NATS `Dispatcher` and feeds per-consumer bridge queues from it, so N ephemeral
 * consumers share a single delivery thread (O(1), not O(consumers)). Each subscription pushes into its own
 * bridge queue, and a consumer drains it through the subscription's `poll` or `pollUpTo`; sharing lives here, not
 * in the consumer. (A `Dispatcher` is a Core NATS concept; the JetStream side has no equivalent — it manages
 * its own `MessageConsumer`.)
 *
 * When the connection closes for good, after its reconnect attempts run out, a subscription's `poll` and `pollUpTo`
 * fail with [[NatsError.Closed]], so a consumer waiting for a message is told when the connection closes.
 *
 * @param dispatcher the shared dispatcher subscriptions are registered on
 * @param connection the connection the dispatcher belongs to, watched for closing for good
 */
final class CoreSubscriber(dispatcher: Dispatcher, connection: Connection):

  /**
   * Subscribe `queue` to `subject` on the shared dispatcher, forking the delivery into `scope` (torn down
   * when that scope closes) and returning only once the subscription is live — so a publish that follows
   * can't race ahead of an un-established SUB.
   *
   * @param subject the subject to subscribe to (may be a wildcard, e.g. `orders.*`)
   * @param queue   the bridge queue delivered messages are offered into
   * @param scope   the scope the delivery fiber is forked into
   * @return noop once the subscription is established; aborts with [[NatsError.Connect]] if subscribing fails
   */
  def subscribe(subject: String, queue: Queue[Message], scope: Scope): IO[NatsError, Unit] =
    for
      promise <- Promise.make[NatsError, Unit]
      _       <- stream(subject, promise).runForeach(queue.offer).forkIn(scope)
      _       <- promise.await
    yield ()

  /**
   * A subscription to `subject` with a bridge queue of its own, set up on the first read of its queue and forked
   * into the current scope, so its delivery lives as long as that scope.
   *
   * @param subject the subject to subscribe to (may be a wildcard, e.g. `orders.*`)
   * @return the subscription, not yet set up; never fails
   */
  private[core] def subscription(subject: String): URIO[Scope, CoreSubscriber.Subscription] =
    for
      scope  <- ZIO.scope
      bridge <- Queue.sliding[Message](CoreSubscriber.bufferSize)
      init   <- subscribe(subject, bridge, scope).memoize
    yield new CoreSubscriber.Subscription:
      override def poll: IO[NatsError, Message] =
        init *> bridge.take.raceFirst(CoreSubscriber.connectionClosed(connection))

      override def pollUpTo(maxMessages: Int): IO[NatsError, Chunk[Message]] =
        init *> bridge.takeBetween(1, maxMessages).raceFirst(CoreSubscriber.connectionClosed(connection))

  /**
   * The subject's messages as a stream: a `ZStream.asyncScoped` whose registration subscribes on the shared
   * dispatcher (unsubscribing when the stream finalizes) and completes `subscribed` once the subscription is
   * live — the ordering guarantee that lets a caller safely publish afterwards.
   *
   * @param subject    the subject to subscribe to
   * @param subscribed completed when the subscription is live, or failed if subscribing fails
   * @return the received messages (adapter-internal; never surfaced)
   */
  private def stream(subject: String, subscribed: Promise[NatsError, Unit]): ZStream[Any, NatsError, Message] =
    ZStream.asyncScoped[Any, NatsError, Message] { emit =>
      ZIO
        .acquireRelease(
          ZIO
            .attemptBlocking:
              dispatcher.subscribe(subject, (message: Message) => emit(ZIO.succeed(Chunk.single(message))))
            .mapError(NatsError.Connect(_))
        )(subscription => ZIO.attemptBlocking(dispatcher.unsubscribe(subscription)).ignore)
        .tapError(subscribed.fail(_))
        .zipRight(subscribed.succeed(()))
    }


object CoreSubscriber:

  /** How many delivered-but-undrained messages a subscription's bridge queue holds before dropping the oldest. */
  private val bufferSize = 256

  /** Unused inmemory handler — every subscription supplies its own, but `createDispatcher` requires one. */
  private val noop: MessageHandler = _ => ()

  /**
   * A subscription set up on first demand, and the bridge queue it fills.
   *
   * The first `poll` or `pollUpTo` subscribes, and every call, concurrent ones included, gets the outcome of that
   * one subscription: a failure is reported to each. Core NATS pushes messages as they arrive, with no flow control,
   * so the bridge queue holds up to `bufferSize` of them and drops the oldest when full. A wait ends with
   * [[NatsError.Closed]] when the connection closes for good.
   */
  private[core] trait Subscription:

    /**
     * Take the next delivered message, waiting until one arrives. The first call subscribes, and later ones wait
     * for it.
     *
     * @return the next message; aborts with [[NatsError.Connect]] on every call if subscribing failed, and with
     *         [[NatsError.Closed]] when the connection closes for good
     */
    def poll: IO[NatsError, Message]

    /**
     * Take at least one delivered message, waiting until one arrives, and up to `maxMessages` of those already
     * delivered. The first call subscribes, and later ones wait for it.
     *
     * @param maxMessages the most messages to take
     * @return the messages (1..`maxMessages`); aborts with [[NatsError.Connect]] on every call if subscribing failed,
     *         and with [[NatsError.Closed]] when the connection closes for good
     */
    def pollUpTo(maxMessages: Int): IO[NatsError, Chunk[Message]]

  /**
   * Create a subscriber over `connection`, backed by a fresh shared dispatcher closed when the scope closes.
   *
   * @param connection the live connection
   * @return the subscriber; aborts with [[NatsError.Connect]] if the dispatcher can't be created
   */
  def make(connection: Connection): ZIO[Scope, NatsError, CoreSubscriber] =
    ZIO
      .acquireRelease(
        ZIO.attemptBlocking(connection.createDispatcher(noop)).mapError(NatsError.Connect(_))
      )(dispatcher => ZIO.attemptBlocking(connection.closeDispatcher(dispatcher)).ignore)
      .map(dispatcher => new CoreSubscriber(dispatcher, connection))

  /**
   * Wait until `connection` closes for good.
   *
   * A listener is registered for the length of the wait: the `CLOSED` event ends it, and an interruption removes
   * the listener. A connection already closed ends the wait at once.
   *
   * @param connection the connection to watch
   * @return never succeeds; aborts with [[NatsError.Closed]] once the connection is closed for good
   */
  private def connectionClosed(connection: Connection): IO[NatsError, Nothing] =
    ZIO.asyncInterrupt[Any, NatsError, Nothing] { resume =>
      val listener: ConnectionListener =
        (_: Connection, event: ConnectionListener.Events) =>
          if event == ConnectionListener.Events.CLOSED
          then resume(ZIO.fail(NatsError.Closed))

      connection.addConnectionListener(listener)
      if connection.getStatus == Connection.Status.CLOSED then
        connection.removeConnectionListener(listener)
        Right(ZIO.fail(NatsError.Closed))
      else Left(ZIO.succeed(connection.removeConnectionListener(listener)))
    }

  /**
   * Create a subscriber over a fresh scoped connection to `uri` — the convenience form for a standalone
   * subscriber that owns its connection.
   *
   * @param uri the NATS server URI to connect to
   * @return the subscriber; aborts with [[NatsError.Connect]] if connecting or dispatcher creation fails
   */
  def make(uri: String): ZIO[Scope, NatsError, CoreSubscriber] =
    NatsConnection.make(uri).flatMap(make)

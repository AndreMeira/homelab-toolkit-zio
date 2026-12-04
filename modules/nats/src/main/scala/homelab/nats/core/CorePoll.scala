package homelab.nats.core


import homelab.nats.NatsError
import io.nats.client.Message
import zio.*


/**
 * The receive side of Core NATS: a bridge queue that a [[CoreSubscriber]] fills from the shared dispatcher,
 * drained one message at a time or in bounded batches, subscribing lazily on the first demand.
 *
 * '''A buffer is unavoidable here, and lossy on purpose.''' Core delivery is push — the client hands us a
 * message on its own thread whether or not anyone is ready — and Core has no server-side flow control, so
 * something must absorb the difference. The queue is `sliding`: under sustained overload it drops the oldest
 * rather than growing without bound, which is the honest behaviour for a substrate that already loses
 * messages with no live subscriber. JetStream needs none of this and has none — it pulls (see
 * `stream.Consumer`).
 *
 * It subscribes on the first `one` or `many`, so a poll nobody drains receives nothing, and every caller gets the
 * outcome of that one subscription: a failure is reported to each, not only to the first. A wait ends with a
 * failure when the connection closes for good.
 *
 * @param subscription the subscription, set up on the first demand, and the bridge queue it fills
 */
final class CorePoll private[core] (subscription: CoreSubscriber.Subscription) {

  /**
   * Take the next delivered message, subscribing on first demand and then suspending until one arrives.
   *
   * @return the next message; aborts with [[NatsError.Connect]] if the subscription can't be set up, and with
   *         [[NatsError.Receive]] when the connection closes for good
   */
  def one: IO[NatsError, Message] = subscription.poll

  /**
   * Take a batch: at least one message (suspending until one arrives) and up to `maxMessages`. Returns
   * whatever is already buffered rather than waiting to fill, so it favours latency over packing.
   *
   * @param maxMessages the batch ceiling
   * @return the drained messages (1..`maxMessages`); aborts with [[NatsError.Connect]] if the subscription
   *         can't be set up, and with [[NatsError.Receive]] when the connection closes for good
   */
  def many(maxMessages: Int): IO[NatsError, Chunk[Message]] =
    subscription.pollUpTo(maxMessages)
}


object CorePoll {

  /**
   * Build a core poll over `subscriber`. Its subscription is set up on the first `one`/`many`, forked into the
   * current scope, so it lives as long as the consumer rather than the caller. This step itself cannot fail.
   *
   * @param subscriber the shared dispatcher-backed subscriber to subscribe through on first demand
   * @param subject    the subject to subscribe to (may be a wildcard, e.g. `orders.*`)
   * @return the poll, not yet subscribed
   */
  def make(subscriber: CoreSubscriber, subject: String): ZIO[Scope, Nothing, CorePoll] =
    for subscription <- subscriber.subscription(subject)
    yield new CorePoll(subscription)
}

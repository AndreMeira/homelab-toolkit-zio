package homelab.nats.core


import homelab.nats.{ NatsError, NatsSpecLayers }
import io.nats.client.{ Connection, Nats, Options }
import zio.*
import zio.test.*

import java.time.Duration as JavaDuration


/**
 * What a core poll does when its connection closes for good: a consumer waiting for a message is told, rather
 * than waiting for ever on a subscription nothing feeds any more.
 *
 * Each test runs its own NATS server, since stopping it is the point, and connects with a reconnect budget of a
 * few hundred milliseconds so the client gives up quickly.
 */
object CorePollSpec extends ZIOSpecDefault:
  import Support.*

  def spec = suite("CorePoll (integration)")(
    test("a poll waiting for a message fails with Receive once its connection closes for good") {
      ZIO.scoped:
        for
          nats       <- NatsSpecLayers.startContainer
          connection <- connect(s"nats://${nats.getHost}:${nats.getMappedPort(NatsSpecLayers.clientPort)}")
          subscriber <- CoreSubscriber.make(connection)
          poll       <- CorePoll.make(subscriber, "closure")
          first      <- poll.one.fork
          _          <- ZIO.sleep(1.second)
          _          <- ZIO.attemptBlocking(connection.publish("closure", "before".getBytes))
          received   <- first.join.timeout(5.seconds)
          waiting    <- poll.one.fork
          _          <- ZIO.attemptBlocking(nats.stop())
          outcome    <- waiting.join.either.timeout(30.seconds)
        yield assertTrue(received.isDefined, outcome.exists(_.left.exists(isReceive)))
    }
  ) @@ TestAspect.withLiveClock @@ TestAspect.timeout(2.minutes)

  private object Support:

    /**
     * A connection that gives up after two reconnect attempts 200 ms apart, so a stopped server closes it for good
     * within a second or two.
     *
     * @param url the server to connect to
     * @return the connection, closed when the scope closes; aborts with the client's failure if it cannot connect
     */
    def connect(url: String): ZIO[Scope, Throwable, Connection] =
      ZIO.acquireRelease(
        ZIO.attemptBlocking(
          Nats.connect(Options.builder().server(url).maxReconnects(2).reconnectWait(JavaDuration.ofMillis(200)).build())
        )
      )(connection => ZIO.attemptBlocking(connection.close()).ignore)

    /**
     * Whether an error is the one a consumer gets when its connection closes for good.
     *
     * @param error the error to check
     * @return true for a [[NatsError.Receive]]
     */
    def isReceive(error: NatsError): Boolean =
      error match
        case NatsError.Receive(_) => true
        case _                    => false

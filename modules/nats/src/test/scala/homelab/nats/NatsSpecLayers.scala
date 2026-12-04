package homelab.nats


import io.nats.client.Connection
import io.nats.client.api.{ StorageType, StreamConfiguration }
import org.testcontainers.containers.GenericContainer
import org.testcontainers.containers.wait.strategy.Wait
import org.testcontainers.utility.DockerImageName
import zio.*
import java.lang.System as JavaSystem


/**
 * Test wiring for the NATS module: a single scoped [[Connection]] over a throwaway Testcontainers NATS server
 * with JetStream enabled (`-js`; Core NATS tests use the same server). Mirrors
 * `homelab.postgres.PostgresSpecLayers`. Requires a running Docker daemon.
 */
object NatsSpecLayers:

  /** The NATS image the throwaway container runs. */
  private val image = "nats:2.10-alpine"

  /** The NATS client port exposed by the container. */
  private[nats] val clientPort = 4222

  /**
   * A live [[Connection]] to a throwaway JetStream-enabled NATS server.
   *
   * @return a scoped layer that starts the container and connects; aborts with [[NatsError]] if the container
   *         can't start or the connection can't be established
   */
  val connection: ZLayer[Any, NatsError, Connection] = ZLayer.scoped:
    for
      container  <- startContainer.mapError(NatsError.Connect(_))
      url         = s"nats://${container.getHost}:${container.getMappedPort(clientPort)}"
      connection <- NatsConnection.make(url)
    yield connection

  /**
   * Provision a memory-backed JetStream stream named `name` capturing `subjects`. Idempotent (create-if-
   * absent). '''Test/dev only''': in a real deployment a stream is provisioned out-of-band by an operator (the
   * `nats` CLI, the NACK k8s operator, Terraform) and the app only attaches its consumer — so this helper
   * lives here, not on the main-module `NatsConnection`.
   *
   * @param connection the live connection
   * @param name       the stream name
   * @param subjects   the subject pattern the stream captures (e.g. `orders.>`)
   * @return noop once the stream exists; aborts with [[NatsError.Connect]] if setup fails
   */
  def stream(connection: Connection, name: String, subjects: String): IO[NatsError, Unit] =
    ZIO
      .attemptBlocking:
        val management = connection.jetStreamManagement()
        if !management.getStreamNames().contains(name) then
          val _ = management.addStream(
            StreamConfiguration.builder().name(name).subjects(subjects).storageType(StorageType.Memory).build()
          )
      .mapError(NatsError.Connect(_))

  /**
   * Start a throwaway JetStream-enabled NATS container, stopped when the enclosing scope closes.
   *
   * @return the started container as a scoped resource; fails with the `Throwable` raised if it can't start
   */
  private[nats] def startContainer: ZIO[Scope, Throwable, GenericContainer[?]] =
    ZIO.fromAutoCloseable:
      ZIO.attemptBlocking:
        pinDockerApiVersion()
        val container: GenericContainer[?] = new GenericContainer(DockerImageName.parse(image))
        container.withExposedPorts(clientPort)
        container.withCommand("-js") // enable JetStream
        container.waitingFor(Wait.forLogMessage(".*Server is ready.*", 1))
        container.start()
        container

  /**
   * Pin the Docker Remote API version before the first Testcontainers call (Engine ≥ 25 rejects older API
   * versions with HTTP 400). 1.40 is the widest floor across daemons.
   */
  private def pinDockerApiVersion(): Unit =
    val _ = JavaSystem.setProperty("api.version", "1.40")

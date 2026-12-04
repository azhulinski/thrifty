package resalemarket.common.testkit

import cats.effect.{IO, Resource}
import fs2.Stream
import fs2.kafka.*
import org.apache.kafka.clients.admin.NewTopic
import org.testcontainers.kafka.KafkaContainer
import org.testcontainers.utility.DockerImageName

import scala.concurrent.duration.*

object TestKafka:

  val container: Resource[IO, KafkaContainer] =
    Resource.make(IO.blocking {
      val kafka = KafkaContainer(DockerImageName.parse("apache/kafka:4.4.0"))
      kafka.start()
      kafka
    })(kafka => IO.blocking(kafka.stop()))

  def createTopic(bootstrap: String, topic: String, partitions: Int = 6): IO[Unit] =
    KafkaAdminClient
      .resource[IO](AdminClientSettings(bootstrap))
      .use(_.createTopic(NewTopic(topic, partitions, 1.toShort)))

  /** Freezes the broker process: clients see a dead broker, but it comes back on the same port. */
  def paused(kafka: KafkaContainer): Resource[IO, Unit] =
    val docker = kafka.getDockerClient
    Resource.make(IO.blocking(docker.pauseContainerCmd(kafka.getContainerId).exec()).void)(_ =>
      IO.blocking(docker.unpauseContainerCmd(kafka.getContainerId).exec()).void
    )

  /** Everything in `topic` from the beginning, until no record arrives for `idle`. Order is kept per partition. */
  def readAll(
      bootstrap: String,
      topic: String,
      idle: FiniteDuration = 15.seconds
  ): IO[List[ConsumerRecord[String, String]]] =
    IO.randomUUID.flatMap { group =>
      KafkaConsumer
        .stream(
          ConsumerSettings[IO, String, String]
            .withBootstrapServers(bootstrap)
            .withGroupId(s"test-$group")
            .withAutoOffsetReset(AutoOffsetReset.Earliest)
            .withIsolationLevel(IsolationLevel.ReadCommitted)
        )
        .subscribeTo(topic)
        .records
        .map(_.record)
        .timeoutOnPullTo(idle, Stream.empty)
        .compile
        .toList
    }

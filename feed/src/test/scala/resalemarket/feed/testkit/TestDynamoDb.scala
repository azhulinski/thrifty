package resalemarket.feed.testkit

import cats.effect.{IO, Resource}
import org.testcontainers.containers.GenericContainer
import org.testcontainers.containers.wait.strategy.Wait
import org.testcontainers.utility.DockerImageName
import resalemarket.feed.{DynamoDb, DynamoDbConfig}
import software.amazon.awssdk.services.dynamodb.DynamoDbAsyncClient

final class DynamoDbLocalContainer
    extends GenericContainer[DynamoDbLocalContainer](DockerImageName.parse("amazon/dynamodb-local:3.3.2"))

object TestDynamoDb:

  val container: Resource[IO, DynamoDbLocalContainer] =
    Resource.make(IO.blocking {
      val c = DynamoDbLocalContainer()
        .withExposedPorts(8000)
        .withCommand("-jar", "DynamoDBLocal.jar", "-inMemory")
        .waitingFor(Wait.forListeningPort())
      c.start()
      c
    })(c => IO.blocking(c.stop()))

  def config(c: DynamoDbLocalContainer): DynamoDbConfig =
    DynamoDbConfig(Some(s"http://${c.getHost}:${c.getMappedPort(8000)}"), "eu-central-1", createTables = true)

  /** A client for a fresh DynamoDB Local with the feed tables created. */
  val withTables: Resource[IO, (DynamoDbAsyncClient, DynamoDbConfig)] =
    for
      c <- container
      cfg = config(c)
      client <- DynamoDb.client(cfg)
      _      <- DynamoDb.createTables(client, cfg).toResource
    yield (client, cfg)

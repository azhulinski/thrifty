package resalemarket.feed

import cats.effect.{Deferred, IO, Resource}
import cats.syntax.all.*
import org.typelevel.log4cats.LoggerFactory
import pureconfig.ConfigReader
import resalemarket.common.consumer.FailureKind
import resalemarket.common.http.ReadinessCheck
import resalemarket.common.{Backoff, Retry}
import software.amazon.awssdk.auth.credentials.{
  AwsBasicCredentials,
  DefaultCredentialsProvider,
  StaticCredentialsProvider
}
import software.amazon.awssdk.awscore.exception.AwsServiceException
import software.amazon.awssdk.core.exception.SdkClientException
import software.amazon.awssdk.regions.Region
import software.amazon.awssdk.services.dynamodb.DynamoDbAsyncClient
import software.amazon.awssdk.services.dynamodb.model.*

import java.net.URI
import java.util.concurrent.CompletableFuture
import scala.concurrent.duration.*

/** `createTables`: create missing tables on startup (local development); in AWS they come from infrastructure code. */
final case class DynamoDbConfig(
    endpoint: Option[String],
    region: String,
    createTables: Boolean = false,
    feedTable: String = "user-feed",
    followsTable: String = "follows"
) derives ConfigReader:
  def localEndpoint: Option[URI] = endpoint.map(_.trim).filter(_.nonEmpty).map(URI.create)

object DynamoDb:

  def client(config: DynamoDbConfig): Resource[IO, DynamoDbAsyncClient] =
    Resource.fromAutoCloseable(IO.blocking {
      val builder = DynamoDbAsyncClient.builder().region(Region.of(config.region))
      config.localEndpoint match
        case Some(uri) =>
          builder
            .endpointOverride(uri)
            .credentialsProvider(StaticCredentialsProvider.create(AwsBasicCredentials.create("test", "test")))
            .build()
        case None =>
          builder.credentialsProvider(DefaultCredentialsProvider.builder().build()).build()
    })

  def call[A](f: => CompletableFuture[A]): IO[A] = IO.fromCompletableFuture(IO(f))

  /** Throttling, 5xx and network errors mean "DynamoDB is unavailable": the consumer waits instead of dead-lettering.
    */
  val failureKind: PartialFunction[Throwable, FailureKind] = {
    case _: SdkClientException | _: ResourceNotFoundException                     => FailureKind.Infrastructure
    case e: AwsServiceException if e.isThrottlingException || e.statusCode >= 500 => FailureKind.Infrastructure
  }

  /** Both tables exist and are reachable with our credentials. */
  def readinessCheck(client: DynamoDbAsyncClient, config: DynamoDbConfig): ReadinessCheck =
    ReadinessCheck(
      "dynamodb",
      List(config.feedTable, config.followsTable).traverse_(t =>
        call(client.describeTable(DescribeTableRequest.builder().tableName(t).build()))
      )
    )

  /** Completes `ready` once the tables exist; when `createTables` is on, creates them first, retrying until DynamoDB
    * answers (it may start after this service).
    */
  def prepareInBackground(client: DynamoDbAsyncClient, config: DynamoDbConfig)(using
      lf: LoggerFactory[IO]
  ): Resource[IO, IO[Unit]] =
    val logger = lf.getLoggerFromName("dynamodb")
    val create = Retry.forever(createTables(client, config), Backoff(500.millis, 10.seconds))((e, n) =>
      logger.warn(s"Creating DynamoDB tables failed (attempt $n): ${e.getMessage}")
    )
    for
      done <- Deferred[IO, Unit].toResource
      _    <- (create.whenA(config.createTables) >> done.complete(()).void).background
    yield done.get

  def createTables(client: DynamoDbAsyncClient, config: DynamoDbConfig): IO[Unit] =
    createTable(client, config.feedTable, "userId", "sk") >>
      createTable(client, config.followsTable, "sellerId", "followerId") >>
      enableTtl(client, config.feedTable, "expiresAt")

  private def createTable(client: DynamoDbAsyncClient, name: String, hash: String, range: String): IO[Unit] =
    val request = CreateTableRequest
      .builder()
      .tableName(name)
      .billingMode(BillingMode.PAY_PER_REQUEST)
      .attributeDefinitions(
        AttributeDefinition.builder().attributeName(hash).attributeType(ScalarAttributeType.S).build(),
        AttributeDefinition.builder().attributeName(range).attributeType(ScalarAttributeType.S).build()
      )
      .keySchema(
        KeySchemaElement.builder().attributeName(hash).keyType(KeyType.HASH).build(),
        KeySchemaElement.builder().attributeName(range).keyType(KeyType.RANGE).build()
      )
      .build()
    call(client.createTable(request)).void.recover { case _: ResourceInUseException => () } >>
      call(client.waiter().waitUntilTableExists(DescribeTableRequest.builder().tableName(name).build())).void

  private def enableTtl(client: DynamoDbAsyncClient, table: String, attribute: String): IO[Unit] =
    call(client.describeTimeToLive(DescribeTimeToLiveRequest.builder().tableName(table).build())).flatMap { ttl =>
      val status = ttl.timeToLiveDescription().timeToLiveStatus()
      call(
        client.updateTimeToLive(
          UpdateTimeToLiveRequest
            .builder()
            .tableName(table)
            .timeToLiveSpecification(TimeToLiveSpecification.builder().attributeName(attribute).enabled(true).build())
            .build()
        )
      ).void.unlessA(status == TimeToLiveStatus.ENABLED || status == TimeToLiveStatus.ENABLING)
    }

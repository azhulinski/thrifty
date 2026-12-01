package resalemarket.feed

import cats.effect.{IO, Resource}
import pureconfig.ConfigReader
import resalemarket.common.http.ReadinessCheck
import software.amazon.awssdk.auth.credentials.{
  AwsBasicCredentials,
  DefaultCredentialsProvider,
  StaticCredentialsProvider
}
import software.amazon.awssdk.regions.Region
import software.amazon.awssdk.services.dynamodb.DynamoDbAsyncClient
import software.amazon.awssdk.services.dynamodb.model.ListTablesRequest

import java.net.URI

final case class DynamoDbConfig(endpoint: Option[String], region: String) derives ConfigReader:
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

  def readinessCheck(client: DynamoDbAsyncClient): ReadinessCheck =
    ReadinessCheck(
      "dynamodb",
      IO.fromCompletableFuture(IO(client.listTables(ListTablesRequest.builder().limit(1).build()))).void
    )

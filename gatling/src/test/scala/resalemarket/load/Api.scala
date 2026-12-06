package resalemarket.load

import java.net.URI
import java.net.http.{HttpClient, HttpRequest, HttpResponse}
import java.time.Duration
import java.util.UUID

/** Blocking calls for the simulation's `before` and `after` hooks (setup and verification, not measured). */
object Api {
  private val client = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build()

  private def send(request: HttpRequest): String = {
    val response = client.send(request, HttpResponse.BodyHandlers.ofString())
    require(response.statusCode() / 100 == 2, s"${request.method()} ${request.uri()} -> ${response.statusCode()}")
    response.body()
  }

  private val Id = """"id"\s*:\s*"([0-9a-f-]{36})"""".r

  def createListing(title: String, price: BigDecimal): UUID = {
    val seller = UUID.randomUUID()
    val body = s"""{"sellerId":"$seller","title":"$title","description":"load test","price":$price,"currency":"EUR"}"""
    val json = send(
      HttpRequest
        .newBuilder(URI.create(s"${LoadConfig.listingsUrl}/listings"))
        .header("Content-Type", "application/json")
        .header("X-Correlation-Id", "load-setup")
        .POST(HttpRequest.BodyPublishers.ofString(body))
        .build()
    )
    UUID.fromString(Id.findFirstMatchIn(json).getOrElse(sys.error(s"no id in $json")).group(1))
  }

  /** (status, reservedByOrder) of a listing. */
  def listingState(id: UUID): (String, Option[String]) = {
    val json     = send(HttpRequest.newBuilder(URI.create(s"${LoadConfig.listingsUrl}/listings/$id")).GET().build())
    val status   = """"status"\s*:\s*"([A-Z_]+)"""".r.findFirstMatchIn(json).map(_.group(1)).getOrElse("?")
    val reserved = """"reservedByOrder"\s*:\s*"([0-9a-f-]{36})"""".r.findFirstMatchIn(json).map(_.group(1))
    (status, reserved)
  }
}

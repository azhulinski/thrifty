package resalemarket.load

import scala.concurrent.duration._

/** Everything is overridable with -Dload.<name>=<value>, e.g. `sbt -Dload.flashBuyers=4000 gatling/Gatling/test`. */
object LoadConfig {
  private def str(name: String, default: String): String = sys.props.getOrElse(s"load.$name", default)
  private def int(name: String, default: Int): Int       = str(name, default.toString).toInt

  val listingsUrl: String = str("listingsUrl", "http://localhost:8081")
  val ordersUrl: String   = str("ordersUrl", "http://localhost:8082")

  /** How long the steady browse and sell load runs. */
  val duration: FiniteDuration = int("durationSeconds", 60).seconds

  /** New browsing users per second; each reads two list pages and one listing. */
  val browseRate: Int = int("browseRate", 40)

  /** New listings per second. */
  val sellRate: Int = int("sellRate", 5)

  /** The flash sale: `flashBuyers` checkouts spread over `flashListings` listings within `flashRampSeconds`. */
  val flashListings: Int           = int("flashListings", 20)
  val flashBuyers: Int             = int("flashBuyers", 2000)
  val flashRamp: FiniteDuration    = int("flashRampSeconds", 10).seconds
  val flashDelay: FiniteDuration   = int("flashDelaySeconds", 15).seconds
  val pollInterval: FiniteDuration = 250.millis
  val maxPolls: Int                = int("maxPolls", 240)
}

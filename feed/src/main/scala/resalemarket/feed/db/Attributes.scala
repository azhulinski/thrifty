package resalemarket.feed.db

import software.amazon.awssdk.services.dynamodb.model.AttributeValue

import java.util.UUID
import scala.jdk.CollectionConverters.*
import scala.util.Try

private[db] object Attributes:

  type Item = java.util.Map[String, AttributeValue]

  def s(value: String): AttributeValue     = AttributeValue.builder().s(value).build()
  def n(value: BigDecimal): AttributeValue = AttributeValue.builder().n(value.bigDecimal.toPlainString).build()
  def n(value: Long): AttributeValue       = AttributeValue.builder().n(value.toString).build()

  def item(fields: (String, AttributeValue)*): Item = fields.toMap.asJava

  extension (item: Item)
    def str(name: String): Either[String, String] =
      Option(item.get(name)).flatMap(a => Option(a.s())).toRight(s"missing attribute '$name'")
    def strOpt(name: String): Option[String]          = Option(item.get(name)).flatMap(a => Option(a.s()))
    def num(name: String): Either[String, BigDecimal] =
      Option(item.get(name)).flatMap(a => Option(a.n())).toRight(s"missing attribute '$name'").map(BigDecimal(_))
    def uuid(name: String): Either[String, UUID] =
      str(name).flatMap(v => Try(UUID.fromString(v)).toEither.left.map(_ => s"invalid UUID in '$name'"))

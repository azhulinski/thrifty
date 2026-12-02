package resalemarket.listings.domain

import cats.data.ValidatedNel
import cats.syntax.all.*

import java.util.Currency
import scala.util.Try

object Validation:
  type Result[A] = ValidatedNel[String, A]

  val MaxTitle       = 200
  val MaxDescription = 5000
  val MaxPrice       = BigDecimal("9999999999.99")

  def title(value: String): Result[String] =
    val t = value.trim
    if t.isEmpty then "title must not be blank".invalidNel
    else if t.length > MaxTitle then s"title must be at most $MaxTitle characters".invalidNel
    else t.validNel

  def description(value: String): Result[String] =
    if value.length > MaxDescription then s"description must be at most $MaxDescription characters".invalidNel
    else value.validNel

  def price(value: BigDecimal): Result[BigDecimal] =
    if value <= 0 then "price must be positive".invalidNel
    else if value.scale > 2 then "price must have at most 2 decimal places".invalidNel
    else if value > MaxPrice then s"price must be at most $MaxPrice".invalidNel
    else value.validNel

  def currency(value: String): Result[String] =
    val valid = value.matches("[A-Z]{3}") && Try(Currency.getInstance(value)).isSuccess
    if valid then value.validNel else s"currency must be an ISO 4217 code, got '$value'".invalidNel

  def newListing(n: NewListing): Result[NewListing] =
    (title(n.title), description(n.description), price(n.price), currency(n.currency)).mapN((t, d, p, c) =>
      NewListing(n.sellerId, t, d, p, c)
    )

  def patch(p: ListingPatch): Result[ListingPatch] =
    val nonEmpty =
      if List(p.title, p.description, p.price, p.currency).exists(_.isDefined) then ().validNel
      else "patch must change at least one field".invalidNel
    (
      nonEmpty,
      p.title.traverse(title),
      p.description.traverse(description),
      p.price.traverse(price),
      p.currency.traverse(currency)
    ).mapN((_, t, d, pr, c) => ListingPatch(t, d, pr, c))

package resalemarket.listings.domain

import cats.data.Validated
import munit.FunSuite

import java.util.UUID

class ValidationSuite extends FunSuite:

  private val valid = NewListing(UUID.randomUUID(), "  Vintage jacket ", "Worn twice", BigDecimal("49.90"), "EUR")

  test("a valid listing passes and its title is trimmed"):
    assertEquals(Validation.newListing(valid).map(_.title), Validated.valid("Vintage jacket"))

  test("all problems are reported at once"):
    val errors = Validation.newListing(valid.copy(title = " ", price = BigDecimal("-1"), currency = "eur"))
    assertEquals(errors.fold(_.size, _ => 0), 3)

  test("price rules"):
    assert(Validation.price(BigDecimal("0")).isInvalid)
    assert(Validation.price(BigDecimal("1.999")).isInvalid)
    assert(Validation.price(BigDecimal("1e12")).isInvalid)
    assert(Validation.price(BigDecimal("10")).isValid)

  test("currency must be a real ISO 4217 code"):
    assert(Validation.currency("PLN").isValid)
    assert(Validation.currency("XYZ").isInvalid)
    assert(Validation.currency("EURO").isInvalid)

  test("an empty patch is rejected"):
    assert(Validation.patch(ListingPatch(None, None, None, None)).isInvalid)
    assert(Validation.patch(ListingPatch(None, None, Some(BigDecimal(5)), None)).isValid)

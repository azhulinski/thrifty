package resalemarket.feed

import munit.FunSuite

class DynamoDbConfigSuite extends FunSuite:
  test("a non-blank endpoint selects the local emulator"):
    assertEquals(
      DynamoDbConfig(Some("http://localhost:8000"), "eu-central-1").localEndpoint.map(_.toString),
      Some("http://localhost:8000")
    )

  test("a blank or missing endpoint means real AWS"):
    assertEquals(DynamoDbConfig(Some("  "), "eu-central-1").localEndpoint, None)
    assertEquals(DynamoDbConfig(None, "eu-central-1").localEndpoint, None)

package resalemarket.orders

import munit.CatsEffectSuite
import resalemarket.common.config.ConfigLoader

class ConfigSuite extends CatsEffectSuite:
  test("application.conf loads"):
    ConfigLoader.load[OrdersConfig].map(c => assertEquals(c.db.user, "orders_svc"))

  test("the tuned defaults from the load tests are in place (ADR 0009)"):
    ConfigLoader.load[OrdersConfig].map { c =>
      assertEquals(c.db.backgroundPoolSize, 10, "saga and relay get their own pool")
      assertEquals(c.http.maxConnections, 4096, "a flash sale holds thousands of polling connections")
    }

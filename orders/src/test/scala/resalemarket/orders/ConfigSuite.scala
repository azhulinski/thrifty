package resalemarket.orders

import munit.CatsEffectSuite
import resalemarket.common.config.ConfigLoader

class ConfigSuite extends CatsEffectSuite:
  test("application.conf loads"):
    ConfigLoader.load[OrdersConfig].map(c => assertEquals(c.db.user, "orders_svc"))

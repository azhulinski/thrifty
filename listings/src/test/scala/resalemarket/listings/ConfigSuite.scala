package resalemarket.listings

import munit.CatsEffectSuite
import resalemarket.common.config.ConfigLoader

class ConfigSuite extends CatsEffectSuite:
  test("application.conf loads"):
    ConfigLoader.load[ListingsConfig].map(c => assertEquals(c.db.user, "listings_svc"))

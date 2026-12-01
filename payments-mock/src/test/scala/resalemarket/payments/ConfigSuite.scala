package resalemarket.payments

import munit.CatsEffectSuite
import resalemarket.common.config.ConfigLoader

class ConfigSuite extends CatsEffectSuite:
  test("application.conf loads"):
    ConfigLoader.load[PaymentsConfig].map(c => assertEquals(c.http.port, 8083))

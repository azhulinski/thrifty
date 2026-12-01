package resalemarket.common.config

import cats.effect.IO
import pureconfig.{ConfigReader, ConfigSource}
import pureconfig.error.ConfigReaderException

import scala.reflect.ClassTag

object ConfigLoader:

  def load[A: ConfigReader: ClassTag]: IO[A] =
    IO.blocking(ConfigSource.default.load[A]).flatMap {
      case Right(cfg)    => IO.pure(cfg)
      case Left(failure) => IO.raiseError(ConfigReaderException[A](failure))
    }

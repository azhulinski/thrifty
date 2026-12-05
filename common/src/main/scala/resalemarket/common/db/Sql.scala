package resalemarket.common.db

import doobie.Fragment

object Sql:

  private val Identifier = "[a-z_][a-z0-9_]*".r

  /** A table name from configuration, spliced into SQL: only plain lowercase identifiers are accepted. */
  def ident(name: String): Fragment =
    require(Identifier.matches(name), s"invalid table name: $name")
    Fragment.const(name)

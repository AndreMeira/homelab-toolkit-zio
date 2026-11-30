package homelab.postgres


import homelab.common.error.ApplicationError.TransientError
import homelab.postgres.TransactionError.{ Conflict, Failed }
import zio.test.*

import java.sql.SQLException


object TransactionErrorSpec extends ZIOSpecDefault:
  import Support.*

  def spec = suite("TransactionError.from")(
    test("serialization failure (40001) → a transient Conflict") {
      val error = TransactionError.from(sqlError("40001"))
      assertTrue(error.isInstanceOf[Conflict], error.isInstanceOf[TransientError])
    },
    test("deadlock (40P01) → a transient Conflict") {
      assertTrue(TransactionError.from(sqlError("40P01")).isInstanceOf[Conflict])
    },
    test("a unique violation (23505) → a plain, non-transient Failed") {
      val error = TransactionError.from(sqlError("23505"))
      assertTrue(error.isInstanceOf[Failed], !error.isInstanceOf[TransientError])
    },
    test("a non-SQL failure → a plain Failed") {
      assertTrue(TransactionError.from(new RuntimeException("nope")).isInstanceOf[Failed])
    },
    test("a SQLException wrapped deeper in the cause chain is still classified") {
      val wrapped = new RuntimeException("wrapper", sqlError("40001"))
      assertTrue(TransactionError.from(wrapped).isInstanceOf[Conflict])
    },
  )

  /** A driver error carrying a chosen SQL state. */
  private object Support {

    def sqlError(state: String): SQLException = new SQLException("boom", state)
  }

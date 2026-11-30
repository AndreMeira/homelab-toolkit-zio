package homelab.postgres


import com.augustnagro.magnum.{ DbTx, MagnumInterop }
import homelab.common.database.Database
import zio.*

import java.sql.Connection
import java.time.Instant


/**
 * A Postgres transaction wrapping a JDBC connection. Exposes a Magnum `DbTx` for running queries plus
 * commit/rollback hooks driven by [[PostgresDatabase]]. It is the `Tx` tag repositories require in their
 * environment — [[PostgresDatabase.transaction]] is the only thing that supplies it.
 *
 * @param connection the checked-out JDBC connection this transaction runs on
 */
final class PostgresTransaction(val connection: Connection) extends Database.Transaction:

  /**
   * The Magnum transaction handle bound to this connection.
   *
   * @return a `DbTx` over [[connection]], for running `sql"..."` queries
   */
  def dbTx: DbTx = MagnumInterop.makeDbTx(connection)

  /**
   * Commit the underlying connection.
   *
   * @return noop; fails with a [[TransactionError]] if the commit fails: [[TransactionError.Conflict]] on a serialization failure or a deadlock, [[TransactionError.Failed]] otherwise
   */
  def commit: IO[TransactionError, Unit] = ZIO
    .attemptBlocking(connection.commit())
    .mapError(TransactionError.from)

  /**
   * Roll the underlying connection back.
   *
   * @return noop; fails with a [[TransactionError]] if the rollback fails
   */
  def rollback: IO[TransactionError, Unit] = ZIO
    .attemptBlocking(connection.rollback())
    .mapError(TransactionError.from)


object PostgresTransaction:

  /**
   * Runs a Magnum action against the [[PostgresTransaction]] in the environment. A repository calls these
   * with a `DbTx ?=> A` block; the given `DbTx` satisfies Magnum's `using DbCon` so `sql"...".query/update
   * .run()` resolve, and the blocking JDBC call is lifted with `ZIO.attemptBlocking`.
   */
  object Transactional:

    /**
     * Run `action` against the transaction's `DbTx`.
     *
     * @tparam A the value the action produces
     * @param action the Magnum query, as a context function over the transaction's `DbTx`
     * @return the query result; requires the [[PostgresTransaction]] and fails with a [[TransactionError]] if the statement fails
     */
    def apply[A](action: DbTx ?=> A): ZIO[PostgresTransaction, TransactionError, A] =
      ZIO.serviceWithZIO[PostgresTransaction]: tx =>
        ZIO.attemptBlocking(action(using tx.dbTx)).mapError(TransactionError.from)

    /**
     * Run `action` against the transaction's `DbTx`, supplying the current instant — for rows stamped with
     * a single consistent `now`.
     *
     * @tparam A the value the action produces
     * @param action the Magnum query, as a context function over the transaction's `DbTx` and the current instant
     * @return the query result; requires the [[PostgresTransaction]] and fails with a [[TransactionError]] if the statement fails
     */
    def withTime[A](action: DbTx ?=> Instant => A): ZIO[PostgresTransaction, TransactionError, A] =
      ZIO.serviceWithZIO[PostgresTransaction]: tx =>
        Clock.instant.flatMap: now =>
          ZIO.attemptBlocking(action(using tx.dbTx)(now)).mapError(TransactionError.from)

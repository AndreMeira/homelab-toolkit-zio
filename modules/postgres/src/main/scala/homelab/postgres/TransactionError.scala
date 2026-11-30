package homelab.postgres


import homelab.common.error.ApplicationError.{ AdapterError, NetworkError, PersistenceError, TransientError }

import java.sql.SQLException


/**
 * What a [[PostgresTransaction]] can fail with: a connection that could not be checked out, a statement, commit or
 * rollback that failed, or one that rolled back on a conflict and can be re-run. The adapter's own error, so a
 * driver's `Throwable` never reaches a business signature; the categories a caller acts on (`TransientError`,
 * `NetworkError`) are on the concrete cases.
 */
trait TransactionError extends AdapterError


object TransactionError:

  /** A pooled connection couldn't be checked out — transient (pool exhaustion, DB briefly unavailable). */
  final case class Unavailable(cause: Throwable) extends TransactionError, PersistenceError, NetworkError, TransientError:
    override def message: String = s"could not establish a database connection: ${cause.getMessage}"

  /** A statement, commit, or rollback failed for a non-retryable reason (constraint, syntax, …). */
  final case class Failed(cause: Throwable) extends TransactionError, PersistenceError:
    override def message: String = s"database transaction failed: ${cause.getMessage}"

  /** A statement rolled back on a transient conflict (serialization failure / deadlock) — safe to retry. */
  final case class Conflict(cause: Throwable) extends TransactionError, PersistenceError, TransientError:
    override def message: String = s"database transaction conflict: ${cause.getMessage}"

  /** SQLSTATEs whose transaction rolled back for a transient reason and can be re-run as a whole. */
  private val retryable = Set("40001", "40P01") // serialization_failure, deadlock_detected

  /**
   * Classify a database failure: a transient [[Conflict]] for a serialization failure or a deadlock (the whole
   * transaction is then safe to retry), otherwise a plain [[Failed]].
   *
   * @param cause the failure thrown while running, committing, or rolling back the transaction
   * @return the matching error
   */
  def from(cause: Throwable): TransactionError =
    if sqlState(cause).exists(retryable) then Conflict(cause) else Failed(cause)

  /**
   * The SQLSTATE of the first `java.sql.SQLException` in `cause`'s cause-chain, if any.
   *
   * @param cause the throwable, possibly wrapping a `SQLException`, to inspect
   * @return the SQLSTATE code, or `None` when the chain carries no `SQLException` with a state
   */
  @annotation.tailrec
  private def sqlState(cause: Throwable): Option[String] = cause match
    case sql: SQLException if sql.getSQLState != null => Some(sql.getSQLState)
    case _                                            =>
      cause.getCause match
        case null                  => None
        case next if next eq cause => None
        case next                  => sqlState(next)

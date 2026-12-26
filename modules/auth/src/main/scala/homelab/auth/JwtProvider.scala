package homelab.auth


import homelab.common.error.ApplicationError
import homelab.common.types.SignedToken
import zio.*


/**
 * The port for this service's own credential: the token it presents when it calls another service.
 *
 * This is the outbound side of authentication. The token is ours, so a provider reads or caches it without
 * verifying it; checking a token someone else presents is [[TokenVerifier]]'s job. In a pod, the token is the
 * projected service-account token ([[ProjectedTokenProvider]]), usually behind a [[CachedTokenProvider]].
 */
trait JwtProvider:

  /**
   * A token for this service, current at the time of the call. Call it for each request rather than holding
   * the result: the token expires and is rotated.
   *
   * @return the token; aborts with an `AdapterError` when it can't be read or decoded
   */
  def get: IO[ApplicationError.AdapterError, SignedToken]

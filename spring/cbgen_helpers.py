import importlib.metadata
import random
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from threading import Timer
from time import sleep, time
from typing import Callable, Optional, Union
from urllib import parse

from decorator import decorator
from requests import HTTPError

from logger import logger
from perfrunner.helpers.jwt_auth import JWTIssuer
from perfrunner.helpers.x509 import SSLCertificate

sdk_major_version = int(importlib.metadata.version("couchbase")[0])

if sdk_major_version == 2:
    from couchbase.exceptions import CouchbaseError, TemporaryFailError
elif sdk_major_version >= 3:
    from couchbase.exceptions import CouchbaseException as CouchbaseError
    from couchbase.exceptions import TemporaryFailException as TemporaryFailError

# Only SDK 4.6.0 and later have it.
JwtAuthenticator = None

# These moved between SDK 3 and SDK 4, so import them per SDK version.
if sdk_major_version == 3:
    from couchbase.auth import CertAuthenticator as CertificateAuthenticator
    from couchbase.cluster import ClusterOptions, ClusterTimeoutOptions
    from couchbase_core.cluster import PasswordAuthenticator
elif sdk_major_version >= 4:
    from couchbase.auth import CertificateAuthenticator, PasswordAuthenticator
    from couchbase.options import ClusterOptions, ClusterTimeoutOptions

    try:
        from couchbase.auth import JwtAuthenticator
    except ImportError:
        pass


ClientError = Union[CouchbaseError, HTTPError]


class ErrorTracker:

    MSG = 'Function: {}, error: {}'

    QUIET_PERIOD = 10  # 10 seconds

    def __init__(self):
        self.errors = defaultdict(int)

    def track(self, method: str, exc: ClientError):
        if type(exc) not in self.errors:
            self.warn(method, exc)  # Always warn upon the first occurrence
            self.check_later(method, exc)
        self.incr(exc)

    def incr(self, exc: ClientError):
        self.errors[type(exc)] += 1

    def reset(self, exc: ClientError):
        self.errors[type(exc)] = 0

    def check_later(self, method: str, exc: ClientError):
        timer = Timer(self.QUIET_PERIOD, self.maybe_warn, args=[method, exc])
        timer.daemon = True
        timer.start()

    def warn(self, method: str, exc: ClientError, count: int = 0):
        message = self.MSG.format(method, exc)
        if isinstance(exc, HTTPError):
            message += f", response text: {exc.response.text}"
        if count:
            message += f", repeated {count} times"
        logger.warning(message)

    def maybe_warn(self, method: str, exc: ClientError):
        count = self.errors[type(exc)]
        if count > 1:
            self.reset(exc)
            self.warn(method, exc, count)
            self.check_later(method, exc)
        else:  # Not repeated, hence stop tracking it
            self.errors.pop(type(exc))


error_tracker = ErrorTracker()


class QueryFailureTracker:
    """Passive per-worker counter for N1QL query failures during an access phase.

    Accumulates per-reason counts inside a single worker process. Call
    log_summary() at worker shutdown to emit a consolidated failure report.
    Does not affect KPI calculation or reservoir sampling.
    """

    MAX_MSG_LEN = 120
    MAX_STMT_LEN = 80

    def __init__(self):
        self.total = 0
        self.by_reason: dict = defaultdict(int)

    def track(self, exc: ClientError, statement: str = '') -> None:
        self.total += 1
        key = (type(exc).__name__, str(exc)[:self.MAX_MSG_LEN], statement[:self.MAX_STMT_LEN])
        self.by_reason[key] += 1

    def log_summary(self, worker_id: int) -> None:
        if not self.total:
            return
        lines = [
            f"N1QL query failure summary for query-worker-{worker_id}: {self.total} failed call(s)"
        ]
        for (exc_type, msg, stmt_hint), count in sorted(
                self.by_reason.items(), key=lambda kv: -kv[1]):
            hint = f" [stmt: {stmt_hint}]" if stmt_hint else ""
            lines.append(f"  {count} x {exc_type} — {msg}{hint}")
        logger.warning("\n".join(lines))


query_failure_tracker = QueryFailureTracker()


def _extract_n1ql_statement(decorated_args: tuple) -> str:
    """Return a short statement hint from n1ql_query decorated call args.

    Handles SDK 2 (N1QLQuery object with .statement attr) and SDK 3/4
    (plain string). decorated_args[0] is the CBGen instance;
    decorated_args[1] is the query argument.
    """
    if len(decorated_args) < 2:
        return ''
    query_arg = decorated_args[1]
    if isinstance(query_arg, str):
        return query_arg[:80]
    stmt = getattr(query_arg, 'statement', None)
    if stmt:
        return str(stmt)[:80]
    return ''


@decorator
def quiet(method: Callable, *args, **kwargs):
    try:
        return method(*args, **kwargs)
    except CouchbaseError as e:
        error_tracker.track(method.__name__, e)
        if method.__name__ == 'n1ql_query':
            query_failure_tracker.track(e, _extract_n1ql_statement(args))
    except HTTPError as e:
        error_tracker.track(method.__name__, e)
        if method.__name__ == 'n1ql_query':
            query_failure_tracker.track(e, _extract_n1ql_statement(args))


@decorator
def backoff(method: Callable, *args, **kwargs):
    retry_delay = 0.1  # Start with 100 ms
    while True:
        try:
            return method(*args, **kwargs)
        except TemporaryFailError:
            sleep(retry_delay)
            # Increase exponentially with jitter
            retry_delay *= 1 + 0.1 * random.random()


@decorator
def timeit(method: Callable, *args, **kwargs) -> float:
    t0 = time()
    method(*args, **kwargs)
    return time() - t0


@decorator
def time_all(method: Callable, *args, **kwargs):
    # Needs to be tidied, includes backoff+quiet functions, to be reduced to a smaller decorator.
    try:
        retry_delay = 0.1
        has_retried = False
        start_time = time()
        while True:
            try:
                t0 = time()
                method(*args, **kwargs)
                t1 = time()
                if has_retried:
                    ret_pair = (t1 - t0, t1 - start_time)
                    return ret_pair
                else:
                    ret_pair = (t1 - t0, t1 - t0)
                    return ret_pair
            except TemporaryFailError:
                has_retried = True
                sleep(retry_delay)
                retry_delay *= 1 + 0.1 * random.random()
    except CouchbaseError as e:
        error_tracker.track(method.__name__, e)
    except HTTPError as e:
        error_tracker.track(method.__name__, e)


def cluster_args(
    kv_timeout: int,
    query_timeout: Optional[int] = None,
    enable_tracing: Optional[bool] = None,
    **kwargs,
) -> tuple[str, "ClusterOptions"]:
    """Return the connection string and options a `Cluster` or `TxCluster` is built from.

    `kwargs` are the keyword arguments of the `CBGen` constructors: `host`, `username`,
    `password`, `ssl_mode` and `connstr_params`. Timeouts are in seconds, and `enable_tracing`
    only has an effect on SDK 4, where leaving it out keeps the SDK default.

    With `ssl_mode = auth` the connection authenticates with the client certificate this run
    generated, and trusts the CA that signed the cluster's certificates. The other TLS modes
    authenticate with a password, and trust the cluster's CA bundle downloaded to `root.pem`.
    `ssl_mode = jwt` trusts that same CA bundle, and authenticates with one of this run's tokens.
    """
    scheme = "couchbase"
    cert_path = None
    connstr_params = kwargs.get("connstr_params", {})
    ssl_mode = kwargs.get("ssl_mode", "none")
    if ssl_mode in ["data", "n2n", "capella"]:
        scheme = "couchbases"
        if ssl_mode in ["capella"]:
            connstr_params.update({"ssl": "no_verify"})
        else:
            cert_path = "root.pem"
        connstr_params.update({"sasl_mech_force": "PLAIN"})
    elif ssl_mode in ["auth", "jwt"]:
        scheme = "couchbases"

    extra = {
        # For large capella clusters with many spring workers starting at once, systemd-resolved
        # can get overwhelmed and DNS SRV resolution can exceed default 250ms timeout
        "dns_srv_timeout": timedelta(seconds=10)
    }
    if enable_tracing is not None:
        extra["enable_tracing"] = enable_tracing
    if ssl_mode == "jwt":
        if JwtAuthenticator is None:
            raise RuntimeError(
                "ssl_mode = jwt needs Python SDK 4.6.0 or later "
                f"(installed: {importlib.metadata.version('couchbase')}). "
                "Set python_client in the [clients] section of the test."
            )
        # The first token a workload would not have replaced yet. No SASL mechanism is forced:
        # the SDK picks OAUTHBEARER for a token.
        usable_from = time() + JWTIssuer.REFRESH_MARGIN
        tokens = [token for expiry, token in JWTIssuer.read_tokens() if expiry > usable_from]
        if not tokens:
            raise RuntimeError(f"Every token in {JWTIssuer.TOKENS_PATH} has expired")
        authenticator = JwtAuthenticator(tokens[0])
        extra["trust_store_path"] = "root.pem"
    elif ssl_mode == "auth":
        authenticator = CertificateAuthenticator(
            cert_path=SSLCertificate.CLIENT_CERT_PATH,
            key_path=SSLCertificate.CLIENT_KEY_PATH,
            trust_store_path=SSLCertificate.CA_CERT_PATH,
        )
    else:
        authenticator = PasswordAuthenticator(
            kwargs["username"], kwargs["password"], cert_path=cert_path
        )

    timeouts = {"kv_timeout": timedelta(seconds=kv_timeout)}
    if query_timeout:
        timeouts["query_timeout"] = timedelta(seconds=query_timeout)

    host = kwargs.get("host", "localhost")
    connection_string = f"{scheme}://{host}?{parse.urlencode(connstr_params)}"
    options = ClusterOptions(
        authenticator, timeout_options=ClusterTimeoutOptions(**timeouts), **extra
    )
    return connection_string, options


def schedule_jwt_refresh(
    cluster, authenticator: "JwtAuthenticator", delay: Optional[float] = None
):
    """Switch `cluster` to the next token shortly before the one `authenticator` holds expires."""
    expiry = JWTIssuer.expiry(authenticator.as_dict()["jwt_token"])

    def refresh():
        try:
            later_tokens = [(exp, token) for exp, token in JWTIssuer.read_tokens() if exp > expiry]
            if not later_tokens:
                raise RuntimeError(f"No token in {JWTIssuer.TOKENS_PATH} outlives the one in use")
            next_expiry, next_token = later_tokens[0]
            next_authenticator = JwtAuthenticator(next_token)
            cluster.set_authenticator(next_authenticator)
        except Exception as e:
            error_tracker.track("set_authenticator", e)
            # The token in use is unchanged, so retry soon rather than at the next token's expiry.
            schedule_jwt_refresh(cluster, authenticator, JWTIssuer.REFRESH_RETRY_DELAY)
        else:
            expires_at = datetime.fromtimestamp(next_expiry, timezone.utc)
            logger.info(f"Switched to a JWT that expires at {expires_at:%H:%M:%S} UTC")
            schedule_jwt_refresh(cluster, next_authenticator)

    if delay is None:
        delay = expiry - JWTIssuer.REFRESH_MARGIN - time()
    timer = Timer(delay, refresh)
    timer.daemon = True
    timer.start()

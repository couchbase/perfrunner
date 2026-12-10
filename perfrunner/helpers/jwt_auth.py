"""JWT material for `ssl_mode = jwt` workloads.

The cluster setup step generates the issuer key and registers the issuer with the cluster;
the test step signs the tokens the workload workers authenticate with.
"""

import base64
import datetime
import hashlib
import json
import os
import time

from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import padding
from cryptography.hazmat.primitives.asymmetric.rsa import RSAPrivateKey, generate_private_key

from logger import logger
from perfrunner.helpers.x509 import SSLCertificate


def _b64url(data: bytes) -> bytes:
    """Base64url without padding, as JWS requires."""
    return base64.urlsafe_b64encode(data).rstrip(b"=")


class JWTIssuer:
    """Stand-in identity provider: an RSA key pair, its `/settings/jwt` issuer and its tokens.

    The cluster gets only the public key, as a JWKS it fetches or as PEM, so the issuer holds
    no shared secret.
    """

    INBOX = SSLCertificate.INBOX

    NAME = "perfrunner"  # Must match the token's `iss` claim
    AUDIENCE = "couchbase"
    ALGORITHM = "RS256"
    KEY_SIZE = 2048
    USERNAME = "perfrunner-jwt"  # The token's `sub`, an external user

    # How long before a token expires a workload switches to the next one, and how soon it
    # tries again if that fails.
    REFRESH_MARGIN = 30  # seconds
    REFRESH_RETRY_DELAY = 5  # seconds

    MIN_PYTHON_SDK = (4, 6, 0)  # The first with JwtAuthenticator, which spring logs in with

    PRIVATE_KEY_FILENAME = "jwt_issuer.key"
    JWKS_FILENAME = "jwks.json"
    TOKENS_FILENAME = "jwt_tokens"

    PRIVATE_KEY_PATH = f"{INBOX}/{PRIVATE_KEY_FILENAME}"
    JWKS_PATH = f"{INBOX}/{JWKS_FILENAME}"
    TOKENS_PATH = f"{INBOX}/{TOKENS_FILENAME}"

    # Every node serves the JWKS to itself: the cluster accepts plain HTTP only from localhost.
    JWKS_PORT = 8765
    JWKS_URI = f"http://127.0.0.1:{JWKS_PORT}/{JWKS_FILENAME}"

    def __init__(self, output_dir: str = INBOX):
        self.output_dir = output_dir
        self._key = None

    def path(self, filename: str) -> str:
        return os.path.join(self.output_dir, filename)

    def generate_key(self) -> str:
        """Generate the issuer's private key, replacing any previous one, and return its path."""
        key = generate_private_key(public_exponent=65537, key_size=self.KEY_SIZE)
        filepath = self._store_file(
            self.path(self.PRIVATE_KEY_FILENAME),
            key.private_bytes(
                encoding=serialization.Encoding.PEM,
                format=serialization.PrivateFormat.TraditionalOpenSSL,
                encryption_algorithm=serialization.NoEncryption(),
            ),
        )
        self._key = key
        # Tokens signed with the previous key are no longer accepted.
        if os.path.exists(self.path(self.TOKENS_FILENAME)):
            os.remove(self.path(self.TOKENS_FILENAME))
        logger.info(f"Generated JWT issuer key in {os.path.abspath(self.output_dir)}")
        return filepath

    def public_key_pem(self) -> str:
        """Return the public half of the issuer's key in PEM format."""
        return (
            self._load_key()
            .public_key()
            .public_bytes(
                encoding=serialization.Encoding.PEM,
                format=serialization.PublicFormat.SubjectPublicKeyInfo,
            )
            .decode()
        )

    def key_id(self) -> str:
        """Return the `kid` that ties a token to the issuer's key in the JWKS."""
        public_der = self._load_key().public_key().public_bytes(
            encoding=serialization.Encoding.DER,
            format=serialization.PublicFormat.SubjectPublicKeyInfo,
        )
        return _b64url(hashlib.sha256(public_der).digest()).decode()

    def generate_jwks(self) -> str:
        """Store the issuer's public key as a JWKS and return its path."""
        numbers = self._load_key().public_key().public_numbers()
        jwk = {
            "kty": "RSA",
            "use": "sig",
            "alg": self.ALGORITHM,
            "kid": self.key_id(),
            "n": self._b64url_uint(numbers.n),
            "e": self._b64url_uint(numbers.e),
        }
        return self._store_file(
            self.path(self.JWKS_FILENAME), json.dumps({"keys": [jwk]}).encode(), 0o644
        )

    def settings(self, public_key_source: str) -> dict:
        """Return the body of `PUT /settings/jwt` that makes the cluster trust this issuer."""
        issuer = {
            "name": self.NAME,
            "signingAlgorithm": self.ALGORITHM,
            "audClaim": "aud",
            "audienceHandling": "any",
            "audiences": [self.AUDIENCE],
            "subClaim": "sub",
            "publicKeySource": public_key_source,
            "jitProvisioning": False,
        }
        if public_key_source == "pem":
            issuer["publicKey"] = self.public_key_pem()
        else:
            issuer["jwksUri"] = self.JWKS_URI
        return {"enabled": True, "issuers": [issuer]}

    def generate_tokens(self, lifetime: int, duration: int, username: str = USERNAME) -> str:
        """Sign the tokens a workload of `duration` seconds needs and return their path."""
        issued_at = int(time.time())
        filepath = self.path(self.TOKENS_FILENAME)
        # Each expires `lifetime` after the previous one; a spare covers the workload's start-up.
        count = duration // lifetime + 2
        if os.path.exists(filepath):
            # A phase still running refreshes from this file, so it must not end any sooner.
            previous_end = max(expiry for expiry, _ in self.read_tokens(filepath))
            count = max(count, -(-(previous_end - issued_at) // lifetime))
        expiries = [issued_at + lifetime * n for n in range(1, count + 1)]
        tokens = [self.sign(expires_at, username) for expires_at in expiries]
        self._store_file(filepath, "\n".join(tokens).encode())
        # Only the claims are logged: the tokens themselves are credentials.
        last_expiry = datetime.datetime.fromtimestamp(expiries[-1], datetime.timezone.utc)
        logger.info(
            f"Generated {len(tokens)} JWT(s): iss={self.NAME}, sub={username}, "
            f"aud={self.AUDIENCE}, lifetime {lifetime}s, last valid until "
            f"{last_expiry:%Y-%m-%d %H:%M} UTC"
        )
        return filepath

    @staticmethod
    def expiry(token: str) -> int:
        """Return the `exp` claim of `token`."""
        claims = token.split(".")[1]
        return json.loads(base64.urlsafe_b64decode(claims + "=" * (-len(claims) % 4)))["exp"]

    @classmethod
    def read_tokens(cls, filepath: str = TOKENS_PATH) -> list[tuple[int, str]]:
        """Return the (expiry, token) pairs a workload authenticates with, earliest expiry first."""
        with open(filepath) as file:
            return sorted((cls.expiry(token), token) for token in file.read().split())

    def sign(self, expires_at: int, username: str = USERNAME) -> str:
        """Return a token for `username` that expires at the Unix time `expires_at`."""
        header = {"alg": self.ALGORITHM, "typ": "JWT", "kid": self.key_id()}
        claims = {
            "iss": self.NAME,
            "sub": username,
            "aud": self.AUDIENCE,
            "iat": int(time.time()),
            "exp": expires_at,
        }
        signing_input = b".".join(
            _b64url(json.dumps(part, separators=(",", ":")).encode()) for part in (header, claims)
        )
        signature = self._load_key().sign(signing_input, padding.PKCS1v15(), hashes.SHA256())
        return (signing_input + b"." + _b64url(signature)).decode()

    def _load_key(self) -> RSAPrivateKey:
        if self._key is None:
            with open(self.path(self.PRIVATE_KEY_FILENAME), "rb") as file:
                self._key = serialization.load_pem_private_key(file.read(), password=None)
        return self._key

    @staticmethod
    def _b64url_uint(value: int) -> str:
        return _b64url(value.to_bytes((value.bit_length() + 7) // 8, "big")).decode()

    def _store_file(self, filepath: str, file_bytes: bytes, mode: int = 0o600) -> str:
        """Write a file atomically, readable by the owner only unless `mode` says otherwise."""
        os.makedirs(os.path.dirname(filepath) or ".", exist_ok=True)
        partial = f"{filepath}.partial"
        with os.fdopen(os.open(partial, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, mode), "wb") as f:
            os.fchmod(f.fileno(), mode)
            f.write(file_bytes)
        os.replace(partial, filepath)
        return filepath

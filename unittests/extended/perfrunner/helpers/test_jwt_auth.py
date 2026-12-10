"""JWTIssuer key, JWKS and token generation.

Every test writes to a temporary directory and checks the tokens with the public key alone,
the way the cluster does.
"""

import base64
import json
import tempfile
import time
from unittest import TestCase

from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import padding
from cryptography.hazmat.primitives.asymmetric.rsa import RSAPublicNumbers

from perfrunner.helpers.jwt_auth import JWTIssuer


def b64url_decode(data: str) -> bytes:
    return base64.urlsafe_b64decode(data + "=" * (-len(data) % 4))


class JWTIssuerTest(TestCase):
    """Coverage for the tokens a `ssl_mode = jwt` workload authenticates with.

    A token must verify against the key the cluster is given, and a regenerated token file
    must outlast the one it replaces.
    """

    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.issuer = JWTIssuer(output_dir=tmp.name)
        self.issuer.generate_key()

    def _verify(self, token: str, public_key):
        signing_input, signature = token.rsplit(".", 1)
        public_key.verify(
            b64url_decode(signature), signing_input.encode(), padding.PKCS1v15(), hashes.SHA256()
        )

    def _last_expiry(self) -> int:
        return JWTIssuer.read_tokens(self.issuer.path(JWTIssuer.TOKENS_FILENAME))[-1][0]

    def test_a_signed_token_verifies_against_the_jwks(self):
        token = self.issuer.sign(int(time.time()) + 600)
        with open(self.issuer.generate_jwks()) as file:
            (jwk,) = json.load(file)["keys"]
        public_key = RSAPublicNumbers(
            e=int.from_bytes(b64url_decode(jwk["e"]), "big"),
            n=int.from_bytes(b64url_decode(jwk["n"]), "big"),
        ).public_key()

        self._verify(token, public_key)
        self.assertEqual(json.loads(b64url_decode(token.split(".")[0]))["kid"], jwk["kid"])
        self.assertEqual(jwk["alg"], JWTIssuer.ALGORITHM)

    def test_a_signed_token_verifies_against_the_public_key_pem(self):
        token = self.issuer.sign(int(time.time()) + 600)
        public_key = serialization.load_pem_public_key(self.issuer.public_key_pem().encode())

        self._verify(token, public_key)

    def test_a_signed_token_carries_the_issuer_user_audience_and_expiry(self):
        expires_at = int(time.time()) + 600

        token = self.issuer.sign(expires_at)

        claims = json.loads(b64url_decode(token.split(".")[1]))
        self.assertEqual(claims["iss"], JWTIssuer.NAME)
        self.assertEqual(claims["sub"], JWTIssuer.USERNAME)
        self.assertEqual(claims["aud"], JWTIssuer.AUDIENCE)
        self.assertEqual(claims["exp"], expires_at)
        self.assertEqual(JWTIssuer.expiry(token), expires_at)

    def test_tokens_cover_the_workload_with_one_to_spare(self):
        before = int(time.time())

        tokens = JWTIssuer.read_tokens(self.issuer.generate_tokens(lifetime=300, duration=1200))

        self.assertEqual(len(tokens), 6)
        self.assertGreaterEqual(tokens[-1][0], before + 1200 + 300)
        expiries = [expiry for expiry, _ in tokens]
        self.assertEqual([b - a for a, b in zip(expiries, expiries[1:])], [300] * 5)

    def test_regenerated_tokens_never_end_earlier_than_the_file_they_replace(self):
        self.issuer.generate_tokens(lifetime=3600, duration=7200)
        previous_end = self._last_expiry()

        self.issuer.generate_tokens(lifetime=300, duration=60)

        self.assertGreaterEqual(self._last_expiry(), previous_end)

    def test_a_new_key_discards_the_tokens_of_the_previous_one(self):
        tokens_path = self.issuer.generate_tokens(lifetime=300, duration=60)

        self.issuer.generate_key()

        with self.assertRaises(FileNotFoundError):
            JWTIssuer.read_tokens(tokens_path)

    def test_settings_register_the_issuer_with_the_chosen_key_source(self):
        jwks = self.issuer.settings("jwks_uri")["issuers"][0]
        pem = self.issuer.settings("pem")["issuers"][0]

        self.assertEqual(jwks["jwksUri"], JWTIssuer.JWKS_URI)
        self.assertNotIn("publicKey", jwks)
        self.assertEqual(pem["publicKey"], self.issuer.public_key_pem())
        self.assertNotIn("jwksUri", pem)

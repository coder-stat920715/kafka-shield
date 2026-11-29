#!/usr/bin/env python3
"""Local-development JWT issuer (ADR-009). Not an identity provider: use a real IdP outside development.

Usage:  python3 scripts/dev-token.py ADMIN|OPERATOR|VIEWER [subject]
First run creates secrets/jwt-private.pem and secrets/jwt-public.pem (git-ignored).
Point the services at the public key:  export JWT_PUBLIC_KEY_PATH=$PWD/secrets/jwt-public.pem
Requires: pip install cryptography pyjwt
"""
import sys, time, pathlib
import jwt
from cryptography.hazmat.primitives.asymmetric import rsa
from cryptography.hazmat.primitives import serialization

root = pathlib.Path(__file__).resolve().parent.parent / "secrets"
priv, pub = root / "jwt-private.pem", root / "jwt-public.pem"
if not priv.exists():
    root.mkdir(exist_ok=True)
    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    priv.write_bytes(key.private_bytes(serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8,
                                       serialization.NoEncryption()))
    priv.chmod(0o600)
    pub.write_bytes(key.public_key().public_bytes(serialization.Encoding.PEM,
                                                  serialization.PublicFormat.SubjectPublicKeyInfo))
role = (sys.argv[1] if len(sys.argv) > 1 else "VIEWER").upper()
if role not in ("ADMIN", "OPERATOR", "VIEWER"):
    sys.exit("role must be ADMIN, OPERATOR or VIEWER")
subject = sys.argv[2] if len(sys.argv) > 2 else f"dev-{role.lower()}"
now = int(time.time())
print(jwt.encode({"sub": subject, "roles": [role], "iat": now, "exp": now + 8 * 3600},
                 priv.read_text(), algorithm="RS256"))

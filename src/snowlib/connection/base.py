"""Base connector class with shared profile and authentication logic."""

import os
from pathlib import Path
from typing import Any

import keyring
from cryptography.hazmat.backends import default_backend
from cryptography.hazmat.primitives import serialization
from pydantic import SecretStr

from snowlib.utils.connector import connector_version

from .profiles import load_profile

# Profile keys snowlib reads for itself; the connector does not know them and
# warns about each one.
SNOWLIB_PROFILE_KEYS = frozenset(
    {
        "private_key_passphrase_env",
        "use_keyring",
        "keyring_service",
        "keyring_username",
    }
)

# Connector 5 warns when this is unset because its default is changing to
# always logging out on close, which can end running async queries. True is
# the current behavior. Older connectors do not know the parameter.
KEEP_ALIVE_DETECTION = "enable_server_session_keep_alive_auto_detection"

# Connector 5 renamed the private key's passphrase and warns on the old name;
# connector 4 knows only the old one. These are parameter names, not secrets.
KEY_PASSWORD_BEFORE_5 = "private_key_file_pwd"  # nosec B105
KEY_PASSWORD = "private_key_password"  # nosec B105


def _connector_major_version() -> int:
    """Major version of the installed snowflake-connector-python"""
    return connector_version()[0]


class BaseConnector:
    """Base class for Snowflake connectors with TOML profile support and authentication handling"""

    def __init__(
        self,
        profile: str,
        config_path: str | Path | None = None,
        **kwargs: Any,
    ) -> None:
        """Initialize the connector with a configuration profile and optional parameter overrides"""
        self.password: str | None = None
        self.private_key: Any | None = None

        self._cfg: dict[str, Any] = load_profile(profile, path=config_path)
        self._cfg.update(kwargs)
        self._profile = profile
        self._process_auth()

    def _connector_args(self) -> dict[str, Any]:
        """Profile parameters to pass to the connector, without snowlib's own keys"""
        args = {k: v for k, v in self._cfg.items() if k not in SNOWLIB_PROFILE_KEYS}
        if _connector_major_version() >= 5:
            if KEEP_ALIVE_DETECTION not in args:
                args[KEEP_ALIVE_DETECTION] = True
            if KEY_PASSWORD_BEFORE_5 in args:
                passphrase = args.pop(KEY_PASSWORD_BEFORE_5)
                args.setdefault(KEY_PASSWORD, passphrase)
        return args

    def _process_auth(self) -> None:
        """Process authentication credentials from the profile for keypair or password authentication"""
        auth = self._cfg.get("authenticator", "").upper()

        if auth == "SNOWFLAKE_JWT":
            self._process_keypair_auth()
        elif "password" in self._cfg:
            self.password = self._cfg["password"]

    def _process_keypair_auth(self) -> None:
        """Process keypair authentication by loading and deserializing the private key with optional passphrase"""
        key_path, passphrase = self._get_key_details()

        if passphrase:
            self._cfg["private_key_file_pwd"] = passphrase.get_secret_value()

        try:
            with open(key_path, "rb") as key_file:
                p_key_bytes = key_file.read()

            self.private_key = serialization.load_pem_private_key(
                p_key_bytes,
                password=passphrase.get_secret_value().encode() if passphrase else None,
                backend=default_backend(),
            )
        except Exception as e:
            raise OSError(
                f"Failed to read or decrypt private key from {key_path}: {e}"
            ) from e

    def _get_key_details(self) -> tuple[Path, SecretStr | None]:
        """Validate key path and retrieve the private key passphrase from environment variable or keyring"""
        private_key_file = self._cfg.get("private_key_file")
        if not private_key_file:
            raise ValueError(
                "Keypair authentication requires 'private_key_file' in profile configuration"
            )

        key_path = Path(private_key_file).expanduser()

        # Only allow absolute paths or home directory expansion
        if not key_path.is_absolute():
            raise ValueError(
                f"Private key path must be absolute or use ~ for home directory. Got: {private_key_file}"
            )

        if not key_path.exists():
            raise FileNotFoundError(f"Private key file not found: {key_path}")

        # Passphrase retrieval logic
        passphrase: SecretStr | None = None

        passphrase_env_var = self._cfg.get("private_key_passphrase_env")
        if passphrase_env_var:
            env_pass = os.environ.get(passphrase_env_var)
            if env_pass:
                passphrase = SecretStr(env_pass)

        use_keyring = self._cfg.get("use_keyring", False)
        keyring_service = self._cfg.get("keyring_service", f"snowlib.{self._profile}")
        keyring_username = self._cfg.get("keyring_username", self._cfg.get("user"))

        if not passphrase and use_keyring:
            if not keyring_username:
                raise ValueError(
                    "Keyring usage requires 'user' in profile or 'keyring_username' override."
                )

            keyring_pass = keyring.get_password(keyring_service, keyring_username)
            if keyring_pass:
                passphrase = SecretStr(keyring_pass)

        return key_path, passphrase

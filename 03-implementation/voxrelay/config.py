"""Validated local environment configuration for VoxRelay AI."""

from __future__ import annotations

import os
import pathlib
import re
from urllib.parse import urlparse

from pydantic import Field, SecretStr, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

LOOPBACK_HOSTS = frozenset({"127.0.0.1", "localhost", "::1"})
SAFE_IDENTIFIER_RE = re.compile(r"^[a-z][a-z0-9_]{0,62}$")
REPO_ROOT = pathlib.Path(__file__).resolve().parents[2]


def _validate_loopback_uri(value: SecretStr, *, allowed_schemes: tuple[str, ...], label: str) -> SecretStr:
    raw = value.get_secret_value().strip()
    if not raw:
        raise ValueError(f"{label} must not be empty")
    parsed = urlparse(raw)
    if parsed.scheme not in allowed_schemes:
        raise ValueError(f"{label} must use one of schemes {allowed_schemes}")
    if parsed.hostname not in LOOPBACK_HOSTS:
        raise ValueError(
            f"{label} must target loopback only ({sorted(LOOPBACK_HOSTS)}); remote targets are rejected"
        )
    if not parsed.port:
        raise ValueError(f"{label} must specify an explicit local port")
    return value


class Settings(BaseSettings):
    """Application settings loaded from environment / local gitignored .env."""

    model_config = SettingsConfigDict(
        env_file=str(REPO_ROOT / ".env"),
        env_file_encoding="utf-8",
        extra="ignore",
        case_sensitive=False,
    )

    database_url: SecretStr = Field(..., alias="DATABASE_URL")
    mongodb_uri: SecretStr = Field(..., alias="MONGODB_URI")
    pg_schema: str = Field(default="voxrelay", alias="VOXRELAY_PG_SCHEMA")
    mongo_db_name: str = Field(default="voxrelay", alias="VOXRELAY_MONGO_DB")

    mongo_timeout_ms: int = Field(default=3000, ge=250, le=10000)
    mongo_stage_timeout_ms: int = Field(default=2000, ge=250, le=5000)
    mongo_python_timeout_seconds: float = Field(default=3.0, gt=0.25, le=15.0)
    recovery_file_path: pathlib.Path = Field(
        default=REPO_ROOT / "03-implementation" / "var" / "mongo_recovery.jsonl"
    )

    google_api_key: SecretStr | None = Field(default=None, alias="GOOGLE_API_KEY")
    gemini_model: str = Field(default="gemini-3.5-flash-lite", alias="GEMINI_MODEL")
    embedding_model: str = Field(default="gemini-embedding-001", alias="EMBEDDING_MODEL")
    langsmith_api_key: SecretStr | None = Field(default=None, alias="LANGSMITH_API_KEY")
    langsmith_project: str | None = Field(default=None, alias="LANGSMITH_PROJECT")
    langsmith_tracing: bool = Field(default=False, alias="LANGSMITH_TRACING")
    live_enabled: bool = Field(default=False, alias="VOXRELAY_LIVE_ENABLED")

    timezone: str = Field(default="Asia/Kolkata")

    @field_validator("database_url")
    @classmethod
    def _check_database_url(cls, v: SecretStr) -> SecretStr:
        return _validate_loopback_uri(
            v,
            allowed_schemes=("postgresql", "postgres"),
            label="DATABASE_URL",
        )

    @field_validator("mongodb_uri")
    @classmethod
    def _check_mongodb_uri(cls, v: SecretStr) -> SecretStr:
        return _validate_loopback_uri(
            v,
            allowed_schemes=("mongodb",),
            label="MONGODB_URI",
        )

    @field_validator("pg_schema", "mongo_db_name")
    @classmethod
    def _check_identifier(cls, v: str) -> str:
        if not SAFE_IDENTIFIER_RE.match(v):
            raise ValueError(f"Invalid namespace identifier: {v!r}")
        return v

    @field_validator("gemini_model", "embedding_model", mode="before")
    @classmethod
    def _empty_model_defaults(cls, v: object, info: object) -> object:
        if isinstance(v, str) and not v.strip():
            field_name = getattr(info, "field_name", "")
            return "gemini-3.5-flash-lite" if field_name == "gemini_model" else "gemini-embedding-001"
        return v

    @field_validator("langsmith_tracing", "live_enabled", mode="before")
    @classmethod
    def _empty_bool_default(cls, v: object) -> object:
        if isinstance(v, str) and not v.strip():
            return False
        return v

    @property
    def tracing_enabled(self) -> bool:
        """Contract alias for langsmith_tracing (01-INFRASTRUCTURE.md §6)."""
        return self.langsmith_tracing

    @field_validator("google_api_key", "langsmith_api_key", "langsmith_project", mode="before")
    @classmethod
    def _empty_optional_none(cls, v: object) -> object:
        if isinstance(v, str) and not v.strip():
            return None
        return v

    def effective_google_api_key(self) -> SecretStr | None:
        """Return GOOGLE_API_KEY, falling back to optional GEMINI_API_KEY alias if present."""
        if self.google_api_key is not None:
            return self.google_api_key
        alias = os.environ.get("GEMINI_API_KEY", "").strip()
        return SecretStr(alias) if alias else None

    def pg_dsn(self) -> str:
        return self.database_url.get_secret_value()

    def mongo_dsn(self) -> str:
        return self.mongodb_uri.get_secret_value()

    def redacted_summary(self) -> dict[str, object]:
        """Return safe non-secret diagnostic configuration summary."""
        pg = urlparse(self.pg_dsn())
        mg = urlparse(self.mongo_dsn())
        return {
            "pg_host": pg.hostname,
            "pg_port": pg.port,
            "pg_schema": self.pg_schema,
            "mongo_host": mg.hostname,
            "mongo_port": mg.port,
            "mongo_db_name": self.mongo_db_name,
            "timezone": self.timezone,
            "google_api_key_set": self.effective_google_api_key() is not None,
            "live_enabled": self.live_enabled,
            "langsmith_tracing": self.langsmith_tracing,
            "tracing_enabled": self.tracing_enabled,
        }


def load_settings(*, env_file: pathlib.Path | str | None = None) -> Settings:
    """Load and validate Settings from environment and optional local .env file."""
    if env_file is not None:
        return Settings(_env_file=str(env_file))  # type: ignore[call-arg]
    return Settings()  # type: ignore[call-arg]

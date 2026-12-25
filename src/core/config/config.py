import os
import tomllib
from pathlib import Path
from typing import Any, ClassVar

from pydantic import BaseModel, Field
from pydantic_settings import BaseSettings, PydanticBaseSettingsSource, SettingsConfigDict

BASE_DIR = Path(__file__).resolve().parents[3]


class ServiceConfig(BaseModel):
    version: ClassVar[str] = tomllib.loads(
        (BASE_DIR / "pyproject.toml").read_text(encoding="utf-8")
    )["project"]["version"]
    http_timeout: float = Field(default=3, gt=0)
    allowed_origins: tuple[str, ...] = ("http://localhost", "https://localhost")
    host: str = "0.0.0.0"
    port: int = 8009
    otlp_endpoint: str | None = None


class RabbitMQConfig(BaseModel):
    rabbitmq_url: str = ""
    timeout: float = 3.0
    retry_delay: float = 2.0
    unbind_delay: float = 20.0
    prefetch_count: int = Field(default=8, ge=1)
    queue_max_messages: int = Field(default=1000, ge=1)
    queue_max_bytes: int = Field(default=4 * 1024 * 1024, ge=1)
    queue_message_ttl_ms: int = Field(default=30_000, ge=1)


class DragonflyConfig(BaseModel):
    redis_url: str = ""
    timeout: float = 2.0


class AuthConfig(BaseModel):
    jwks_url: str = ""
    auth_url: str = ""
    client_id: str = ""
    client_secret: str = ""
    issuer: str = "auth"
    audience: str = "aiip"
    jwks_timeout: float = 2.0


class ProjectsConfig(BaseModel):
    projects_url: str = ""


class IncidentsConfig(BaseModel):
    incidents_url: str = ""
    timeout: float = 3.0


class SocketConfig(BaseModel):
    sender_shutdown_timeout: float = 2.0
    lease_check_interval: float = 5.0


class Config(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="REALTIME_", env_nested_delimiter="__")

    service: ServiceConfig = ServiceConfig()
    rabbitmq: RabbitMQConfig = RabbitMQConfig()
    dragonfly: DragonflyConfig = DragonflyConfig()
    auth: AuthConfig = AuthConfig()
    projects: ProjectsConfig = ProjectsConfig()
    incidents: IncidentsConfig = IncidentsConfig()
    socket: SocketConfig = SocketConfig()

    def check_required(self) -> None:
        required = {
            "rabbitmq_url": self.rabbitmq.rabbitmq_url,
            "redis_url": self.dragonfly.redis_url,
            "jwks_url": self.auth.jwks_url,
            "auth_url": self.auth.auth_url,
            "projects_url": self.projects.projects_url,
            "incidents_url": self.incidents.incidents_url,
            "client_id": self.auth.client_id,
            "client_secret": self.auth.client_secret,
        }
        missing = [key for key, value in required.items() if not value]
        if missing:
            raise ValueError(f"missing settings: {', '.join(missing)}")

    @classmethod
    def settings_customise_sources(
        cls,
        settings_cls: type[BaseSettings],
        init_settings: PydanticBaseSettingsSource,
        env_settings: PydanticBaseSettingsSource,
        dotenv_settings: PydanticBaseSettingsSource,
        file_secret_settings: PydanticBaseSettingsSource,
    ) -> tuple[Any, ...]:
        return init_settings, env_settings, cls._legacy_environment, cls._toml

    @staticmethod
    def _legacy_environment() -> dict[str, Any]:
        def section(*names: str) -> dict[str, str | list[str]]:
            return {
                name: value.split(",") if name == "allowed_origins" else value
                for name in names
                if (value := os.environ.get(f"REALTIME_{name.upper()}")) is not None
            }

        return {
            "service": section("allowed_origins", "host", "port", "otlp_endpoint"),
            "rabbitmq": section("rabbitmq_url"),
            "dragonfly": section("redis_url"),
            "auth": section(
                "jwks_url", "auth_url", "client_id", "client_secret", "issuer", "audience"
            ),
            "projects": section("projects_url"),
            "incidents": section("incidents_url"),
        }

    @classmethod
    def _toml(cls) -> dict[str, Any]:
        path = Path(os.environ.get("REALTIME_CONFIG", "config.toml"))
        if not path.exists():
            return {}
        values = tomllib.loads(path.read_text())
        for name, field in cls.model_fields.items():
            section = field.annotation
            assert isinstance(section, type) and issubclass(section, BaseModel)
            legacy = {
                key: values.pop(key)
                for key in section.model_fields
                if key != "timeout" and key in values
            }
            if legacy:
                values[name] = {**legacy, **values.get(name, {})}
        return values

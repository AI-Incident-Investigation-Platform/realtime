import pytest

from src.core.config import Config


@pytest.mark.case(id="RT-011")
def test_settings_require_external_credentials(tmp_path, monkeypatch):
    config_path = tmp_path / "realtime.toml"
    monkeypatch.setenv("REALTIME_CONFIG", str(config_path))
    with pytest.raises(ValueError, match="client_secret"):
        Config().check_required()

    config_path.write_text(
        'rabbitmq_url = "amqp://guest:guest@localhost/"\n'
        'redis_url = "redis://localhost/0"\n'
        'jwks_url = "http://auth/jwks"\n'
        'auth_url = "http://auth"\n'
        'projects_url = "http://projects"\n'
        'incidents_url = "http://incidents"\n'
        'client_id = "realtime"\n'
        'client_secret = "fake"\n'
    )
    settings = Config()
    settings.check_required()
    assert settings.service.port == 8009
    assert "http://localhost" in settings.service.allowed_origins

    monkeypatch.setenv("REALTIME_ALLOWED_ORIGINS", "http://one.test,http://two.test")
    monkeypatch.setenv("REALTIME_PORT", "9000")
    monkeypatch.setenv("REALTIME_SERVICE__PORT", "9001")
    settings = Config()
    assert settings.service.allowed_origins == ("http://one.test", "http://two.test")
    assert settings.service.port == 9001

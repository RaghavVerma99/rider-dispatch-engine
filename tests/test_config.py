import pytest

from app.config import Settings, validate_runtime_secrets


def test_production_rejects_documented_development_jwt_secret():
    with pytest.raises(RuntimeError, match="Production JWT_SECRET"):
        validate_runtime_secrets(Settings(jwt_secret="dev-jwt-secret-change-me"), production=True)


def test_production_accepts_high_entropy_jwt_secret():
    validate_runtime_secrets(Settings(jwt_secret="x" * 48), production=True)


def test_development_can_use_local_default_jwt_secret():
    validate_runtime_secrets(Settings(jwt_secret="dev-jwt-secret-change-me"), production=False)

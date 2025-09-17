# src/config/settings.py
from pydantic_settings import BaseSettings, SettingsConfigDict
from pydantic import Field
from typing import Optional

class Settings(BaseSettings):
    # App
    ENVIRONMENT: str = Field(default="development")
    DEBUG: bool = Field(default=True)
    APP_NAME: str = Field(default="broker-api")
    APP_VERSION: str = Field(default="0.1.0")
    PORT: int = Field(default=8000)

    # AWS
    AWS_REGION: str = Field(default="us-east-1")
    DOCUMENTS_BUCKET: Optional[str] = None
    PROCESSING_QUEUE_URL: Optional[str] = None

    # Auth (stub for later)
    JWT_SECRET: str = Field(default="change-me")
    JWT_ALG: str = Field(default="HS256")

    # Pydantic settings config
    model_config = SettingsConfigDict(
        env_file=".env",                # load from .env if present
        env_file_encoding="utf-8",
        case_sensitive=False
    )

# single settings instance
settings = Settings()

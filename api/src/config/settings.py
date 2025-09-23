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

    DOCUMENTS_BUCKET: str = Field(default="broker-docs-105499013512-us-east-1")
    PROCESSING_QUEUE_URL: str = None

    CLIENTS_TABLE: str = Field(default="broker-clients")
    DOCUMENTS_TABLE: str = Field(default="broker-documents")
    STATEMENTS_TABLE: str = Field(default="broker-bank-statements")
    TRANSACTIONS_TABLE: str = Field(default="broker-transactions")

    # AWS
    AWS_REGION: str = Field(default="us-east-1")
    DOCUMENTS_BUCKET: Optional[str] = None
    PROCESSING_QUEUE_URL: Optional[str] = None
    #LLM
    LLM_PROVIDER: str = Field(default="openai")  # or "bedrock"
    OPENAI_MODEL_ID: Optional[str] = None
    BEDROCK_MODEL_ID: Optional[str] = None
    OPENAI_API_KEY: Optional[str] = None
    # Auth (stub for later)
    JWT_SECRET: str = Field(default="change-me")
    JWT_ALG: str = Field(default="HS256")

    # Pydantic settings config
    model_config = SettingsConfigDict(
        env_file=".env",                # load from .env if present
        env_file_encoding="utf-8",
        case_sensitive=False,
        extra='ignore'

    )

# single settings instance
settings = Settings()

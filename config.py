from pydantic_settings import BaseSettings
from pydantic import BaseModel, Field
import json
from typing import List

class BinanceAccount(BaseModel):
    name: str
    api_key: str
    api_secret: str

def parse_accounts_json(v: str) -> List[BinanceAccount]:
    try:
        accounts_data = json.loads(v)
        return [BinanceAccount(**acc) for acc in accounts_data]
    except (json.JSONDecodeError, TypeError):
        return []

class Settings(BaseSettings):
    """
    Manages application settings using environment variables and .env files.
    """
    # A JSON string containing a list of Binance accounts.
    # Example: '[{"name": "main", "api_key": "...", "api_secret": "..."}, ...]'
    accounts_json: str = Field(..., alias='ACCOUNTS_JSON')

    @property
    def accounts(self) -> List[BinanceAccount]:
        return parse_accounts_json(self.accounts_json)

    binance_use_testnet: bool = True

    # Web server settings
    host: str = "0.0.0.0"
    port: int = 8000
    workers: int = 1  # Number of Gunicorn workers

    # Logging level
    log_level: str = "INFO"

    class Config:
        env_file = ".env"
        env_file_encoding = "utf-8"

settings = Settings()
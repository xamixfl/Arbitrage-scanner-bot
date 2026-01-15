from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    telegram_token: str

    bitget_api_key: str
    bitget_secret: str
    bingx_api_key: str
    bingx_secret: str
    gate_api_key: str
    gate_secret: str
    binance_api_key: str
    binance_secret: str
    lbank_api_key: str
    lbank_secret: str
    mexc_api_key: str
    mexc_secret: str


settings = Settings()

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    wb_token: str = ""
    wb_content_api_url: str = "https://content-api.essentq.ru"
    wb_marketplace_api_url: str = "https://marketplace-api.essentq.ru"
    wb_common_api_url: str = "https://common-api.essentq.ru"
    wb_warehouse_name: str = "Основной склад"

    stocks_csv_path: str = "./exchange/stocks.csv"
    sync_interval_seconds: int = 60
    batch_size: int = 500

    db_path: str = "./data/sync.db"
    http_log_path: str = "./logs/wb_http.log"

    auto_confirm_zero_stocks: bool = False
    host: str = "0.0.0.0"
    port: int = 8000

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )


settings = Settings()


from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):

    # app related environment variables
    app_env: str = "local"
    api_host: str = "0.0.0.0"
    api_port: int = 8000
    
    # mysql db related environment variables
    mysql_host: str = "localhost"
    mysql_port: int = 3307
    mysql_user: str = "root"
    mysql_password: str = "c"
    mysql_db: str = "commerceflux"

    # redis related environment variables
    redis_host: str = "localhost"
    redis_port: int = 6379

    # kafka related environment variables
    kafka_bootstrap_servers: str = "localhost:29092"

    # kafka consumer group id means (all consumer will be listed inside this consumer group)
    transformer_group_id: str = "commerceflux-transformer-v1"
    # kafka topics commas saperated
    transformer_input_topics: str = (
        "commerceflux.cdc.commerceflux.orders,commerceflux.cdc.commerceflux.payments"
    )
    transformer_dlq_topic: str = "commerceflux.dlq"
    transformer_curated_prefix: str = "commerceflux.curated"

    @property
    def transformer_topics(self) -> list[str]:
        return [t.strip() for t in self.transformer_input_topics.split(",") if t.strip()]
    
    model_config = SettingsConfigDict(env_file=".env", env_file_encoding="utf-8")


settings = Settings()


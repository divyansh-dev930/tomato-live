from pydantic_settings import BaseSettings

class Settings(BaseSettings):
    DATABASE_URL: str
    REDIS_URL: str
    JWT_SECRET: str = "REMOVED_DEFAULT"
    JWT_ALGORITHM: str = "HS256"
    WEBHOOK_SECRET: str = "whsec_aiopen_r2_test"
    ENABLE_EVAL_HOOKS: bool = True
    GEMINI_API_KEY: str = ""
    RATE_LIMIT_PER_MIN: int = 300

    class Config:
        env_file = ".env"

settings = Settings()

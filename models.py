from pydantic import BaseModel, Field, field_validator, computed_field

class AppConfig(BaseModel):
    source: str = Field(default="http://127.0.0.1:8000/data")
    update_interval: int = Field(default=10)
    local_path: str = Field(default="data.json")
    need_check_local_file: bool = Field(default=True)
    use_watchdog: bool = Field(default=True)

    @computed_field
    @property
    def is_http(self) -> bool:
        """Автоматически определяет, является ли источник URL-адресом"""
        return self.source.startswith(("http://", "https://"))

    @field_validator("update_interval")
    @classmethod
    def check_interval(cls, v):
        if v < 1:
            raise ValueError("Интервал должен быть больше 0")
        return v
from typing import Any, List, Optional

from pydantic import BaseModel, ConfigDict, model_validator


class DatabaseConfig(BaseModel):
    model_config = ConfigDict(validate_assignment=True)

    username: str
    password: str
    connection_string: Optional[str] = None
    host: Optional[str] = None
    port: Optional[int] = None
    service_name: Optional[str] = None
    sid: Optional[str] = None
    schemas: Optional[List[str]] = None
    timeout: int = 120

    @model_validator(mode="before")
    @classmethod
    def parse_schema_field(cls, data: Any) -> Any:  # type: ignore[override]
        """Parse schema field supporting single value, list, and comma-separated strings."""
        if isinstance(data, dict):
            if "schema" in data:
                schema_input = data["schema"]
                if isinstance(schema_input, list):
                    data["schemas"] = [str(s).strip() for s in schema_input if s]
                    data.pop("schema", None)
                elif isinstance(schema_input, str):
                    schema_val = schema_input.strip()
                    if "," in schema_val:
                        data["schemas"] = [s.strip() for s in schema_val.split(",") if s.strip()]
                        data.pop("schema", None)
        return data

    @model_validator(mode="after")
    def build_connection_string(self):  # type: ignore[override]
        """Build connection_string from host/port/service_name or sid if not provided."""
        if self.connection_string:
            return self

        if self.host:
            port = self.port if self.port is not None else 1521
            if self.service_name:
                self.connection_string = f"{self.host}:{port}/{self.service_name}"
            elif self.sid:
                self.connection_string = f"{self.host}:{port}:{self.sid}"
            else:
                raise ValueError("When 'host' is provided, either 'service_name' or 'sid' is required")

        if not self.connection_string:
            raise ValueError("Database connection requires either 'connection_string' or (host + service_name|sid)")
        return self

    @model_validator(mode="after")
    def normalize_schemas(self):  # type: ignore[override]
        """Ensure schemas list is present after parse-time normalization."""
        if not self.schemas:
            raise ValueError("Either 'schema' or 'schemas' must be provided")
        return self
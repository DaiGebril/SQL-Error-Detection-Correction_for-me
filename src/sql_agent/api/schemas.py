"""Pydantic request and response models for the API.

Owner: member 6
"""
from typing import Any, Optional

from pydantic import BaseModel, Field

from sql_agent.agent import FinalReport


class AnalyzeRequest(BaseModel):
    sql: str = Field(..., min_length=1, max_length=10000, description="The query to check")
    schema_ddl: Optional[str] = Field(
        None, max_length=200000,
        description="CREATE TABLE statements. Empty = the built-in demo schema.",
    )
    expected_rows: Optional[list[list[Any]]] = Field(
        None, description="Rows the query should return, to check logical errors",
    )
    expected_behavior: Optional[str] = Field(None, max_length=2000)
    db_error_message: Optional[str] = Field(None, max_length=5000,
                                            description="Error the database returned, if any")
    user_id: Optional[str] = Field(None, max_length=200)
    session_id: Optional[str] = Field(None, max_length=200)
    database: str = Field("demo", max_length=100)

    model_config = {
        "json_schema_extra": {
            "examples": [{
                "sql": "SELECT name, salary FROM employees WHERE department_id = 10 GROUP BY name",
                "user_id": "user_42",
            }]
        }
    }


class ApproveRequest(BaseModel):
    request_id: str = Field(..., min_length=1, max_length=64)
    user_id: Optional[str] = Field(None, max_length=200)
    session_id: Optional[str] = Field(None, max_length=200)


class HealthResponse(BaseModel):
    status: str
    llm_enabled: bool
    database: str
    events_enabled: bool


AnalyzeResponse = FinalReport

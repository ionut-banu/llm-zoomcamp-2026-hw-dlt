import os

import dlt
import requests
from dotenv import load_dotenv

load_dotenv()

LOGFIRE_QUERY_URL = "https://logfire-eu.pydantic.dev/v1/query"

# The columns we want back from the Logfire `records` table. `attributes`
# holds the deeply nested span data (LLM messages, tool calls, token usage)
# that dlt will normalize into child tables.
SQL = """
select
    trace_id,
    span_id,
    span_name,
    parent_span_id,
    start_timestamp,
    end_timestamp,
    otel_scope_name,
    attributes
from records
order by start_timestamp desc
"""


def fetch_logfire_records(read_token: str) -> list[dict]:
    response = requests.get(
        LOGFIRE_QUERY_URL,
        params={"sql": SQL},
        headers={"Authorization": f"Bearer {read_token}"},
    )
    response.raise_for_status()
    payload = response.json()

    columns = payload["columns"]
    num_rows = len(columns[0]["values"]) if columns else 0

    # The API returns column-oriented data; pivot it into row-oriented
    # records so dlt can normalize each span (and its nested attributes)
    # as its own row.
    records = []
    for i in range(num_rows):
        record = {col["name"]: col["values"][i] for col in columns}
        records.append(record)
    return records


@dlt.resource(name="records", write_disposition="replace")
def agent_traces_resource():
    read_token = os.environ["LOGFIRE_READ_TOKEN"]
    yield fetch_logfire_records(read_token)


def main() -> None:
    pipeline = dlt.pipeline(
        pipeline_name="logfire_pipeline",
        destination="duckdb",
        dataset_name="agent_traces",
    )
    load_info = pipeline.run(agent_traces_resource())
    print(load_info)


if __name__ == "__main__":
    main()

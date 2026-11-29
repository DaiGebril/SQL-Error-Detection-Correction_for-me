# Architecture

The system has two halves, connected by events:

- **Core platform**: FastAPI receives the query, the LangGraph agent analyzes it, and the result is returned synchronously.
- **Data platform**: each analysis publishes an event to Kafka. Consumers store the events in MinIO (Bronze), Spark cleans them into Silver and aggregates them into Gold, and the dashboard reads Gold.

Kafka is asynchronous, so a slow Spark job never slows down a user's request.

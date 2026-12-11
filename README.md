# Helfy Assignment

this project is a captures changes of mysql database by debezium, sends them to kafka, then a nodejs consumer ingests the messages, and a fluent bit sends logs to elasticsearch where they are aggregated, and a prometheus collects the metrics. all are then read by grafana where it presents it in a dashboard.

## Running

a single command is needed to run this project:

```
docker compose up -d --build
```

to stop everything and delete the data:
```
docker compose down -v
```

## Notes

- I have a curl init container to send to the debezium connector its config files.

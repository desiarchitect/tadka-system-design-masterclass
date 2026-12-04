#!/usr/bin/env bash
PROJECT="${1:-tadka-lesson08}"
# Empties the orders table between runs. No container restart needed.
docker compose -p "$PROJECT" exec -T postgres psql -U tadka -d tadka -c "TRUNCATE orders RESTART IDENTITY CASCADE;"

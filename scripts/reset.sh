#!/usr/bin/env bash
PROJECT="${1:-tadka-lesson23}"
# Empties order tables between runs. Catalog seed rows remain intact. No container restart needed.
docker compose -p "$PROJECT" exec -T postgres psql -U tadka -d tadka -c "TRUNCATE orders RESTART IDENTITY CASCADE;"

param([string]$Project = "tadka-lesson26")
# Empties order tables between runs. Catalog seed rows remain intact. No container restart needed.
docker compose -p $Project exec -T postgres psql -U tadka -d tadka -c "TRUNCATE orders RESTART IDENTITY CASCADE;"

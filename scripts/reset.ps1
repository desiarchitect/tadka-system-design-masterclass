param([string]$Project = "tadka-lesson07")
# Empties the orders table between runs. No container restart needed.
docker compose -p $Project exec -T postgres psql -U tadka -d tadka -c "TRUNCATE orders RESTART IDENTITY;"

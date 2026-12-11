#!/bin/bash
# reset_db.sh: delete every button press from the database, but keep all tables and master data.
# Run it in the folder that holds your .env file:  ./reset_db.sh

source .env

PGPASSWORD="$DB_PASSWORD" psql -h "$DB_HOST" -p "${DB_PORT:-5432}" -U "$DB_USER" -d "$DB_NAME" \
    -c "TRUNCATE rating_interaction, request_interaction RESTART IDENTITY;"
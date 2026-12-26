# Backup and restore

Leave the password out of these commands and scripts. Postgres asks for it, or reads it from its own [password file](https://www.postgresql.org/docs/current/libpq-pgpass.html).

## One database to a sql file

	pg_dump -h localhost -U postgres -d my_database -f my_database.sql

Restore it into an empty database:

	createdb -h localhost -U postgres my_database_restored
	psql -h localhost -U postgres -d my_database_restored -f my_database.sql

## One schema

	pg_dump -h localhost -U postgres -d my_database -n my_schema -f my_schema.sql

## A large database, using several jobs at once

	pg_dump -h localhost -U postgres -d my_database -Fd -j 8 -v -f my_database_backup
	pg_restore -h localhost -U postgres -d my_database_restored -Fd -j 8 -v my_database_backup

## All databases

	pg_dumpall -h localhost -U postgres -f all_databases.sql

On Windows, [backup.bat](backup.bat) and [restore.bat](restore.bat) do the first one.

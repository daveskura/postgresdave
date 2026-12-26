@echo off
REM ---------------------------------------------------
REM
REM  Dave Skura, 2022
REM
REM ---------------------------------------------------
REM ---------------------------------------------------

SET WHERE_IS_PG_DUMP=C:\Program Files\PostgreSQL\18\bin
SET DB_HOST=localhost
SET DB_TO_BACKUP=my_database
SET DB_USER=postgres
REM pg asks for the password, or reads it from %%APPDATA%%\postgresql\pgpass.conf
REM SET DB_SCHEMA=_keydemo

SET BACKUPFILE=my_database_20260101_12-00-00.sql

REM ---------------------------------------------------
REM ---------------------------------------------------

echo restoring %DB_TO_BACKUP% database hosted on %DB_HOST%

"%WHERE_IS_PG_DUMP%\psql" -U %DB_USER% -d %DB_TO_BACKUP% -h %DB_HOST%  < "%BACKUPFILE%"


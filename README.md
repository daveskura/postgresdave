# postgresdave

A simple Python wrapper for Postgres: connect, run queries, and load or export csv files. It is built on `psycopg2`.

### What it does

- **Connects** using a saved connection or details you type in
- **Runs queries** and returns all the rows, one value, or text to print
- **Loads csv files** into a table, matching columns by name. If a row fails, nothing changes.
- **Exports** a table or query to a csv file

### Install

Python 3.8 or later is required.

```
pip install postgresdave_package
```

### Example

```python
from postgresdave_package.postgresdave import postgres_db

mydb = postgres_db()       # asks for the connection details if none are saved
print(mydb.dbversion())
print(mydb.query('SELECT schemaname, tablename FROM pg_tables LIMIT 5'))

mydb.load_csv_to_table('customer.csv', 'customer', False)   # add rows from a file
mydb.export_table_to_csv('customer_copy.csv', 'customer')   # save a table to a file

mydb.close()
```

### Test your connection from the command line

```
py -m postgresdave_package.postgresdave
```

This connects and shows the Postgres version. If no connection details are saved, it asks for them.

### Upgrading from 2.0.4 or earlier

Those versions ignored the port and always used 5432, even though they suggested 1532. The port is now used. If a saved connection stops working, save it again with port 5432.

### More

- [Quick Start Guide](https://github.com/daveskura/postgresdave/blob/main/QuickStart.md): connecting, queries, and csv files
- [Methods](https://github.com/daveskura/postgresdave/blob/main/methods.md): what each method does
- [Changelog](https://github.com/daveskura/postgresdave/blob/main/CHANGELOG.md): what changed in each version

Useful Postgres notes:

- [Admin queries](https://github.com/daveskura/postgresdave/blob/main/06%29%20Admin%20Queries.md)
- [Cancelling queries](https://github.com/daveskura/postgresdave/blob/main/07%29%20CancelQueries.md)
- [Schemas, tables and row counts](https://github.com/daveskura/postgresdave/blob/main/13%29%20Database%20Profiling.md)
- [Backup and restore](https://github.com/daveskura/postgresdave/blob/main/Backup.md)

### License

GNU General Public License v3. See [LICENSE](https://github.com/daveskura/postgresdave/blob/main/LICENSE).

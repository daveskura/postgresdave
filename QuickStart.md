# Quick Start Guide

## Connect

If a connection is saved, it is used. If not, you are asked for the details.

### Answer the prompts

```python
from postgresdave_package.postgresdave import postgres_db

mydb = postgres_db()
print(mydb.dbversion())
mydb.close()
```

Press Enter to accept the suggestion in brackets. After connecting, you can choose to save the details for next time. The same thing works from the command line:

```
py -m postgresdave_package.postgresdave
```

### Save the connection details

```python
mydb = postgres_db()
mydb.saveConnectionDefaults('username', 'password', 'localhost', '5432', 'database', 'public')
print(mydb.dbversion())
mydb.close()
```

You only need to save once, unless the details change. They go into a file named `.schemawiz_config1` in the current folder. **The password in it is only lightly scrambled, not encrypted.** Keep the file private and out of Git.

### Save more than one connection

Give each connection a name:

```python
mydb = postgres_db('reporting')
mydb.saveConnectionDefaults('username', 'password', 'reports.example.com', '5432', 'sales', 'public')
```

Use `postgres_db('reporting')` to connect with it later. If no connection is saved under the name, you are asked for the details. `print(mydb.dbstr())` shows which server will be used.

### Connect without saving anything

```python
mydb = postgres_db()
mydb.useConnectionDetails('username', 'password', 'localhost', '5432', 'database', 'public')
```

## Run queries

```python
print(mydb.queryone('SELECT COUNT(*) FROM information_schema.tables'))   # one value

for row in mydb.query('SELECT schemaname, tablename FROM pg_tables LIMIT 5'):  # all rows
    print(row)

print(mydb.export_query_to_str('SELECT * FROM customer LIMIT 5', '\t'))  # text with headings
```

Pass values separately instead of putting them in the SQL, so quotes in them are safe:

```python
mydb.execute('UPDATE customer SET city = %s WHERE id = %s', ("St. John's", 12))
```

Each statement is committed as it runs. To save several changes together, start a transaction:

```python
mydb.execute('BEGIN')
mydb.execute('UPDATE account SET balance = balance - 10 WHERE id = 1')
mydb.execute('UPDATE account SET balance = balance + 10 WHERE id = 2')
mydb.commit()
```

If you close without calling `commit()`, those changes are not saved.

## Load a csv file into a table

The table must already exist, and the first row of the file must hold the column names.

```python
mydb.load_csv_to_table('customer.csv', 'customer')                # replaces the rows in the table
mydb.load_csv_to_table('customer.csv', 'customer', False)         # adds to the rows in the table
mydb.load_csv_to_table('customer.txt', 'customer', True, '\t')    # tab separated
```

- Headings are matched to columns by name, in any order. Every heading needs a matching column.
- If any row is rejected or you press Ctrl+C, nothing changes.
- When rows are being replaced, other programs wait to read the table until the load finishes.
- `None` and `null`, in any mix of capitals, load as NULL, even in text columns. So do blank dates and numbers, and values missing from the end of a line.
- Files are read as UTF-8, or in your computer's own encoding if they are not valid UTF-8. Use `encoding=` to choose one.

If the dates in the file are not written like `2024-01-31`, put their format in square brackets in the column's comment:

```sql
COMMENT ON COLUMN customer.start_date IS 'first order [DD/MM/YYYY]';
```

## Export to a csv file

```python
mydb.export_table_to_csv('customer.csv', 'customer')
mydb.export_query_to_csv('SELECT * FROM customer WHERE active', 'active.csv')
```

- Files are written as UTF-8. If you will open the file in Excel, add `encoding='utf-8-sig'` so accents show correctly.
- NULL is written as `None`.
- Binary (bytea), array and json columns are not exported in a form that can be loaded back.

# Changelog

## 2.1.0

### Security
- Removed a password that was written into the code as a default. If you leave the password blank, none is sent.
- Releases contain only the code, tests and guides. Some earlier ones included query logs and other local files.
- The password prompt no longer shows what you type.
- csv values are passed separately from the SQL, so they can't be run as commands.

### Fixed
- The port is used. Before, it was ignored and every connection went to 5432. The suggested port is now 5432 instead of 1532. **If a connection saved with port 1532 stops working, save it again with 5432.**
- `load_csv_to_table()` checks the file first and loads in one transaction. Before, the table was emptied first, so a bad file or row lost its rows.
- Quotes and apostrophes in text are kept (`O'Brien` stays `O'Brien`), and values may contain line breaks.
- csv headings are matched to columns by name, so columns can be in any order and names may contain digits. Before, values were converted using the type of whichever column was in that position.
- `uuid`, `json`, `time` and other types load, and so do blank dates. Date formats in column comments work for timestamps.
- csv exports quote values that contain the delimiter, quotes or line breaks.
- A failed connection no longer deletes the file of saved connections.
- Saving a connection again replaces it. Before, the old details were still used.
- `useConnectionDetails()` switches connection when one is already open.
- `commit()` commits a transaction you started. It used to do nothing.
- The connection can be used again after `close()`, and `close()` is safe at any time.
- `queryone()` says so when the query returns no rows.

### Added
- `savepwd()`, which the guide described but was missing.
- `execute(qry, params)` for values passed separately.
- `encoding` for csv loads and exports.
- Tests, including some that run against a real Postgres server.

### Changed
- csv files are written as UTF-8. They are read as UTF-8, or in the computer's own encoding if they are not valid UTF-8.
- A csv line with more values than the heading is refused.
- Python 3.8 or later is required.
- The package details now say GPL v3, matching the LICENSE file. They said MIT by mistake.

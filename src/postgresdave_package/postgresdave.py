"""
  Dave Skura, 2023

  A simple wrapper on psycopg2: connect to Postgres, run queries, and load or export csv files.
"""
import csv
import getpass
import locale
import logging
import os
import re
import time
from datetime import datetime
from decimal import Decimal

import psycopg2
from psycopg2.extensions import TRANSACTION_STATUS_IDLE
from garbledave_package.garbledave import garbledave

CONFIG_FILENAME = '.schemawiz_config1'
NO_PASSWORD = 'no-password-supplied'
NO_SCHEMA = 'no-schema-supplied'
OLD_DEFAULT_PORT = '1532'	# up to 2.0.4 this was the default, but the port was never used

def main():
	mydb = postgres_db()
	try:
		mydb.connect()
		print(mydb.dbstr())
		print(mydb.dbversion())
	finally:
		mydb.close()

def text_encoding(filename):
	"""Return utf-8 when the file is valid utf-8, otherwise this computer's own encoding."""
	try:
		with open(filename,'r',encoding='utf-8-sig') as f:
			while f.read(1024 * 1024):
				pass
		return 'utf-8-sig'
	except UnicodeDecodeError:
		return locale.getpreferredencoding(False)

class dbconnection_details:
	def __init__(self,DSN):
		self.DSN = DSN
		self.DatabaseType='Postgres'
		self.updated='Dec 25/2026'
		self.settings_loaded_from_file = False

		self.DB_USERNAME=''
		self.DB_USERPWD=''
		self.DB_HOST=''
		self.DB_PORT=''
		self.DB_NAME=''
		self.DB_SCHEMA=''
		self.loadSettingsFromFile()

	def loadSettingsFromFile(self):
		"""Use the connection saved under this name, or the defaults with no password."""
		self.settings_loaded_from_file = False
		self.DB_USERNAME='postgres'
		self.DB_USERPWD=NO_PASSWORD
		self.DB_HOST='localhost'
		self.DB_PORT='5432'
		self.DB_NAME='postgres'
		self.DB_SCHEMA='public'

		try:
			with open(CONFIG_FILENAME,'r',encoding=text_encoding(CONFIG_FILENAME)) as f:
				connectionlines = f.read().splitlines()
		except FileNotFoundError:
			connectionlines = []
		except OSError:
			logging.exception('Unable to read saved database settings.')
			connectionlines = []

		# versions up to 2.0.4 added a line each time, so the last one is the newest
		for connectionline in connectionlines:
			connarr = garbledave().ungarbleit(connectionline).split(' - ')
			if len(connarr) >= 7 and connarr[0] == self.DSN:
				self.DB_USERNAME = connarr[1]
				self.DB_USERPWD = ' - '.join(connarr[2:-4])	# the password itself may contain ' - '
				self.DB_HOST = connarr[-4]
				self.DB_PORT = connarr[-3]
				self.DB_NAME = connarr[-2]
				self.DB_SCHEMA = connarr[-1].strip() or 'public'
				self.settings_loaded_from_file = True

		return self.settings_loaded_from_file

	def dbconnectionstr(self):
		return 'usr=' + self.DB_USERNAME + '; svr=' + self.DB_HOST + '; port=' + str(self.DB_PORT) + '; Database=' + self.DB_NAME + '; Schema=' + self.DB_SCHEMA

	def saveConnectionDefaults(self,DB_USERNAME='postgres',DB_USERPWD=NO_PASSWORD,DB_HOST='localhost',DB_PORT='5432',DB_NAME='postgres',DB_SCHEMA='public'):
		"""Save these details under this connection's name, replacing any saved before."""
		saved_lines = []
		try:
			with open(CONFIG_FILENAME,'r',encoding=text_encoding(CONFIG_FILENAME)) as f:
				for line in f.read().splitlines():
					if line and garbledave().ungarbleit(line).split(' - ',1)[0] != self.DSN:
						saved_lines.append(line)
		except FileNotFoundError:
			pass

		saved_lines.append(garbledave().garbleit(' - '.join([self.DSN,DB_USERNAME,DB_USERPWD,DB_HOST,str(DB_PORT),DB_NAME,DB_SCHEMA])))
		with open(CONFIG_FILENAME,'w',encoding='utf-8') as f:
			f.write('\n'.join(saved_lines) + '\n')

		self.loadSettingsFromFile()

class tfield:
	def __init__(self):
		self.table_name = ''
		self.column_name = ''
		self.data_type = ''
		self.Need_Quotes = ''
		self.ordinal_position = -1
		self.comment = '' # dateformat in csv [YYYY/MM/DD]

class postgres_db:
	def __init__(self,DSN='default',DB_USERPWD=NO_PASSWORD,DB_SCHEMA=NO_SCHEMA):
		self.DSN = DSN

		self.delimiter = ''
		self.delimiter_replace = '^~^'
		self.enable_logging = False
		self.max_loglines = 500
		self.db_conn_dets = dbconnection_details(self.DSN)
		self.dbconn = None
		self.cur = None
		self.loading = False	# True while a csv load has uncommitted changes

		if DB_USERPWD != NO_PASSWORD:
			self.db_conn_dets.DB_USERPWD = DB_USERPWD			#if you pass in a password it overwrites the stored pwd

		if DB_SCHEMA != NO_SCHEMA:
			self.db_conn_dets.DB_SCHEMA = DB_SCHEMA			#if you pass in a schema it overwrites the stored schema

	def getbetween(self,srch_str,chr_strt,chr_end,srch_position=0):
		foundit = 0
		string_of_interest = ''
		for i in range(srch_position,len(srch_str)):
			if (srch_str[i] == chr_strt ):
				foundit += 1

			if (srch_str[i] == chr_end ):
				foundit -= 1
			if (len(string_of_interest) > 0 and (foundit == 0)):
				break
			if (foundit > 0):
				string_of_interest += srch_str[i]

		return string_of_interest[1:]

	def getfielddefs(self,schema,tablename):
		tablefields = []
		sql = """
		SELECT isc.column_name
				,isc.data_type
				,CASE
						WHEN isc.data_type in ('"char"','anyarray','ARRAY','character','character varying','name','text','') THEN 'QUOTE'
						WHEN isc.data_type in ('date','timestamp with time zone','timestamp without time zone') THEN 'QUOTE'
						ELSE
								'NO QUOTE'
				END as Need_Quotes
				,isc.ordinal_position
				,pg_catalog.col_description(cls.oid,isc.ordinal_position::int) as column_comment
		FROM information_schema.columns isc
				INNER JOIN pg_catalog.pg_namespace nsp ON (nsp.nspname = isc.table_schema)
				INNER JOIN pg_catalog.pg_class cls ON (cls.relnamespace = nsp.oid and cls.relname = isc.table_name)
		WHERE upper(isc.table_schema) = upper(%s) and
				upper(isc.table_name) = upper(%s)
		ORDER BY isc.ordinal_position
		"""
		self.execute(sql,(schema,tablename))
		for row in self.cur.fetchall():
			fld = tfield()
			fld.table_name = tablename
			fld.column_name = row[0]
			fld.data_type = row[1]
			fld.Need_Quotes = row[2]
			fld.ordinal_position = row[3]
			fld.comment = row[4]

			tablefields.append(fld)

		return tablefields

	def dbstr(self):
		return self.db_conn_dets.dbconnectionstr()

	def dbversion(self):
		return self.queryone('SELECT VERSION()')

	def clean_column_name(self,col_name):
		col = col_name.replace(' ','_')
		new_column_name = ''
		for i in range(0,len(col)):
			if 'abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ_'.find(col[i]) > -1:
				new_column_name += col[i]

		return new_column_name

	def clean_text(self,ptext): # remove optional double quotes
		text = ptext.replace(self.delimiter_replace,self.delimiter).strip()
		if (text[:1] == '"' and text[-1:] == '"'):
			return text[1:-1]
		else:
			return text

	def count_chars(self,data,exceptchars=''):
		chars_in_hdr = {}
		for i in range(0,len(data)):
			if data[i] != '\n' and exceptchars.find(data[i]) == -1:
				if data[i] in chars_in_hdr:
					chars_in_hdr[data[i]] += 1
				else:
					chars_in_hdr[data[i]] = 1
		return chars_in_hdr

	def count_alpha(self,alphadict):
		count = 0
		for ch in alphadict:
			if 'abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ'.find(ch) > -1:
				count += alphadict[ch]
		return count

	def count_nbr(self,alphadict):
		count = 0
		for ch in alphadict:
			if '0123456789'.find(ch) > -1:
				count += alphadict[ch]
		return count

	def logquery(self,logline,duration=0.0):
		if self.enable_logging:
			startat = (datetime.now())
			startdy = str(startat.year) + '-' + ('0' + str(startat.month))[-2:] + '-' + str(startat.day)
			starttm = str(startat.hour) + ':' + ('0' + str(startat.minute))[-2:] + ':' + ('0' + str(startat.second))[-2:]
			start_dtm = startdy + ' ' + starttm
			preline = start_dtm + '\nduration=' + str(duration) + '\n'

			# the query has already run, so a logging problem must not look like a failed query
			try:
				logs = []
				if os.path.exists('.querylog'):
					with open('.querylog','r',encoding='utf-8',errors='replace') as f:
						logs = f.read().splitlines()

				logs.insert(0,preline + logline + '\n ------------ ')
				with open('.querylog','w',encoding='utf-8',errors='replace') as f:
					for line in logs[:self.max_loglines + 1]:
						f.write(line + '\n')
			except OSError:
				logging.exception('Unable to write to .querylog')

	def savepwd(self,pwd):
		"""Change the password and save it with the rest of the current connection details."""
		dets = self.db_conn_dets
		self.saveConnectionDefaults(dets.DB_USERNAME,pwd,dets.DB_HOST,dets.DB_PORT,dets.DB_NAME,dets.DB_SCHEMA)

	def saveConnectionDefaults(self,DB_USERNAME,DB_USERPWD,DB_HOST,DB_PORT,DB_NAME,DB_SCHEMA='public'):
		self.db_conn_dets.saveConnectionDefaults(DB_USERNAME,DB_USERPWD,DB_HOST,DB_PORT,DB_NAME,DB_SCHEMA)

	def useConnectionDetails(self,DB_USERNAME,DB_USERPWD,DB_HOST,DB_PORT,DB_NAME,DB_SCHEMA='public'):
		"""Connect with these details without saving them."""
		self.close()	# otherwise an open connection to another database would still be used
		self.db_conn_dets.DB_USERNAME = DB_USERNAME
		self.db_conn_dets.DB_USERPWD = DB_USERPWD
		self.db_conn_dets.DB_HOST = DB_HOST
		self.db_conn_dets.DB_PORT = DB_PORT
		self.db_conn_dets.DB_NAME = DB_NAME
		self.db_conn_dets.DB_SCHEMA = DB_SCHEMA
		self.connect()

	def is_an_int(self,prm):
			try:
				if int(prm) == int(prm):
					return True
				else:
					return False
			except (TypeError,ValueError,OverflowError):
					return False

	def export_query_to_str(self,qry,szdelimiter=','):
		self.execute(qry)
		lines = [szdelimiter.join([i[0] for i in self.cur.description])]
		for row in self.cur:
			lines.append(szdelimiter.join([str(val) for val in row]))

		return '\n'.join(lines) + '\n'

	def export_query_to_csv(self,qry,csv_filename,szdelimiter=',',encoding='utf-8'):
		"""Write query results to a file, quoting values only where the csv format needs it.

		Use encoding='utf-8-sig' for files that will be opened in Excel.
		"""
		self.execute(qry)
		hdrs = [i[0] for i in self.cur.description]
		with open(csv_filename,'w',newline='',encoding=encoding) as f:
			if len(szdelimiter) == 1:
				writer = csv.writer(f,delimiter=szdelimiter,lineterminator=os.linesep)
				writer.writerow(hdrs)
				for row in self.cur:
					writer.writerow([str(val) for val in row])
			else:	# the csv module only supports single character delimiters
				f.write(szdelimiter.join(hdrs) + os.linesep)
				for row in self.cur:
					f.write(szdelimiter.join([str(val) for val in row]) + os.linesep)

	def export_table_to_csv(self,csvfile,tblname,szdelimiter=',',encoding='utf-8'):
		if not self.does_table_exist(tblname):
			raise Exception('Table does not exist.  Create table first')

		self.export_query_to_csv('SELECT * FROM ' + self.qualified_name(tblname),csvfile,szdelimiter,encoding)

	def handledblquotes(self,rowwithquotes):
		newstr = ''
		quotecount = 0
		cvtmode = False
		for i in range (0,len(rowwithquotes)):
			if rowwithquotes[i] == '"':
				quotecount += 1

			if (quotecount % 2) == 1:
				cvtmode = True
			else:
				cvtmode = False

			if cvtmode and rowwithquotes[i] == self.delimiter:
				newstr += self.delimiter_replace
			elif rowwithquotes[i] != '"':
				newstr += rowwithquotes[i]

		return newstr

	def split_table_name(self,tblname):
		"""Return (schema, table), using the connection's schema when none is given."""
		schema, table = self.db_conn_dets.DB_SCHEMA, tblname
		if '.' in tblname:
			schema, table = tblname.split('.',1)
		return schema.strip('"'), table.strip('"')

	def qualified_name(self,tblname):
		"""Return the table name as it goes in the SQL, with its schema."""
		return tblname if '.' in tblname else self.db_conn_dets.DB_SCHEMA + '.' + tblname

	def read_csv_rows(self,f,szdelimiter):
		"""Yield (line number, values) for each non blank row."""
		if len(szdelimiter) == 1:
			reader = csv.reader(f,delimiter=szdelimiter,skipinitialspace=True)
			for row in reader:
				if any(val.strip() for val in row):
					yield reader.line_num, row
		else:	# the csv module only supports single character delimiters
			for linenbr, line in enumerate(f,1):
				if line.strip() != '':
					yield linenbr, line.rstrip('\r\n').split(szdelimiter)

	def match_column(self,hdr,table_fields):
		"""Find the table column for a csv heading, or None."""
		hdr = hdr.strip()
		with_digits = ''.join([ch for ch in hdr.replace(' ','_') if ch == '_' or (ch.isascii() and ch.isalnum())])
		for name in (hdr, with_digits, self.clean_column_name(hdr)):
			for fld in table_fields:
				if fld.column_name == name:
					return fld
			for fld in table_fields:
				if name != '' and fld.column_name.lower() == name.lower():
					return fld
		return None

	def csv_value(self,text,fld):
		"""Convert csv text to the value to insert into this column."""
		val = text.strip()
		if val.lower() in ('none','null'):
			return None

		data_type = fld.data_type.lower() if fld else ''
		if fld is None or data_type in ('"char"','character','character varying','name','text'):
			return val
		if val == '':
			return None
		if data_type in ('smallint','integer','bigint') and re.fullmatch(r'[+-]?([0-9]+\.[0-9]*|\.[0-9]+|[0-9]+(?=[eE]))([eE][+-]?[0-9]{1,2})?',val):
			return Decimal(val)	# Postgres takes 5.0 for a whole number column, but not '5.0'
		return val

	def date_format(self,fld):
		"""Return the csv date format from a column comment such as [DD/MM/YYYY], or ''."""
		data_type = fld.data_type.lower() if fld else ''
		if data_type == 'date' or data_type.startswith('timestamp'):
			found = re.search(r'\[([^\]]*YY[^\]]*)\]',fld.comment or '',re.IGNORECASE)
			if found:
				dt_fmt = found.group(1).strip()
				# Postgres already reads timestamps written year first
				if data_type == 'date' or not re.match(r'YYYY[-/]MM[-/]DD',dt_fmt,re.IGNORECASE):
					return dt_fmt
		return ''

	def load_csv_to_table(self,csvfile,tblname,withtruncate=True,szdelimiter=',',fields='',withextrafields={},encoding=None):
		"""Load a csv file with a heading row into an existing table.

		withtruncate replaces the existing rows.  The load is one transaction, so if any row
		fails the table is left as it was.
		"""
		self.delimiter = szdelimiter

		if not self.does_table_exist(tblname):
			raise Exception('Table does not exist.  Create table first')

		table_fields = self.getfielddefs(*self.split_table_name(tblname))
		extravalues = list(withextrafields.values())

		if encoding is None:
			encoding = text_encoding(csvfile)

		# check the whole file before changing the table
		with open(csvfile,'r',newline='',encoding=encoding) as f:
			rows = self.read_csv_rows(f,szdelimiter)
			_, hdrs = next(rows,(0,None))
			if hdrs is None:
				raise ValueError(csvfile + ' is empty')
			for linenbr, row in rows:
				if len(row) > len(hdrs):
					raise ValueError(csvfile + ' line ' + str(linenbr) + ' has ' + str(len(row)) + ' values but the heading has ' + str(len(hdrs)))

		if fields != '':
			column_sql = fields
			fields_by_name = {fld.column_name.lower(): fld for fld in table_fields}
			columns = [fields_by_name.get(name.strip().strip('"').lower()) for name in fields.split(',')]
			if len(columns) != len(extravalues) + len(hdrs):
				raise ValueError('fields names ' + str(len(columns)) + ' columns but there are ' + str(len(extravalues) + len(hdrs)) + ' values in each row')
		else:
			names = list(withextrafields) + hdrs
			columns = [self.match_column(name,table_fields) for name in names]
			missing = [name for name, fld in zip(names,columns) if fld is None]
			if missing:
				raise ValueError('No matching column in ' + tblname + ' for: ' + ', '.join(missing))
			column_sql = ','.join(['"' + fld.column_name.replace('"','""') + '"' for fld in columns])

		# date columns can hold their csv date format in the column comment, such as [DD/MM/YYYY]
		formats = [self.date_format(fld) for fld in columns]
		placeholders = []
		for fld, dt_fmt in zip(columns,formats):
			if not dt_fmt:
				placeholders.append('%s')
			elif fld.data_type.lower() == 'date':
				placeholders.append('to_date(%s,%s)')
			else:
				placeholders.append('to_timestamp(%s,%s)')

		# a % in a name would otherwise be taken for a placeholder
		isqlhdr = ('INSERT INTO ' + self.qualified_name(tblname) + '(' + column_sql + ') VALUES ').replace('%','%%')
		rowsql = '(' + ','.join(placeholders) + ')'

		# If the caller already has a transaction open, or turned autocommit off, only the load
		# is undone when it fails, and the commit is left to them.
		own_transaction = self.dbconn.info.transaction_status == TRANSACTION_STATUS_IDLE
		try:
			self.execute('BEGIN' if own_transaction else 'SAVEPOINT postgresdave_load')
			self.loading = True

			if withtruncate:
				self.execute('TRUNCATE TABLE ' + self.qualified_name(tblname))

			rowcount = 0
			params = []
			with open(csvfile,'r',newline='',encoding=encoding) as f:
				rows = self.read_csv_rows(f,szdelimiter)
				next(rows)
				for _, row in rows:
					row = row + ['NULL'] * (len(hdrs) - len(row))	# values missing from the end of a line
					values = extravalues + [self.csv_value(val,fld) for val, fld in zip(row,columns[len(extravalues):])]
					for val, dt_fmt in zip(values,formats):
						params.append(val)
						if dt_fmt:
							params.append(dt_fmt)
					rowcount += 1
					if rowcount == 500:
						self.execute(isqlhdr + ','.join([rowsql] * rowcount),params)
						rowcount = 0
						params = []

			if rowcount > 0:
				self.execute(isqlhdr + ','.join([rowsql] * rowcount),params)

			self.execute('COMMIT' if own_transaction else 'RELEASE SAVEPOINT postgresdave_load')
		except Exception:
			self.undo_load(own_transaction)
			raise
		except BaseException:
			# Ctrl+C.  Postgres rolls back when the connection is dropped.
			self.close()
			raise
		finally:
			self.loading = False

	def undo_load(self,own_transaction):
		"""Roll back a failed load."""
		try:
			self.cur.execute('ROLLBACK' if own_transaction else 'ROLLBACK TO SAVEPOINT postgresdave_load')
		except Exception:
			# the connection is gone or unusable; Postgres rolls back when it is dropped
			self.close()

	def does_table_exist(self,tblname):
		# tblname may have a schema prefix like public.sales
		#		or not... like sales
		self.execute("""
			SELECT count(*)
			FROM information_schema.tables
			WHERE upper(table_schema) = upper(%s) and upper(table_name) = upper(%s)
			""",self.split_table_name(tblname))
		return self.cur.fetchone()[0] > 0

	def close(self):
		"""Close the connection.  It is safe to call when not connected."""
		dbconn = self.dbconn
		self.dbconn = None
		self.cur = None
		if dbconn:
			dbconn.close()

	def ask_for_database_details(self):
		print('Asking about DSN: ' +  self.DSN)
		self.db_conn_dets.DB_HOST = input('DB_HOST (localhost): ') or 'localhost'
		self.db_conn_dets.DB_PORT = input('DB_PORT (5432): ') or '5432'
		self.db_conn_dets.DB_NAME = input('DB_NAME (postgres): ') or 'postgres'
		self.db_conn_dets.DB_SCHEMA = input('DB_SCHEMA (public): ') or 'public'
		self.db_conn_dets.DB_USERNAME = input('DB_USERNAME (postgres): ') or 'postgres'
		self.db_conn_dets.DB_USERPWD = getpass.getpass('DB_USERPWD: ')

	def _ensure_connected(self):
		"""Open a connection when there is none, or the last one was lost."""
		if self.dbconn is None or self.dbconn.closed:
			if self.loading:
				raise RuntimeError('The connection was lost while loading, so no rows were changed')
			self.connect()

	def connect(self):
		if self.dbconn and not self.dbconn.closed:
			return

		connects_entered = False
		if self.db_conn_dets.DB_USERPWD == NO_PASSWORD:
			self.ask_for_database_details()
			connects_entered = True

		schema = self.db_conn_dets.DB_SCHEMA.replace('\\','\\\\').replace(' ','\\ ')
		try:
			self.dbconn = psycopg2.connect(
					host=self.db_conn_dets.DB_HOST,
					port=int(self.db_conn_dets.DB_PORT or 5432),
					database=self.db_conn_dets.DB_NAME,
					user=self.db_conn_dets.DB_USERNAME,
					password=self.db_conn_dets.DB_USERPWD,
					options='-c search_path=' + schema
			)
			self.dbconn.set_session(autocommit=True)
			self.cur = self.dbconn.cursor()
		except Exception as e:
			self.close()
			if connects_entered:
				self.db_conn_dets.DB_USERPWD = NO_PASSWORD	# ask again next time
			msg = str(e)
			if str(self.db_conn_dets.DB_PORT) == OLD_DEFAULT_PORT:
				msg += '\nThe port is ' + OLD_DEFAULT_PORT + '. postgresdave 2.0.4 and earlier ignored it and used 5432, so try port 5432.'
			raise Exception(msg) from e

		# only offer to save details that worked
		if connects_entered:
			user_response_to_save = input('Save this password locally? (y/n) :')
			if user_response_to_save.strip().upper()[:1] == 'Y':
				dets = self.db_conn_dets
				self.saveConnectionDefaults(dets.DB_USERNAME,dets.DB_USERPWD,dets.DB_HOST,dets.DB_PORT,dets.DB_NAME,dets.DB_SCHEMA)

	def query(self,qry):
		self.execute(qry)
		return self.cur.fetchall()

	def commit(self):
		"""Commit a transaction you started.  Otherwise each statement is already committed."""
		if self.dbconn is None or self.dbconn.closed:
			return
		if not self.dbconn.autocommit:
			self.dbconn.commit()
		elif self.dbconn.info.transaction_status != TRANSACTION_STATUS_IDLE:
			self.execute('COMMIT')	# psycopg2's own commit() does nothing when autocommit is on

	def execute(self,qry,params=None):
		"""Run a query.  Pass values for %s placeholders in params."""
		try:
			begin_at = time.time() * 1000
			self._ensure_connected()
			self.cur.execute(qry,params)
			end_at = time.time() * 1000
		except Exception as e:
			raise Exception("SQL ERROR:\n\n" + str(e)) from e

		self.logquery(qry,end_at - begin_at)

	def queryone(self,select_one_fld):
		"""Return the first value of the first row.  Raises an exception if there are no rows."""
		self.execute(select_one_fld)
		try:
			retval=self.cur.fetchone()
		except Exception as e:
			raise Exception("SQL ERROR:\n\n" + str(e)) from e

		if retval is None:
			raise Exception("SQL ERROR:\n\nThe query returned no rows")
		return retval[0]

if __name__ == '__main__':
	main()

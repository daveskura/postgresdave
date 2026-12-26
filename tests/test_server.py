"""Checks against a real Postgres server.  They are skipped unless these are set:

POSTGRESDAVE_TEST_HOST, POSTGRESDAVE_TEST_PORT, POSTGRESDAVE_TEST_USER,
POSTGRESDAVE_TEST_PASSWORD and POSTGRESDAVE_TEST_DB

Use an empty test database.  A schema named pgdave_test is dropped and recreated in it.
"""
import datetime
import os
import shutil
import tempfile
import unittest
from decimal import Decimal
from unittest.mock import patch

from postgresdave_package.postgresdave import postgres_db

ENV = [os.environ.get('POSTGRESDAVE_TEST_' + name) for name in ('USER', 'PASSWORD', 'HOST', 'PORT', 'DB')]


@unittest.skipUnless(all(ENV), 'no test server')
class TestServer(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp()
        self.old = os.getcwd()
        os.chdir(self.dir)
        self.db = self.new_db()
        self.db.execute('DROP SCHEMA IF EXISTS pgdave_test CASCADE')
        self.db.execute('CREATE SCHEMA pgdave_test')

    def tearDown(self):
        self.db.close()
        os.chdir(self.old)
        shutil.rmtree(self.dir)

    def new_db(self):
        db = postgres_db()
        db.useConnectionDetails(*ENV, 'pgdave_test')
        return db

    def write(self, text, encoding='utf-8'):
        with open('in.csv', 'w', newline='', encoding=encoding) as f:
            f.write(text)
        return 'in.csv'

    def rows(self, tbl='t', order='1'):
        return self.new_rows(self.db, tbl, order)

    def new_rows(self, db, tbl='t', order='1'):
        return db.query('SELECT * FROM ' + tbl + ' ORDER BY ' + order)

    def test_connects_and_answers(self):
        self.assertIn('PostgreSQL', self.db.dbversion())
        self.assertEqual(str(self.db.queryone('SHOW port')), ENV[3])
        self.assertEqual(self.db.queryone('SELECT current_schema()'), 'pgdave_test')

    def test_text_is_kept_and_not_run_as_sql(self):
        self.db.execute('CREATE TABLE t(name text, qty int, note varchar(50))')
        self.write('name,qty,note\n"O\'Brien, ""Pat""",5,50% off %s\nx\'); DROP TABLE t; --,,\n"two\nlines",1,None\n日本,2,x\n')
        self.db.load_csv_to_table('in.csv', 't')
        self.assertEqual(self.rows(order='qty NULLS FIRST'), [
            ("x'); DROP TABLE t; --", None, ''), ('two\nlines', 1, None), ('日本', 2, 'x'), ('O\'Brien, "Pat"', 5, '50% off %s')])

    def test_types(self):
        self.db.execute('CREATE TABLE t(i int, b bigint, n numeric, f float8, flag boolean, u uuid, j jsonb, tm time, tz timestamptz, d date)')
        self.write('i,b,n,f,flag,u,j,tm,tz,d\n'
                   '5.0,1e3,1.50,2.5,true,a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11,"{""a"": 1}",10:30,2024-01-31 10:00:00+00,2024-01-31\n'
                   '7,,,,,,,,,\n')
        self.db.load_csv_to_table('in.csv', 't')
        first, second = self.rows()
        self.assertEqual(first[:5], (5, 1000, Decimal('1.50'), 2.5, True))
        self.assertEqual(first[6:8], ({'a': 1}, datetime.time(10, 30)))
        self.assertEqual(first[9], datetime.date(2024, 1, 31))
        self.assertEqual(second, (7,) + (None,) * 9)

    def test_date_formats_in_comments(self):
        self.db.execute('CREATE TABLE t(n int, d date, ts timestamp, iso timestamp, z timestamptz)')
        self.db.execute("COMMENT ON COLUMN t.d IS 'first order [DD/MM/YYYY]'")
        self.db.execute("COMMENT ON COLUMN t.ts IS '[DD.MM.YYYY HH24:MI]'")
        self.db.execute("COMMENT ON COLUMN t.iso IS '[YYYY-MM-DD\"T\"HH24:MI:SS]'")
        self.db.execute("COMMENT ON COLUMN t.z IS 'time zone [UTC]'")
        self.write('n,d,ts,iso,z\n1,03/02/2024,03.02.2024 14:05,2024-02-03T14:05:06,2024-02-03 00:00\n2,,,,\n')
        self.db.load_csv_to_table('in.csv', 't')
        rows = self.rows()
        self.assertEqual(rows[0][1:4], (datetime.date(2024, 2, 3), datetime.datetime(2024, 2, 3, 14, 5), datetime.datetime(2024, 2, 3, 14, 5, 6)))
        self.assertEqual(rows[1], (2, None, None, None, None))

    def test_columns_match_by_name(self):
        self.db.execute('CREATE TABLE t(id int, address1 text, address2 text, "Mixed Case" text, "100%" text)')
        self.write('address2,Mixed Case,ID,address1,100%\nb,m,1,a,p\n')
        self.db.load_csv_to_table('in.csv', 't')
        self.assertEqual(self.rows(), [(1, 'a', 'b', 'm', 'p')])

    def test_columns_that_lost_their_digits(self):
        self.db.execute('CREATE TABLE t(address text)')
        self.db.load_csv_to_table(self.write('address1\na\n'), 't')
        self.assertEqual(self.rows(), [('a',)])

    def test_bad_files_do_not_touch_the_table(self):
        self.db.execute('CREATE TABLE t(a int, b int)')
        self.db.execute('INSERT INTO t VALUES (9,9)')
        for text in ('', 'a,nope\n1,2\n', 'a,b\n1,2,3\n'):
            with self.assertRaises(ValueError):
                self.db.load_csv_to_table(self.write(text), 't')
        with self.assertRaises(FileNotFoundError):
            self.db.load_csv_to_table('missing.csv', 't')
        with self.assertRaisesRegex(Exception, 'invalid input syntax'):
            self.db.load_csv_to_table(self.write('a,b\n' + '1,2\n' * 600 + 'x,2\n'), 't')
        self.assertEqual(self.rows(), [(9, 9)])
        self.assertEqual(self.new_rows(self.new_db()), [(9, 9)])

    def test_short_rows_load_as_null(self):
        self.db.execute('CREATE TABLE t(a int, b int)')
        self.db.load_csv_to_table(self.write('a,b\n1\n'), 't')
        self.assertEqual(self.rows(), [(1, None)])

    def test_many_rows_append_extra_fields_and_other_schema(self):
        self.db.execute('CREATE TABLE t(src text, a int)')
        self.write('a\n' + ''.join(str(i) + '\n' for i in range(1201)))
        self.db.load_csv_to_table('in.csv', 'pgdave_test.t', False, ',', 'src,a', {'src': 'one'})
        self.db.load_csv_to_table('in.csv', 't', False, ',', '', {'src': 'two'})
        self.assertEqual(self.db.query('SELECT src,count(*),sum(a) FROM t GROUP BY src ORDER BY src'), [('one', 1201, 720600), ('two', 1201, 720600)])

    def test_load_inside_callers_transaction(self):
        self.db.execute('CREATE TABLE t(a int)')
        self.db.execute('BEGIN')
        self.db.execute('INSERT INTO t VALUES (1)')
        with self.assertRaises(Exception):
            self.db.load_csv_to_table(self.write('a\nx\n'), 't')
        self.db.load_csv_to_table(self.write('a\n2\n'), 't', False)
        other = self.new_db()
        self.assertEqual(self.new_rows(other), [])
        self.db.commit()
        self.assertEqual(self.new_rows(other), [(1,), (2,)])
        other.close()

    def test_autocommit_off(self):
        self.db.execute('CREATE TABLE t(a int)')
        self.db.dbconn.autocommit = False
        self.db.load_csv_to_table(self.write('a\n2\n'), 't')
        self.db.commit()
        self.assertEqual(self.new_rows(self.new_db()), [(2,)])

    def test_ctrl_c_undoes_the_load(self):
        self.db.execute('CREATE TABLE t(a int)')
        self.db.execute('INSERT INTO t VALUES (9)')
        with patch.object(self.db, 'csv_value', side_effect=KeyboardInterrupt), self.assertRaises(KeyboardInterrupt):
            self.db.load_csv_to_table(self.write('a\n1\n'), 't')
        self.assertEqual(self.rows(), [(9,)])   # connects again

    def test_lost_connection(self):
        self.db.execute('CREATE TABLE t(a int)')
        self.db.execute('INSERT INTO t VALUES (9)')
        other = self.new_db()
        real = self.db.csv_value

        def cut(val, fld):
            other.execute('SELECT pg_terminate_backend(%s)', (self.db.dbconn.info.backend_pid,))
            self.db.csv_value = real
            return real(val, fld)
        self.db.csv_value = cut
        with self.assertRaises(Exception):
            self.db.load_csv_to_table(self.write('a\n1\n'), 't')
        self.assertEqual(self.rows(), [(9,)])
        other.close()

    def test_export_round_trip(self):
        self.db.execute('CREATE TABLE t(a int, b text)')
        self.db.execute('INSERT INTO t VALUES (%s,%s),(2,NULL)', (1, 'é, "q"\nnext'))
        self.db.export_table_to_csv('out.csv', 't')
        before = self.rows()
        self.db.load_csv_to_table('out.csv', 't')
        self.assertEqual(self.rows(), before)
        self.assertEqual(self.db.export_query_to_str('SELECT a, a+1 AS n FROM t ORDER BY a', '\t'), 'a\tn\n1\t2\n2\t3\n')
        self.db.export_query_to_csv('SELECT 1 AS a, 2 AS b', 'two.csv', '||')
        with open('two.csv') as f:
            self.assertEqual(f.read(), 'a||b\n1||2\n')
        with self.assertRaisesRegex(Exception, 'does not exist'):
            self.db.export_table_to_csv('out.csv', 'missing')

    def test_queryone_and_errors(self):
        self.assertEqual(self.db.queryone("SELECT '50%'"), '50%')
        with self.assertRaisesRegex(Exception, 'no rows'):
            self.db.queryone('SELECT 1 WHERE false')
        with self.assertRaisesRegex(Exception, 'SQL ERROR'):
            self.db.query('SELECT nope')

    def test_works_again_after_close(self):
        self.db.close()
        self.assertEqual(self.db.queryone('SELECT 1'), 1)

    def test_query_log(self):
        self.db.enable_logging = True
        self.db.queryone("SELECT '日本'")
        with open('.querylog', encoding='utf-8') as f:
            self.assertIn('日本', f.read())

    def test_file_in_this_computers_encoding(self):
        self.db.execute('CREATE TABLE t(a text)')
        self.db.load_csv_to_table(self.write('a\ncafé\n', 'cp1252'), 't', encoding='cp1252')
        self.assertEqual(self.rows(), [('café',)])


if __name__ == '__main__':
    unittest.main()

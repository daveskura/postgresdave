"""Checks for connecting and saved connections.  No Postgres server is needed."""
import os
import shutil
import tempfile
import unittest
from unittest.mock import MagicMock, patch

from garbledave_package.garbledave import garbledave
from postgresdave_package import postgresdave
from postgresdave_package.postgresdave import NO_PASSWORD, postgres_db

CONFIG = postgresdave.CONFIG_FILENAME


class TestConnection(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp()
        self.old = os.getcwd()
        os.chdir(self.dir)
        patcher = patch.object(postgresdave.psycopg2, 'connect', side_effect=lambda **kw: MagicMock(closed=0))
        self.connect = patcher.start()
        self.addCleanup(patcher.stop)

    def tearDown(self):
        os.chdir(self.old)
        shutil.rmtree(self.dir)

    def save(self, *lines):
        with open(CONFIG, 'w', encoding='utf-8') as f:
            f.write(''.join(garbledave().garbleit(line) + '\n' for line in lines))

    def answer(self, *answers, pwd=''):
        return (patch('builtins.input', side_effect=list(answers)),
                patch.object(postgresdave.getpass, 'getpass', return_value=pwd))

    def test_port_is_used(self):
        postgres_db().useConnectionDetails('u', 'p', 'h', '6000', 'd', 'my schema')
        args = self.connect.call_args[1]
        self.assertEqual((args['port'], args['host'], args['user'], args['password'], args['database']), (6000, 'h', 'u', 'p', 'd'))
        self.assertEqual(args['options'], '-c search_path=my\\ schema')

    def test_no_password_is_built_in(self):
        self.assertEqual(postgres_db().db_conn_dets.DB_USERPWD, NO_PASSWORD)
        prompts, pwd = self.answer('', '', '', '', '', 'n')
        with prompts, pwd:
            postgres_db().connect()
        args = self.connect.call_args[1]
        self.assertEqual((args['password'], args['port'], args['user']), ('', 5432, 'postgres'))
        self.assertFalse(os.path.exists(CONFIG))

    def test_typed_details_can_be_saved(self):
        prompts, pwd = self.answer('h', '6001', 'd', 's', 'u', 'y', pwd='a - b')
        with prompts, pwd:
            postgres_db('work').connect()
        dets = postgres_db('work').db_conn_dets
        self.assertTrue(dets.settings_loaded_from_file)
        self.assertEqual((dets.DB_USERNAME, dets.DB_USERPWD, dets.DB_HOST, dets.DB_PORT, dets.DB_NAME, dets.DB_SCHEMA),
                         ('u', 'a - b', 'h', '6001', 'd', 's'))

    def test_failed_typed_details_are_asked_for_again(self):
        self.connect.side_effect = RuntimeError('refused')
        db = postgres_db()
        for _ in range(2):
            prompts, pwd = self.answer('', '', '', '', '', pwd='wrong')
            with prompts as asked, pwd, self.assertRaisesRegex(Exception, 'refused'):
                db.connect()
            self.assertEqual(asked.call_count, 5)

    def test_saving_again_replaces_only_that_name(self):
        self.save('default - u - old - h - 5432 - d - public', 'other - u - keep - h - 5432 - d - public')
        postgres_db().savepwd('new')
        self.assertEqual(postgres_db().db_conn_dets.DB_USERPWD, 'new')
        self.assertEqual(postgres_db('other').db_conn_dets.DB_USERPWD, 'keep')
        with open(CONFIG) as f:
            self.assertEqual(len(f.read().splitlines()), 2)

    def test_newest_line_wins_in_files_from_older_versions(self):
        self.save('default - u - first - h - 5432 - d - ', 'default - u - second - h - 5432 - d - ')
        dets = postgres_db().db_conn_dets
        self.assertEqual((dets.DB_USERPWD, dets.DB_SCHEMA), ('second', 'public'))

    def test_failed_connection_keeps_the_saved_file_and_explains_the_old_port(self):
        self.save('default - u - p - h - 1532 - d - public')
        self.connect.side_effect = RuntimeError('refused')
        with self.assertRaisesRegex(Exception, 'try port 5432'):
            postgres_db().connect()
        self.assertTrue(os.path.exists(CONFIG))

    def test_open_connection_is_kept_but_new_details_replace_it(self):
        db = postgres_db('default', 'p')
        db.connect()
        first = db.dbconn
        db.connect()
        self.assertIs(db.dbconn, first)
        db.useConnectionDetails('u', 'p', 'other', 5432, 'd')
        first.close.assert_called_once()
        self.assertEqual(self.connect.call_args[1]['host'], 'other')

    def test_close_and_commit_are_safe_when_not_connected(self):
        db = postgres_db('default', 'p')
        db.close()
        db.commit()
        db.connect()
        db.close()
        db.close()
        self.assertIsNone(db.dbconn)

    def test_password_is_not_shown(self):
        db = postgres_db('default', 'sekrit')
        db.db_conn_dets.DB_PORT = 5432
        self.assertNotIn('sekrit', db.dbstr())


if __name__ == '__main__':
    unittest.main()

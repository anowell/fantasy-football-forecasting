import os
from pathlib import Path
import stat
import tempfile
import unittest
from unittest.mock import patch

from login_espn import cookie_header, save_credentials
from sync_espn import credentials


class LoginTests(unittest.TestCase):
    def test_replaces_old_session_without_losing_other_settings_and_restricts_permissions(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / '.env'
            path.write_text('# local settings\nSPORTSDATAIO_API_KEY=other-value\nESPN_SWID=old\nexport ESPN_S2=old\nESPN_SWID=duplicate\n')
            path.chmod(0o644)
            save_credentials(path, {'ESPN_SWID': '{new-id}', 'ESPN_S2': 'new-session%2F'})
            text = path.read_text()
            self.assertIn('SPORTSDATAIO_API_KEY=other-value', text)
            self.assertIn('# local settings', text)
            self.assertEqual(text.count('ESPN_SWID='), 1)
            self.assertNotIn('old', text)
            self.assertEqual(stat.S_IMODE(path.stat().st_mode), 0o600)
            with patch.dict(os.environ, {'ESPN_SWID': 'old-process', 'ESPN_S2': 'old-process'}):
                self.assertEqual(credentials(path), 'SWID={new-id}; espn_s2=new-session%2F')

    def test_invalid_cookie_does_not_replace_saved_credentials(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / '.env'
            path.write_text('OTHER=keep\n')
            for invalid in ['', 'line\nbreak', "quote'value", 'injected;cookie']:
                with self.assertRaises(ValueError):
                    save_credentials(path, {'ESPN_SWID': 'id', 'ESPN_S2': invalid})
                self.assertEqual(path.read_text(), 'OTHER=keep\n')

    def test_requires_complete_pair(self):
        with self.assertRaises(ValueError):
            cookie_header({'ESPN_SWID': 'id'})


if __name__ == '__main__':
    unittest.main()

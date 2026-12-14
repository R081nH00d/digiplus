import sqlite3
import unittest
from datetime import datetime, timezone
from pipeline import delta, ingest, merge_incidents, normalize_prb


class PipelineTests(unittest.TestCase):
    def test_counter_delta_restart_and_initial_value(self):
        self.assertEqual(delta(None, 500), 0)
        self.assertEqual(delta(100, 130), 30)
        self.assertEqual(delta(130, 5), 5)

    def test_duplicate_uses_highest_sequence_and_drops_too_late_rows(self):
        db = sqlite3.connect(':memory:')
        t0 = datetime(2026, 12, 7, tzinfo=timezone.utc)
        def iso(hours):
            return t0.replace(hour=hours % 24, day=7 + hours // 24).isoformat().replace('+00:00', 'Z')
        rows = [
            ['1', iso(0), 'A-1', '100', '20', '1', '0', '1', '300'],
            ['3', iso(0), 'A-1', '150', '30', '2', '0', '1', '300'],
            ['2', iso(0), 'A-1', '125', '25', '1', '0', '1', '300'],
            ['4', iso(4), 'A-1', '200', '40', '2', '0', '1', '300'],
            ['5', iso(0), 'A-1', '190', '35', '2', '0', '1', '300'],
        ]
        start, end, unique, raw, late = ingest(db, iter(rows))
        self.assertEqual((unique, raw, late), (2, 5, 1))
        self.assertEqual(db.execute('SELECT q,b FROM k WHERE t=?', (start,)).fetchone(), (3, 150))
        db.close()

    def test_prb_dictionary_correction(self):
        self.assertAlmostEqual(normalize_prb(0.995, 'CHARLIE'), 99.5)
        self.assertEqual(normalize_prb(99.5, 'ALPHA'), 99.5)

    def test_overlap_grouping_and_full_window_planned_rule(self):
        events = merge_incidents([
            ('SITE-A', 0, 3, 'A-1'), ('SITE-A', 2, 5, 'A-2'),
            ('SITE-A', 6, 9, 'A-3'), ('SITE-B', 1, 4, 'B-1')
        ], [('SITE-A', 0, 5, 'CHG-1'), ('SITE-A', 6, 8, 'CHG-2')])
        by_site_start = {(e['site'], e['start']): e for e in events}
        self.assertEqual(by_site_start['SITE-A', 0]['cells'], ['A-1', 'A-2'])
        self.assertEqual(by_site_start['SITE-A', 0]['ticket'], 'CHG-1')
        self.assertIsNone(by_site_start['SITE-A', 6]['ticket'])
        self.assertIsNone(by_site_start['SITE-B', 1]['ticket'])


if __name__ == '__main__':
    unittest.main()

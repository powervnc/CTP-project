import copy
import os
import unittest

os.environ.setdefault('KAFKA_BOOTSTRAP_SERVERS', 'unused')  # processor.py reads it on import; no broker is contacted

from gtfs_fixture import TZ, local, make_gtfs_zip
from processor import with_delays
from static_gtfs import load_timetable


def trip_update(trip_id: str, stops: list[tuple[int, str, int | None]], start_date: str = '20261121') -> dict:
    """A trip update shaped like ingestion's records: stops are (stop_sequence, stop_id, predicted arrival)."""
    return {
        'vehicle_id': '226', 'route_id': '20', 'trip_id': trip_id, 'start_date': start_date,
        'stops': [{'stop_id': stop_id, 'stop_sequence': seq, 'arrival_time': arrival, 'departure_time': None,
                   'delay': None} for seq, stop_id, arrival in stops],
    }


class WithDelaysTests(unittest.TestCase):
    def setUp(self) -> None:
        self.timetable = load_timetable(make_gtfs_zip())

    def run_with_delays(self, record: dict) -> dict:
        return with_delays(self.timetable, TZ, record)

    def test_late_and_early(self) -> None:
        out = self.run_with_delays(trip_update('20_1_S_6_1240', [
            (0, '70', local(2026, 11, 21, 12, 40, 30)),  # 30 s late
            (8, '211', local(2026, 11, 21, 13, 27)),  # 2 min early
        ]))
        self.assertEqual(out['match'], 'exact')
        self.assertEqual([s['delay'] for s in out['stops']], [30, -120])
        self.assertEqual(out['stops'][1]['scheduled_arrival'], local(2026, 11, 21, 13, 29))

    def test_stop_after_midnight(self) -> None:
        out = self.run_with_delays(trip_update('20_0_S_18_2350', [(1, '11', local(2026, 11, 22, 0, 11))]))
        self.assertEqual(out['stops'][0]['delay'], 60)

    def test_frequency_trip_has_no_delay(self) -> None:
        out = self.run_with_delays(trip_update('183_0_S_freq', [(1, '224', local(2026, 11, 21, 14, 20))]))
        self.assertEqual(out['match'], 'frequency')
        self.assertIsNone(out['stops'][0]['scheduled_arrival'])
        self.assertIsNone(out['stops'][0]['delay'])

    def test_unknown_trip_has_no_delay(self) -> None:
        out = self.run_with_delays(trip_update('999_0_S_1_0800', [(0, '1', local(2026, 11, 21, 8))]))
        self.assertEqual(out['match'], 'none')
        self.assertIsNone(out['stops'][0]['delay'])

    def test_stop_missing_from_the_trip_has_no_delay(self) -> None:
        out = self.run_with_delays(trip_update('20_1_S_6_1240', [(99, '999', local(2026, 11, 21, 13))]))
        self.assertEqual(out['match'], 'exact')
        self.assertIsNone(out['stops'][0]['delay'])

    def test_departure_only_prediction_keeps_the_schedule_but_no_delay(self) -> None:
        out = self.run_with_delays(trip_update('20_1_S_6_1240', [(8, '211', None)]))
        self.assertEqual(out['stops'][0]['scheduled_arrival'], local(2026, 11, 21, 13, 29))
        self.assertIsNone(out['stops'][0]['delay'])

    def test_keeps_the_other_fields_and_leaves_the_input_unchanged(self) -> None:
        record = trip_update('20_1_S_6_1240', [(8, '211', local(2026, 11, 21, 13, 30))])
        original = copy.deepcopy(record)
        out = self.run_with_delays(record)
        self.assertEqual(record, original)
        self.assertEqual((out['vehicle_id'], out['trip_id'], out['stops'][0]['stop_id']), ('226', '20_1_S_6_1240', '211'))


if __name__ == '__main__':
    unittest.main()

import copy
import os
import unittest

os.environ.setdefault('KAFKA_BOOTSTRAP_SERVERS', 'unused')  # processor.py reads it on import; no broker is contacted

from gtfs_fixture import TZ, local, make_gtfs_zip
from processor import MOVING_MIN_KMH, STALE_AFTER_S, with_delays, with_names, with_vehicle_state
from static_gtfs import load_stop_names, load_timetable


def trip_update(trip_id: str, stops: list[tuple[int, str, int | None]], start_date: str = '20261121') -> dict:
    """A trip update shaped like ingestion's records: stops are (stop_sequence, stop_id, predicted arrival)."""
    return {
        'vehicle_id': '226', 'route_id': '20', 'trip_id': trip_id, 'start_date': start_date,
        'stops': [{'stop_id': stop_id, 'stop_sequence': seq, 'arrival_time': arrival, 'departure_time': None,
                   'delay': None} for seq, stop_id, arrival in stops],
    }


def position(trip_id: str = '20_1_S_6_1240', stop_id: str = '211', speed_ms: float = 10.0, age_s: int = 30) -> dict:
    """A vehicle position shaped like ingestion's records, reported age_s seconds before the feed."""
    feed_ts = local(2026, 11, 21, 13, 25)
    return {
        'vehicle_id': '226', 'route_id': '20', 'trip_id': trip_id, 'start_date': '20261121', 'stop_id': stop_id,
        'stop_sequence': 8, 'status': 'IN_TRANSIT_TO', 'lat': 46.77, 'lon': 23.6, 'bearing': 90.0,
        'speed_ms': speed_ms, 'ts': feed_ts - age_s, 'feed_ts': feed_ts,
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


class WithVehicleStateTests(unittest.TestCase):
    # Thresholds come from processor (environment or defaults), so the tests hold for any configured value

    def test_speed_in_kmh(self) -> None:
        self.assertEqual(with_vehicle_state(position(speed_ms=10.0))['speed_kmh'], 36.0)

    def test_moving_from_the_threshold_up(self) -> None:
        at_threshold = MOVING_MIN_KMH / 3.6
        self.assertTrue(with_vehicle_state(position(speed_ms=at_threshold))['moving'])
        self.assertFalse(with_vehicle_state(position(speed_ms=at_threshold * 0.9))['moving'])
        self.assertFalse(with_vehicle_state(position(speed_ms=0.0))['moving'])

    def test_age_and_stale(self) -> None:
        at_limit = with_vehicle_state(position(age_s=STALE_AFTER_S))
        self.assertEqual(at_limit['age_s'], STALE_AFTER_S)
        self.assertFalse(at_limit['stale'])
        self.assertTrue(with_vehicle_state(position(age_s=STALE_AFTER_S + 1))['stale'])

    def test_keeps_the_other_fields_and_leaves_the_input_unchanged(self) -> None:
        record = position()
        original = copy.deepcopy(record)
        out = with_vehicle_state(record)
        self.assertEqual(record, original)
        self.assertEqual({k: out[k] for k in record}, record)


class WithNamesTests(unittest.TestCase):
    def setUp(self) -> None:
        z = make_gtfs_zip()
        self.timetable = load_timetable(z)
        self.stop_names = load_stop_names(z)

    def run_with_names(self, record: dict) -> dict:
        return with_names(self.timetable, self.stop_names, record)

    def test_position_gets_line_destination_and_stop_name(self) -> None:
        out = self.run_with_names(position())
        self.assertEqual((out['line'], out['headsign'], out['stop_name']), ('28B', 'VIVO Sosire', 'Peana'))

    def test_frequency_trip_is_named_too(self) -> None:
        out = self.run_with_names(position(trip_id='183_0_S_freq', stop_id='224'))
        self.assertEqual((out['line'], out['headsign'], out['stop_name']), ('A1', 'Aeroport Terminal', 'Central'))

    def test_unknown_trip_and_stop_give_none(self) -> None:
        out = self.run_with_names(position(trip_id='999_0_S_1_0800', stop_id='999'))
        self.assertEqual((out['line'], out['headsign'], out['stop_name']), (None, None, None))

    def test_trip_update_names_every_stop(self) -> None:
        record = trip_update('20_1_S_6_1240', [(0, '70', None), (8, '211', None)])
        original = copy.deepcopy(record)
        out = self.run_with_names(record)
        self.assertEqual((out['line'], out['headsign']), ('28B', 'VIVO Sosire'))
        self.assertEqual([s['stop_name'] for s in out['stops']], ['Polus Center', 'Peana'])
        self.assertNotIn('stop_name', out)  # a trip update has no single stop of its own
        self.assertEqual(record, original)


if __name__ == '__main__':
    unittest.main()

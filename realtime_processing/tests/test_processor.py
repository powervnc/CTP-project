import copy
import os
import unittest

os.environ.setdefault('KAFKA_BOOTSTRAP_SERVERS', 'unused')  # processor.py reads it on import; no broker is contacted

from gtfs_fixture import TZ, local, make_gtfs_zip
from processor import (MOVING_MIN_KMH, STALE_AFTER_S, detect_arrivals, find_arrivals, predict_arrivals, with_delays,
                       with_names, with_vehicle_state)
from static_gtfs import load_stop_names, load_timetable


def trip_update(trip_id: str, stops: list[tuple[int, str, int | None]], start_date: str = '20261121',
                feed_ts: int = 0) -> dict:
    """A trip update shaped like ingestion's records: stops are (stop_sequence, stop_id, predicted arrival)."""
    return {
        'vehicle_id': '226', 'route_id': '20', 'trip_id': trip_id, 'start_date': start_date,
        'stops': [{'stop_id': stop_id, 'stop_sequence': seq, 'arrival_time': arrival, 'departure_time': None,
                   'delay': None} for seq, stop_id, arrival in stops],
        'ts': feed_ts, 'feed_ts': feed_ts,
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
        self.assertEqual((out['line'], out['direction'], out['headsign'], out['stop_name']), ('28B', 1, 'VIVO Sosire', 'Peana'))

    def test_frequency_trip_is_named_too(self) -> None:
        out = self.run_with_names(position(trip_id='183_0_S_freq', stop_id='224'))
        self.assertEqual((out['line'], out['headsign'], out['stop_name']), ('A1', 'Aeroport Terminal', 'Central'))

    def test_unknown_trip_and_stop_give_none(self) -> None:
        out = self.run_with_names(position(trip_id='999_0_S_1_0800', stop_id='999'))
        self.assertEqual((out['line'], out['direction'], out['headsign'], out['stop_name']), (None, None, None, None))

    def test_trip_update_names_every_stop(self) -> None:
        record = trip_update('20_1_S_6_1240', [(0, '70', None), (8, '211', None)])
        original = copy.deepcopy(record)
        out = self.run_with_names(record)
        self.assertEqual((out['line'], out['headsign']), ('28B', 'VIVO Sosire'))
        self.assertEqual([s['stop_name'] for s in out['stops']], ['Polus Center', 'Peana'])
        self.assertNotIn('stop_name', out)  # a trip update has no single stop of its own
        self.assertEqual(record, original)


class DetectArrivalsTests(unittest.TestCase):
    # Trip 20_1_S_6_1240 is scheduled at stop 0 ('70') at 12:40 and stop 8 ('211') at 13:29; 1-7 aren't in the fixture
    T0 = local(2026, 11, 21, 12, 41)

    def setUp(self) -> None:
        z = make_gtfs_zip()
        self.timetable = load_timetable(z)
        self.stop_names = load_stop_names(z)

    def update(self, first_stops: tuple[int, ...], at: int, trip_id: str = '20_1_S_6_1240',
               start_date: str = '20261121') -> dict:
        """An enriched trip update (as the pipeline hands it over) listing these upcoming stop sequences, `at` s after T0."""
        stop_ids = {0: '70', 8: '211'}
        record = trip_update(trip_id, [(seq, stop_ids.get(seq, f'x{seq}'), None) for seq in first_stops],
                             start_date, feed_ts=self.T0 + at)
        return with_names(self.timetable, self.stop_names, with_delays(self.timetable, TZ, record))

    def run_updates(self, *updates: dict) -> tuple[dict | None, list[list[dict]]]:
        """Feed updates through detect_arrivals like the stream would; returns the final state and each step's arrivals."""
        state, found = None, []
        for u in updates:
            state, arrivals = detect_arrivals(state, u)
            found.append(arrivals)
        return state, found

    def test_first_update_only_remembers(self) -> None:
        state, found = self.run_updates(self.update((0, 8), at=0))
        self.assertEqual(found, [[]])
        self.assertEqual((state['trip_id'], state['feed_ts']), ('20_1_S_6_1240', self.T0))

    def test_dropped_stop_is_an_arrival(self) -> None:
        _, found = self.run_updates(self.update((0, 8), at=0), self.update((8,), at=50))
        self.assertEqual(len(found[1]), 1)
        a = found[1][0]
        self.assertEqual((a['stop_sequence'], a['stop_id'], a['stop_name'], a['line']), (0, '70', 'Polus Center', '28B'))
        self.assertEqual((a['arrived_at'], a['window_s']), (self.T0 + 50, 50))
        self.assertEqual(a['scheduled_arrival'], local(2026, 11, 21, 12, 40))
        self.assertEqual(a['delay'], 60 + 50)  # scheduled 12:40, arrived 12:41:50

    def test_window_starts_at_the_latest_update(self) -> None:
        _, found = self.run_updates(self.update((0, 8), at=0), self.update((0, 8), at=50), self.update((8,), at=100))
        self.assertEqual(found[1], [])
        self.assertEqual(found[2][0]['window_s'], 50)

    def test_several_stops_dropped_at_once_share_the_time(self) -> None:
        _, found = self.run_updates(self.update((0, 1, 2, 8), at=0), self.update((2, 8), at=50))
        self.assertEqual([a['stop_sequence'] for a in found[1]], [0, 1])
        self.assertEqual({a['arrived_at'] for a in found[1]}, {self.T0 + 50})
        self.assertIsNone(found[1][1]['delay'])  # stop 1 has no scheduled time to compare with

    def test_going_back_is_ignored_and_does_not_repeat_an_arrival(self) -> None:
        state, found = self.run_updates(self.update((0, 1, 8), at=0), self.update((1, 8), at=50),
                                        self.update((0, 1, 8), at=100), self.update((1, 8), at=150))
        self.assertEqual([[a['stop_sequence'] for a in step] for step in found], [[], [0], [], []])
        self.assertEqual(state['feed_ts'], self.T0 + 150)

    def test_new_trip_starts_over(self) -> None:
        # The other direction of the line, already further along than stop 0: still nothing was reached
        state, found = self.run_updates(self.update((0, 8), at=0), self.update((1,), at=50, trip_id='20_0_S_18_2350'))
        self.assertEqual(found, [[], []])
        self.assertEqual(state['trip_id'], '20_0_S_18_2350')

    def test_rematch_to_another_trip_of_the_line_carries_on(self) -> None:
        # Like bus 101 on line 25: CTP moved it to the run 5 min earlier while the stop it reached dropped off
        state, found = self.run_updates(self.update((0, 1, 8), at=0), self.update((1, 8), at=50, trip_id='20_1_S_5_1235'),
                                        self.update((8,), at=100, trip_id='20_1_S_5_1235'))
        self.assertEqual([[(a['stop_sequence'], a['trip_id']) for a in step] for step in found],
                         [[], [(0, '20_1_S_6_1240')], [(1, '20_1_S_5_1235')]])
        self.assertEqual(found[1][0]['scheduled_arrival'], local(2026, 11, 21, 12, 40))  # the schedule it was listed under
        self.assertEqual(state['trip_id'], '20_1_S_5_1235')

    def test_new_run_of_the_line_in_the_same_direction_starts_over(self) -> None:
        state, found = self.run_updates(self.update((8,), at=0), self.update((0, 8), at=50, trip_id='20_1_S_5_1235'))
        self.assertEqual(found, [[], []])
        self.assertEqual((state['trip_id'], state['feed_ts']), ('20_1_S_5_1235', self.T0 + 50))

    def test_same_trip_on_the_next_day_starts_over(self) -> None:
        _, found = self.run_updates(self.update((8,), at=0), self.update((0, 8), at=50, start_date='20261122'),
                                    self.update((8,), at=100, start_date='20261122'))
        self.assertEqual([[a['stop_sequence'] for a in step] for step in found], [[], [], [0]])

    def test_frequency_trip_is_skipped(self) -> None:
        state, found = self.run_updates(self.update((0, 1), at=0, trip_id='183_0_S_freq'),
                                        self.update((1,), at=50, trip_id='183_0_S_freq'))
        self.assertEqual((state, found), (None, [[], []]))


class PredictArrivalsTests(unittest.TestCase):
    def setUp(self) -> None:
        z = make_gtfs_zip()
        timetable = load_timetable(z)
        record = trip_update('20_1_S_6_1240', [(0, '70', local(2026, 11, 21, 12, 41)), (5, 'x5', local(2026, 11, 21, 13)),
                                               (8, '211', None)], feed_ts=local(2026, 11, 21, 12, 39))
        self.ctp = with_names(timetable, load_stop_names(z), with_delays(timetable, TZ, record))  # a trip_delays record

    def test_same_shape_as_trip_delays(self) -> None:
        ours = predict_arrivals(self.ctp)
        self.assertEqual(ours.keys(), self.ctp.keys())
        self.assertEqual([s.keys() for s in ours['stops']], [s.keys() for s in self.ctp['stops']])

    def test_delay_follows_our_prediction(self) -> None:
        for s in predict_arrivals(self.ctp)['stops']:
            expected = s['arrival_time'] - s['scheduled_arrival'] if s['arrival_time'] and s['scheduled_arrival'] else None
            self.assertEqual(s['delay'], expected)

    def test_for_now_copies_ctps_predictions(self) -> None:
        # Placeholder behaviour: replace this test when our own model goes in
        original = copy.deepcopy(self.ctp)
        self.assertEqual(predict_arrivals(self.ctp), self.ctp)
        self.assertEqual(self.ctp, original)


class FakeState:
    """Stands in for Quix's per-key State: get / set / delete on a dict."""
    def __init__(self) -> None:
        self.values: dict = {}

    def get(self, key: str, default=None):
        return self.values.get(key, default)

    def set(self, key: str, value) -> None:
        self.values[key] = value

    def delete(self, key: str) -> None:
        self.values.pop(key, None)


class FindArrivalsTests(unittest.TestCase):
    T0 = DetectArrivalsTests.T0
    setUp = DetectArrivalsTests.setUp
    update = DetectArrivalsTests.update

    def test_keeps_the_state_between_updates(self) -> None:
        state = FakeState()
        self.assertEqual(find_arrivals(self.update((0, 8), at=0), state), [])
        self.assertEqual(state.values['last_update']['feed_ts'], self.T0)
        self.assertEqual([a['stop_sequence'] for a in find_arrivals(self.update((8,), at=50), state)], [0])

    def test_frequency_trip_clears_the_state(self) -> None:
        state = FakeState()
        find_arrivals(self.update((0, 8), at=0), state)
        find_arrivals(self.update((0, 1), at=50, trip_id='183_0_S_freq'), state)
        self.assertEqual(state.values, {})


if __name__ == '__main__':
    unittest.main()

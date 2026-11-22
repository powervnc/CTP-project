import unittest

from gtfs_fixture import TZ, local, make_gtfs_zip
from static_gtfs import StopTime, load_timetable, load_timezone, match_trip


class LoadTimetableTests(unittest.TestCase):
    def setUp(self) -> None:
        self.timetable = load_timetable(make_gtfs_zip())

    def test_trip_gets_its_fields_from_trips_and_routes(self) -> None:
        trip = self.timetable['20_1_S_6_1240']
        self.assertEqual((trip.route_id, trip.line, trip.headsign, trip.direction, trip.service),
                         ('20', '28B', 'VIVO Sosire', 1, 'S'))

    def test_stops_are_indexed_by_sequence(self) -> None:
        stops = self.timetable['20_1_S_6_1240'].stops
        self.assertEqual(stops[8], StopTime(8, '211', '13:29:00'))
        self.assertEqual(self.timetable['20_1_S_6_1240'].departs, '12:40:00')

    def test_frequency_trips_get_their_headway(self) -> None:
        self.assertEqual(self.timetable['183_0_S_freq'].headway_secs, 3600)
        self.assertIsNone(self.timetable['20_1_S_6_1240'].headway_secs)

    def test_frequencies_file_is_optional(self) -> None:
        timetable = load_timetable(make_gtfs_zip(without=('frequencies.txt',)))
        self.assertIsNone(timetable['183_0_S_freq'].headway_secs)

    def test_timezone_comes_from_agency(self) -> None:
        self.assertEqual(load_timezone(make_gtfs_zip()), TZ)


class MatchTripTests(unittest.TestCase):
    def setUp(self) -> None:
        self.timetable = load_timetable(make_gtfs_zip())

    def test_exact(self) -> None:
        trip, how = match_trip(self.timetable, '20_1_S_6_1240')
        self.assertEqual((trip.trip_id, how), ('20_1_S_6_1240', 'exact'))

    def test_frequency(self) -> None:
        trip, how = match_trip(self.timetable, '183_0_S_freq')
        self.assertEqual((trip.trip_id, how), ('183_0_S_freq', 'frequency'))

    def test_unknown_trip(self) -> None:
        self.assertEqual(match_trip(self.timetable, '20_1_S_6_1245'), (None, 'none'))


class ScheduledAtTests(unittest.TestCase):
    def test_converts_to_unix_time_on_the_service_day(self) -> None:
        self.assertEqual(StopTime(8, '211', '13:29:00').scheduled_at('20261121', TZ), local(2026, 11, 21, 13, 29))

    def test_stop_after_midnight_lands_on_the_next_calendar_day(self) -> None:
        self.assertEqual(StopTime(1, '11', '24:10:00').scheduled_at('20261121', TZ), local(2026, 11, 22, 0, 10))


if __name__ == '__main__':
    unittest.main()

import unittest

from gtfs_fixture import TZ, local, make_gtfs_zip
from gtfs_helpers import parse_gtfs_time, read_csv, service_day_origin


class ParseGtfsTimeTests(unittest.TestCase):
    def test_normal_time(self) -> None:
        self.assertEqual(parse_gtfs_time('13:29:00'), 13 * 3600 + 29 * 60)

    def test_time_past_midnight(self) -> None:
        self.assertEqual(parse_gtfs_time('24:10:00'), 24 * 3600 + 10 * 60)


class ServiceDayOriginTests(unittest.TestCase):
    def test_is_local_midnight_on_a_normal_day(self) -> None:
        self.assertEqual(service_day_origin('20261121', TZ), local(2026, 11, 21))

    def test_wall_clock_holds_when_clocks_go_back(self) -> None:
        # 25 Oct 2026, 04:00 -> 03:00: the day is 25 h long, but 08:00:00 must still mean 08:00
        self.assertEqual(service_day_origin('20261025', TZ) + parse_gtfs_time('08:00:00'), local(2026, 10, 25, 8))

    def test_wall_clock_holds_when_clocks_go_forward(self) -> None:
        # 29 Mar 2026, 03:00 -> 04:00: the day is 23 h long
        self.assertEqual(service_day_origin('20260329', TZ) + parse_gtfs_time('08:00:00'), local(2026, 3, 29, 8))


class ReadCsvTests(unittest.TestCase):
    def test_strips_the_byte_order_mark(self) -> None:
        row = next(read_csv(make_gtfs_zip(), 'agency.txt'))
        self.assertEqual(row['agency_id'], '2')


if __name__ == '__main__':
    unittest.main()

import runpy
import unittest
from datetime import datetime, timedelta
from pathlib import Path


helper = runpy.run_path(str(Path(__file__).resolve().parents[1] / "scripts/atalaya-vps-egress.py"))
now = datetime(2026, 11, 2, 1, 3, tzinfo=helper["LIMA"])
end = now.replace(minute=0)


def stream(rows):
    return {"data": [{"dimensions": {"resourceId": "vnic-test"},
                      "aggregated-datapoints": [{"timestamp": helper["iso"](at), "value": n} for at, n in rows]}]}


def measure(sizes, counts):
    return helper["report"](now, "vnic-test", lambda op, *_: stream(sizes if op == "sum" else counts))


class TestVnicReport(unittest.TestCase):
    def test_midnight_ends_previous_day_and_missing_minutes_are_explicit(self):
        midnight = end - timedelta(hours=1)
        r = measure([(midnight, 99), (end, 0)], [(midnight, 59), (end, 60)])
        self.assertEqual((r["day_bytes"], r["day_minutes"], r["day_expected"]), (0, 60, 60))
        self.assertEqual((r["month_bytes"], r["month_minutes"], r["month_expected"]), (99, 119, 1500))

    def test_only_paired_nonempty_windows_are_counted(self):
        earlier = end - timedelta(hours=1)
        for sizes, counts in [([(earlier, 20),(end, 350)], [(earlier, 60)]),
                              ([(earlier, 20)], [(earlier, 60),(end, 60)])]:
            r = measure(sizes, counts)
            self.assertEqual((r["day_minutes"], r["month_bytes"]), (0, 20))

    def test_bad_windows_and_wrong_stream_fail(self):
        for sizes, counts in [([(end, -1)], [(end, 60)]), ([(end, 8)], [(end, 61)]),
                              ([(end, 1),(end, 1)], [(end, 60)]), ([(now, 1)], [(end, 60)]),
                              ([(end, 1)], [(end, 0)]), ([], [])]:
            with self.assertRaises(ValueError):
                measure(sizes, counts)
        for payload in [{"data":[]}, {"data":stream([])["data"]*2}, stream([])]:
            with self.assertRaises(ValueError):
                helper["points"](payload, "other", end-timedelta(hours=1), end)

    def test_first_hour_of_new_month_is_not_zero(self):
        with self.assertRaises(ValueError):
            helper["report"](now.replace(day=1,hour=0), "vnic-test", lambda *_: self.fail("unexpected query"))


if __name__ == "__main__":
    unittest.main()

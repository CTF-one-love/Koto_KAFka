import unittest
from animate import RECORDS, DURATION, render, W, H


class SimulationTests(unittest.TestCase):
    def test_partition_order(self):
        for p in range(3):
            log = [r for r in RECORDS if r.partition == p]
            self.assertEqual([r.offset for r in log], list(range(6)))
            for previous, following in zip(log, log[1:]):
                self.assertLess(previous.append, following.append)
                self.assertLess(previous.commit, following.fetch)

    def test_lifecycle(self):
        for r in RECORDS:
            self.assertLess(r.send, r.append)
            self.assertLess(r.append, r.fetch)
            self.assertLess(r.fetch, r.commit)
            self.assertLess(r.commit, DURATION)

    def test_lag_and_recovery(self):
        lag = lambda t: sum(r.append <= t < r.commit for r in RECORDS)
        self.assertEqual(lag(0), 0)
        self.assertGreater(lag(7), 0)
        self.assertEqual(lag(DURATION), 0)
        self.assertEqual(sum(r.append <= DURATION for r in RECORDS), 18)

    def test_frame(self):
        self.assertEqual(render(6).size, (W, H))


if __name__ == '__main__':
    unittest.main()

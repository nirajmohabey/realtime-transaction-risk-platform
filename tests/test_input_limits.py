import unittest

from decision_engine.risk_scorer import load_thresholds
from streaming.event_limits import valid_event


class InputLimits(unittest.TestCase):
    limits = load_thresholds()["input_limits"]

    def test_amount_domain(self):
        for amount in [0, 0.01, 45000, 50000]:
            self.assertTrue(valid_event(amount, 1000, 1000, self.limits))
        for amount in [None, -0.01, 50000.01, float("nan"), float("inf"), float("-inf")]:
            self.assertFalse(valid_event(amount, 1000, 1000, self.limits))

    def test_event_time_inclusive_boundaries(self):
        for seconds in [910, 1000, 1005]:
            self.assertTrue(valid_event(1, seconds, 1000, self.limits))
        for seconds in [None, 909.99, 1005.01, float("nan"), float("inf")]:
            self.assertFalse(valid_event(1, seconds, 1000, self.limits))
        self.assertFalse(valid_event(1, 1000, None, self.limits))

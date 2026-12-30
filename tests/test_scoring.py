"""What one window needs for each action, with the shipped thresholds."""

import unittest

from decision_engine.risk_scorer import load_thresholds, score_and_decide


class ScoringTest(unittest.TestCase):
    def check(self, count, total, largest, action):
        self.assertEqual(score_and_decide(count, total, largest, load_thresholds())[1], action)

    def test_single_payment(self):
        for amount, action in [(8000, "NORMAL"), (8001, "INVESTIGATE"), (14_900, "INVESTIGATE"),
                               (20_000, "INVESTIGATE"), (20_001, "ALERT"), (45_000, "ALERT")]:
            with self.subTest(amount=amount):
                self.check(1, amount, amount, action)

    def test_other_rules(self):
        self.check(26, 100, 50, "INVESTIGATE")
        self.check(10, 16_000, 2_000, "NORMAL")
        self.check(26, 9_000, 8_500, "ALERT")

    def test_older_config_without_the_extreme_tier(self):
        config = load_thresholds()
        del config["rules"]["amount_extreme"], config["rules"]["amount_extreme_score_weight"]
        self.assertEqual(score_and_decide(1, 45_000, 45_000, config), (65, "INVESTIGATE"))


if __name__ == "__main__":
    unittest.main()

import unittest

from etl.report import fill, median_ci, rule_of_three, wilson


class Intervals(unittest.TestCase):
    def test_wilson_known_values(self):
        # Reference values: Wilson (1927) score interval, z = 1.959964.
        for (k, n), (lo, hi) in {(5, 10): (0.2366, 0.7634), (0, 10): (0.0, 0.2775), (10, 10): (0.7225, 1.0),
                                 (1, 200): (0.0009, 0.0278)}.items():
            got = wilson(k, n)
            self.assertAlmostEqual(got[0], lo, places=4)
            self.assertAlmostEqual(got[1], hi, places=4)

    def test_wilson_edges_are_exact(self):
        self.assertEqual(wilson(0, 200)[0], 0.0)
        self.assertEqual(wilson(200, 200)[1], 1.0)
        for bad in [(1, 0), (-1, 5), (6, 5)]:
            self.assertRaises(ValueError, wilson, *bad)

    def test_rule_of_three(self):
        self.assertAlmostEqual(rule_of_three(200), 0.015)
        self.assertRaises(ValueError, rule_of_three, 0)

    def test_median_ci(self):
        self.assertIsNone(median_ci([1.0, 2.0]))
        self.assertEqual(median_ci([4.0, 4.0, 4.0]), (4.0, 4.0))
        # With three values a resampled median is one of them; each extreme has probability 7/27 > 2.5%.
        self.assertEqual(median_ci([3.0, 1.0, 2.0]), (1.0, 3.0))
        xs = [float(i) for i in range(101)]
        lo, hi = median_ci(xs)
        self.assertTrue(lo < 50 < hi)
        self.assertEqual(median_ci(xs), (lo, hi))  # fixed seed: same answer every time


class Fill(unittest.TestCase):
    def test_replaces_blocks(self):
        text = "a\n<!-- generated:t -->\nold\n<!-- /generated -->\nb"
        self.assertEqual(fill(text, {"t": "new", "u": "x"}),
                         ("a\n<!-- generated:t -->\nnew\n<!-- /generated -->\nb", ["t"]))
        self.assertRaises(KeyError, fill, text, {"u": "x"})

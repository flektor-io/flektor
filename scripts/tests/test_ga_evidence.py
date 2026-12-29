import unittest
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "internal"))

import check_ga_evidence


class GaEvidenceTests(unittest.TestCase):
    def test_ga_matrix_passes(self):
        # Arrange / Act
        check_ga_evidence.main()

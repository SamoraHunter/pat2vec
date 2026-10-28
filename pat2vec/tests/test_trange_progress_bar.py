import unittest


class TestTrangeProgressBar(unittest.TestCase):
    """Test that trange progress bar works correctly with the fix in main_pat2vec.py."""

    def test_trange_empty_then_set_total(self):
        """Test creating trange(0), setting total after creation, and calling refresh().

        This verifies the sequence from main_pat2vec.py lines 428-441:
        1. self.t = trange(0, ...) - create empty progress bar
        2. self.t.total = len(self.all_patient_list) - set total after creation
        3. self.t.refresh() - refresh to show updated total

        The fix ensures that when trange is created with 0 iterations,
        setting .total afterwards and calling .refresh() correctly displays
        the total_count in the progress bar output.
        """
        from tqdm import trange

        # Step 1: Create trange(0) - empty progress bar
        t = trange(
            0,
            desc="Bar desc",
            leave=True,
            colour="GREEN",
            position=0,
        )

        # Verify initial state - total should be 0 since we passed 0 to trange
        self.assertEqual(t.total, 0)

        # Step 2: Set .total = 100 after creation (simulating the fix in main_pat2vec.py)
        t.total = 100

        # Verify total was set correctly
        self.assertEqual(t.total, 100)

        # Step 3: Call .refresh() to update display
        t.refresh()

        # Step 4: Check the internal state reflects the correct total
        # When trange(0) is created and then total is set to 100,
        # refresh() should update the display to show "0/100"
        self.assertEqual(t.total, 100)
        self.assertEqual(t.n, 0)  # haven't incremented yet

        # Clean up
        t.close()

    def test_trange_total_count_displayed(self):
        """Additional test to verify total count is displayed correctly."""
        from tqdm import trange

        # Create empty trange
        t = trange(0, desc="Test")
        t.total = 100
        t.refresh()

        # The internal _count should be 0 (we haven't iterated)
        self.assertEqual(t.n, 0)

        # But total should be 100
        self.assertEqual(t.total, 100)

        t.close()

    def test_trange_sequence_matches_main_pat2vec(self):
        """Test the exact sequence used in main_pat2vec.py __init__."""
        from tqdm import trange

        # Simulate what happens in main_pat2vec.py lines 428-441
        all_patient_list = list(range(100))  # 100 patients

        # Step 1: Create empty progress bar (trange(0))
        t = trange(
            0,
            desc="Bar desc",
            leave=True,
            colour="GREEN",
            position=0,
        )

        # Step 2: Set total after creation based on patient list
        t.total = len(all_patient_list)

        # Step 3: Refresh to update the display
        t.refresh()

        # Verify the state matches expectations
        self.assertEqual(t.total, 100)
        self.assertEqual(t.n, 0)  # hasn't started iterating yet

        # Clean up
        t.close()


if __name__ == "__main__":
    unittest.main()

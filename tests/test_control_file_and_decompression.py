"""
Unit Tests for Compressed Landing Archives and Control File Validation
- Tests parsing of .ctl control files
- Tests MD5 checksum calculation and verification
- Tests decompression and record counting
- Tests quarantine rejection on checksum and row count mismatches
"""

import gzip
import unittest
from cloud_functions.gcs_batch_reconciler.main import (
    parse_control_file_content,
    calculate_md5_bytes,
    decompress_and_count_rows,
    validate_archive_against_control
)


class TestControlFileAndDecompression(unittest.TestCase):

    def setUp(self):
        # Create sample CSV data: 1 header line + 3 data lines
        self.raw_csv = "transaction_id,account_id,amount\nTX-1,ACC-1,100.0\nTX-2,ACC-2,200.0\nTX-3,ACC-3,300.0\n"
        self.gz_bytes = gzip.compress(self.raw_csv.encode("utf-8"))
        self.md5 = calculate_md5_bytes(self.gz_bytes)

    def test_parse_control_file_content(self):
        ctl_text = f"""FILE_NAME=sample_tx.csv.gz
RECORD_COUNT=3
COMPRESSED_MD5={self.md5}
BATCH_ID=BATCH-101
"""
        meta = parse_control_file_content(ctl_text)
        self.assertEqual(meta["FILE_NAME"], "sample_tx.csv.gz")
        self.assertEqual(meta["RECORD_COUNT"], "3")
        self.assertEqual(meta["COMPRESSED_MD5"], self.md5)
        self.assertEqual(meta["BATCH_ID"], "BATCH-101")

    def test_decompress_and_count_rows(self):
        count, decompressed = decompress_and_count_rows(self.gz_bytes)
        self.assertEqual(count, 3)
        self.assertIn(b"TX-1", decompressed)

    def test_validate_archive_success(self):
        control_meta = {
            "FILE_NAME": "sample_tx.csv.gz",
            "RECORD_COUNT": "3",
            "COMPRESSED_MD5": self.md5
        }
        is_valid, reason, count, decompressed = validate_archive_against_control(control_meta, self.gz_bytes)
        self.assertTrue(is_valid)
        self.assertEqual(reason, "PASSED_CONTROL_VALIDATION")
        self.assertEqual(count, 3)

    def test_validate_archive_checksum_mismatch_quarantine(self):
        control_meta = {
            "FILE_NAME": "sample_tx.csv.gz",
            "RECORD_COUNT": "3",
            "COMPRESSED_MD5": "corrupted_checksum_hash_12345"
        }
        is_valid, reason, count, _ = validate_archive_against_control(control_meta, self.gz_bytes)
        self.assertFalse(is_valid)
        self.assertIn("Checksum Mismatch", reason)

    def test_validate_archive_row_count_mismatch_quarantine(self):
        control_meta = {
            "FILE_NAME": "sample_tx.csv.gz",
            "RECORD_COUNT": "500",  # Specified 500, but only 3 exist
            "COMPRESSED_MD5": self.md5
        }
        is_valid, reason, count, _ = validate_archive_against_control(control_meta, self.gz_bytes)
        self.assertFalse(is_valid)
        self.assertIn("Record Count Mismatch", reason)


if __name__ == "__main__":
    unittest.main()


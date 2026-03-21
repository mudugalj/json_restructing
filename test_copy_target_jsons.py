import os
import tempfile
import unittest
import json
import shutil
from pathlib import Path

# Import the function from our script
from copy_target_jsons import copy_target_jsons

class TestCopyTargetJsons(unittest.TestCase):
    def setUp(self):
        # Create a temporary directory structure for tests
        self.test_dir = tempfile.mkdtemp()
        self.src_dir = Path(self.test_dir) / "scripts"
        self.dest_dir = Path(self.test_dir) / "target_oracle_jsons"
        self.src_dir.mkdir()
        
    def tearDown(self):
        # Clean up the directory after test run
        shutil.rmtree(self.test_dir)
        
    def create_json_file(self, name, content, sub_dir=None):
        target_dir = self.src_dir
        if sub_dir:
            target_dir = self.src_dir / sub_dir
            target_dir.mkdir(parents=True, exist_ok=True)
            
        file_path = target_dir / name
        with open(file_path, "w", encoding="utf-8") as f:
            json.dump(content, f)
            
    def test_basic_match(self):
        self.create_json_file("match1.json", {
            "tgtDFsMP": [{"ID": "123.table", "OPTIONS": [{"key": "out_xyz_test"}]}]
        })
        self.create_json_file("no_match.json", {
            "tgtDFsMP": [{"ID": "123.table", "OPTIONS": [{"key": "other_table"}]}]
        })
        
        copy_target_jsons(str(self.src_dir), str(self.dest_dir), "out_xyz")
        
        self.assertTrue((self.dest_dir / "match1.json").exists())
        self.assertFalse((self.dest_dir / "no_match.json").exists())
        
    def test_capital_table_and_schema(self):
        # Ensure it works with .TABLE and schema.tablename rules
        self.create_json_file("match2.json", {
            "tgtDFsMP": [{"ID": "7654321.TABLE", "OPTIONS": [{"key": "my_schema.OUT_XYZ_UPPER"}]}]
        })
        
        copy_target_jsons(str(self.src_dir), str(self.dest_dir), "out_xyz")
        
        self.assertTrue((self.dest_dir / "match2.json").exists())

    def test_duplicate_file_names(self):
        # tests duplicate filename collision handling across subdirs
        self.create_json_file("config.json", {
            "tgtDFsMP": [{"ID": "01.table", "OPTIONS": [{"key": "out_xyz_1"}]}]
        }, sub_dir="module_a")
        
        self.create_json_file("config.json", {
            "tgtDFsMP": [{"ID": "02.table", "OPTIONS": [{"key": "out_xyz_2"}]}]
        }, sub_dir="module_b")
        
        copy_target_jsons(str(self.src_dir), str(self.dest_dir), "out_xyz")
        
        # We expect them to maintain their subdirectory structure
        self.assertTrue((self.dest_dir / "module_a" / "config.json").exists())
        self.assertTrue((self.dest_dir / "module_b" / "config.json").exists())

if __name__ == "__main__":
    unittest.main()

# Target JSON Extractor: Implementation Document

## Goal
The goal of this utility (`copy_target_jsons.py`) is to scan a predefined `scripts/` directory recursively and look for any Spark configuration JSON files that are configured to write output data to target tables matching a specific prefix (e.g., `out_xyz`).

## Core Logic
1. **Directory Traversal**
   The script leverages Python's `pathlib.Path.rglob("*.json")` to recursively parse all subdirectories in the source tracking folder.

2. **JSON Parsing & Validation**
   It opens each file seamlessly with JSON parsing logic (`json.load`), safely catching format exceptions so the entire process doesn't fail on a single corrupted file. It specifically looks for a root section named `tgtDFsMP`. 

3. **Identifier Extraction**
   Inside `tgtDFsMP`, the script iterates over the defined actions checking the `ID` property. It checks if the ID strictly ends with `.table` using `case-insensitive` matching (handles both `.table` and `.TABLE`). 

4. **Schema Resiliency and Prefix Filter**
   When the correct property ID is found, it extracts the table name from the nested `OPTIONS` array. Because targeting queries sometimes prefix a schema alongside the table name (e.g., `dw_schema.out_xyz_table_1`), it splits the string via a dot (`.`) and uses the last element to test the prefix constraint. If the extracted table name starts with the targeted prefix (`out_xyz` or similar), this JSON file qualifies for duplication.

5. **Preserving Directory Structure**
   Using `shutil.copy2()`, the qualified JSON is copied to the target folder while dynamically rebuilding the original directory subtree from the `scripts/` folder. This guarantees that deep sub-modules (e.g. `scripts/module_a/config.json`) are accurately mirrored into the exact same relative structure in the destination (e.g. `target_oracle_jsons/module_a/config.json`). 

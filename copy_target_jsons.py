import os
import json
import shutil
from pathlib import Path

def copy_target_jsons(src_dir, dest_dir, target_prefix="out_xyz"):
    """
    Recursively scans src_dir for JSON files.
    If a JSON file contains 'tgtDFsMP' with an ID ending in '.table'
    and its OPTIONS array has a key starting with target_prefix,
    copies the file to dest_dir.
    """
    src_path = Path(src_dir)
    dest_path = Path(dest_dir)
    
    if not src_path.exists():
        print(f"Source folder '{src_dir}' does not exist.")
        return

    # Create destination folder if it doesn't exist
    dest_path.mkdir(parents=True, exist_ok=True)
    
    copied_count = 0
    
    for file_path in src_path.rglob("*.json"):
        try:
            with open(file_path, "r", encoding="utf-8") as f:
                data = json.load(f)
                
            if "tgtDFsMP" in data:
                tgt_dfs = data["tgtDFsMP"]
                should_copy = False
                
                if isinstance(tgt_dfs, list):
                    for item in tgt_dfs:
                        item_id = item.get("ID", "")
                        
                        # Check if ID ends with '.table' (case-insensitive to support .TABLE)
                        if str(item_id).lower().endswith(".table"):
                            options = item.get("OPTIONS", [])
                            
                            # Check options for the table name starting with target_prefix
                            for opt in options:
                                # Look specifically at the 'key' (or 'value' fallback)
                                val = str(opt.get("key", opt.get("value", "")))
                                
                                # Handle optional schema: "schema.tablename" -> "tablename"
                                table_name = val.split('.')[-1]
                                
                                if table_name.lower().startswith(target_prefix.lower()):
                                    should_copy = True
                                    break
                                    
                        if should_copy:
                            break
                            
                if should_copy:
                    # Preserve the original directory structure
                    rel_path = file_path.relative_to(src_path)
                    dest_file = dest_path / rel_path
                    
                    # Ensure the destination subdirectory exists
                    dest_file.parent.mkdir(parents=True, exist_ok=True)
                    
                    shutil.copy2(file_path, dest_file)
                    print(f"Copied: {file_path} -> {dest_file}")
                    copied_count += 1
                    
        except json.JSONDecodeError:
            print(f"Skipping {file_path}: Invalid JSON")
        except Exception as e:
            print(f"Error processing {file_path}: {e}")
            
    print(f"\nDone! Copied {copied_count} files to '{dest_dir}'.")

if __name__ == "__main__":
    # Define your source and destination directories here
    SOURCE_DIRECTORY = "scripts"
    DESTINATION_DIRECTORY = "target_oracle_jsons"
    TARGET_PREFIX = "out_xyz"
    
    print(f"Scanning '{SOURCE_DIRECTORY}' for JSON files targeting tables starting with '{TARGET_PREFIX}'...\n")
    copy_target_jsons(SOURCE_DIRECTORY, DESTINATION_DIRECTORY, target_prefix=TARGET_PREFIX)

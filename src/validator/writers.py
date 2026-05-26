"""CSV writing utilities for validation results and samples."""

import csv
from pathlib import Path
from typing import Dict, List, Optional, Tuple



class CSVWriter:
    """Writes validation outputs to CSV files."""

    @staticmethod
    def write_table_csv(
        schema: str,
        table_name: str,
        table_violations: Dict[Tuple[str, str], int],
        total_rows: int,
        output_dir: Path,
        run_ts: str,
        column_types_map: Optional[Dict[str, str]] = None,
        pattern_ids_map: Optional[Dict[Tuple[str, str], str]] = None,
        append_mode: bool = False,
    ) -> None:
        """Write validation results to CSV file.
        
        Args:
            schema: Schema name
            table_name: Table name
            table_violations: Dictionary of violations {(column, char): count}
            total_rows: Total rows in table
            output_dir: Output directory
            run_ts: Timestamp string
            column_types_map: Optional column type mapping
            pattern_ids_map: Optional pattern_id mapping {(column, char): pattern_id}
                            Used when using multi-pattern validation mode
            append_mode: If True, append to existing file; otherwise create/overwrite
        """
        if not table_violations:
            return

        # Create schema-specific directory
        schema_dir = output_dir / schema
        try:
            schema_dir.mkdir(parents=True, exist_ok=True)
        except FileExistsError:
            pass  # Another thread created it, safe to continue
        
        filename = f"{table_name}_validation.csv"
        file_path = schema_dir / filename

        # Determine file mode and whether to write header
        file_exists = file_path.exists()
        file_mode = "a" if append_mode and file_exists else "w"
        write_header = not (append_mode and file_exists)

        with file_path.open(file_mode, newline="", encoding="utf-8") as csvfile:
            writer = csv.writer(csvfile)
            
            # Write header only if creating new file or in overwrite mode
            if write_header:
                if pattern_ids_map:
                    # New format with pattern_id
                    writer.writerow([
                        "special_character",
                        "unicode_codepoint",
                        "column_name",
                        "column_type",
                        "pattern_id",
                        "occurrences",
                        "total_rows_in_table",
                        "timestamp_et",
                    ])
                elif column_types_map:
                    # Legacy format with types but no pattern_id
                    writer.writerow([
                        "special_character",
                        "unicode_codepoint",
                        "column_name",
                        "column_type",
                        "occurrences",
                        "total_rows_in_table",
                        "timestamp_et",
                    ])
                else:
                    # Basic format without types
                    writer.writerow([
                        "special_character",
                        "unicode_codepoint",
                        "column_name",
                        "occurrences",
                        "total_rows_in_table",
                        "timestamp_et",
                    ])
            
            # Write data rows
            if pattern_ids_map:
                # New format with pattern_id
                for (column, char), count in sorted(table_violations.items()):
                    codepoint = f"U+{ord(char):04X}"
                    col_type = column_types_map.get(column, "superset") if column_types_map else "superset"
                    pattern_id = pattern_ids_map.get((column, char), "unknown")
                    writer.writerow([char, codepoint, column, col_type, pattern_id, count, total_rows, run_ts])
            elif column_types_map:
                # Legacy format with types
                for (column, char), count in sorted(table_violations.items()):
                    codepoint = f"U+{ord(char):04X}"
                    col_type = column_types_map.get(column, "superset")
                    writer.writerow([char, codepoint, column, col_type, count, total_rows, run_ts])
            else:
                # Basic format
                for (column, char), count in sorted(table_violations.items()):
                    codepoint = f"U+{ord(char):04X}"
                    writer.writerow([char, codepoint, column, count, total_rows, run_ts])

    @staticmethod
    def write_primary_keys_csv(
        schema: str,
        table_name: str,
        pk_columns: List[str],
        pk_values: List[Tuple],
        output_dir: Path,
        run_ts: str,
        append_mode: bool = False,
    ) -> None:
        """Write primary key values for rows with violations.
        
        Args:
            schema: Schema name
            table_name: Table name
            pk_columns: List of primary key column names
            pk_values: List of tuples containing primary key values
            output_dir: Directory for output files
            run_ts: Timestamp string
            append_mode: If True, append to existing file; otherwise create/overwrite
        """
        if not pk_values or not pk_columns:
            return

        # Create schema-specific directory
        schema_dir = output_dir / schema
        try:
            schema_dir.mkdir(parents=True, exist_ok=True)
        except FileExistsError:
            pass  # Another thread created it, safe to continue
        
        filename = f"{table_name}_primary_keys.csv"
        file_path = schema_dir / filename

        # Determine file mode and whether to write header
        file_exists = file_path.exists()
        file_mode = "a" if append_mode and file_exists else "w"
        write_header = not (append_mode and file_exists)

        with file_path.open(file_mode, newline="", encoding="utf-8") as csvfile:
            writer = csv.writer(csvfile)
            
            # Write header only if creating new file
            if write_header:
                header = list(pk_columns) + ["timestamp_et"]
                writer.writerow(header)

            # Write data rows (deduplicate if appending)
            for pk_tuple in sorted(set(pk_values)):
                row = list(pk_tuple) + [run_ts]
                writer.writerow(row)

    @staticmethod
    def write_sample_rows(
        sample_rows: List[dict],
        output_dir: Path,
        schema: str,
        table_name: str,
    ) -> None:
        if not sample_rows:
            return

        # Create schema-specific directory
        schema_dir = output_dir / schema
        try:
            schema_dir.mkdir(parents=True, exist_ok=True)
        except FileExistsError:
            pass  # Another thread created it, safe to continue
        
        filename = f"{table_name}_samples.csv"
        output_file = schema_dir / filename

        with output_file.open("w", newline="", encoding="utf-8") as csvfile:
            # Dynamically determine fieldnames from the first row to support column_type
            if sample_rows:
                fieldnames = list(sample_rows[0].keys())
            else:
                fieldnames = ["schema", "table", "column", "char", "codepoint", "snippet"]
            
            writer = csv.DictWriter(csvfile, fieldnames=fieldnames)
            writer.writeheader()
            writer.writerows(sample_rows)

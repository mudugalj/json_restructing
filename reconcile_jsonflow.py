#!/usr/bin/env python3
"""Compare JsonFlow declarations with the generated PySpark script structure."""

from __future__ import annotations

import argparse
import ast
import csv
import io
import json
import re
import sys
from collections import Counter
from dataclasses import asdict, dataclass
from pathlib import Path
from textwrap import dedent
from typing import Any

from jsonflow_to_pyspark import (
    CONFIG_DIRECTORIES,
    ConversionError,
    JsonFlowConverter,
    _expression_code,
    _load_config,
)


@dataclass
class Check:
    category: str
    item: str
    status: str
    detail: str


@dataclass
class Reconciliation:
    config: str
    script: str
    checks: list[Check]

    @property
    def passed(self) -> int:
        return sum(check.status == "pass" for check in self.checks)

    @property
    def failed(self) -> int:
        return sum(check.status == "fail" for check in self.checks)

    @property
    def coverage_percent(self) -> float:
        if not self.checks:
            return 100.0
        return round(self.passed * 100 / len(self.checks), 2)

    def as_dict(self) -> dict[str, Any]:
        return {
            "config": self.config,
            "script": self.script,
            "status": "pass" if self.failed == 0 else "fail",
            "translation_coverage_percent": self.coverage_percent,
            "passed_checks": self.passed,
            "failed_checks": self.failed,
            "checks": [asdict(check) for check in self.checks],
        }


def _constant_assignments(tree: ast.Module) -> dict[str, Any]:
    values: dict[str, Any] = {}
    for node in tree.body:
        if not isinstance(node, ast.Assign):
            continue
        for target in node.targets:
            if isinstance(target, ast.Name):
                try:
                    values[target.id] = ast.literal_eval(node.value)
                except (ValueError, TypeError):
                    continue
    return values


def _frame_key(node: ast.AST) -> str | None:
    if (
        isinstance(node, ast.Subscript)
        and isinstance(node.value, ast.Name)
        and node.value.id == "frames"
        and isinstance(node.slice, ast.Constant)
        and isinstance(node.slice.value, str)
    ):
        return node.slice.value
    return None


def _target_frame(node: ast.AST) -> str | None:
    if isinstance(node, ast.Assign):
        for target in node.targets:
            frame = _frame_key(target)
            if frame is not None:
                return frame
    return None


def _called_methods(node: ast.AST) -> set[str]:
    methods: set[str] = set()
    for child in ast.walk(node):
        if isinstance(child, ast.Call) and isinstance(child.func, ast.Attribute):
            methods.add(child.func.attr)
    return methods


def _callable_ast(tree: ast.Module) -> Counter[str]:
    return Counter(
        ast.dump(node, include_attributes=False)
        for node in ast.walk(tree)
        if isinstance(node, ast.Call)
    )


def _or_predicate_groups(tree: ast.Module) -> list[Counter[str]]:
    groups: list[Counter[str]] = []
    for node in ast.walk(tree):
        if (
            isinstance(node, ast.Call)
            and isinstance(node.func, ast.Name)
            and node.func.id == "_or_conditions"
            and node.args
            and isinstance(node.args[0], ast.List)
        ):
            groups.append(
                Counter(
                    ast.dump(item, include_attributes=False)
                    for item in node.args[0].elts
                )
            )
    return groups


def _or_helper_is_correct(tree: ast.Module) -> bool:
    helper = next(
        (
            node
            for node in tree.body
            if isinstance(node, ast.FunctionDef) and node.name == "_or_conditions"
        ),
        None,
    )
    if helper is None:
        return False
    return any(
        isinstance(node, ast.Return)
        and isinstance(node.value, ast.Call)
        and isinstance(node.value.func, ast.Name)
        and node.value.func.id == "reduce"
        and len(node.value.args) == 2
        and isinstance(node.value.args[0], ast.Name)
        and node.value.args[0].id == "or_"
        for node in ast.walk(helper)
    )


def _sql_queries(tree: ast.Module) -> Counter[str]:
    queries: Counter[str] = Counter()
    for node in ast.walk(tree):
        if not (
            isinstance(node, ast.Call)
            and isinstance(node.func, ast.Attribute)
            and isinstance(node.func.value, ast.Name)
            and node.func.value.id == "spark"
            and node.func.attr == "sql"
        ):
            continue
        for child in ast.walk(node):
            if (
                isinstance(child, ast.Call)
                and isinstance(child.func, ast.Name)
                and child.func.id == "_render_template"
                and child.args
                and isinstance(child.args[0], ast.Constant)
                and isinstance(child.args[0].value, str)
            ):
                queries[child.args[0].value] += 1
    return queries


def _stage_blocks(
    source: str, stages: list[tuple[str, str]]
) -> dict[str, ast.Module]:
    lines = source.splitlines()
    blocks: dict[str, ast.Module] = {}
    markers = {
        f"# {stage_id} ({stage_type})": stage_id for stage_id, stage_type in stages
    }
    positions = [
        (index, markers[line.strip()])
        for index, line in enumerate(lines)
        if line.strip() in markers
    ]
    for position, (start, stage_id) in enumerate(positions):
        end = positions[position + 1][0] if position + 1 < len(positions) else len(lines)
        for index in range(start + 1, end):
            if lines[index].strip().startswith("# OUTPUTS:"):
                end = index
                break
        block_lines = lines[start + 1 : end]
        try:
            blocks[stage_id] = ast.parse(dedent("\n".join(block_lines)))
        except SyntaxError:
            continue
    return blocks


def reconcile(config_path: Path, script_path: Path) -> Reconciliation:
    """Check structural translation coverage for a config and generated script."""
    checks: list[Check] = []

    def add(category: str, item: str, passed: bool, detail: str) -> None:
        checks.append(Check(category, item, "pass" if passed else "fail", detail))

    config = _load_config(config_path)
    converter = JsonFlowConverter(config, config_path.stem)
    if not script_path.is_file():
        raise ConversionError(f"Generated script does not exist: {script_path}")
    try:
        source = script_path.read_text(encoding="utf-8")
        tree = ast.parse(source, filename=str(script_path))
    except (OSError, SyntaxError) as error:
        raise ConversionError(f"Cannot parse generated script {script_path}: {error}") from error

    constants = _constant_assignments(tree)
    expected_inputs = converter.input_configs
    expected_outputs = converter.output_configs
    add(
        "inputs",
        "INPUTS metadata",
        constants.get("INPUTS") == expected_inputs,
        "Generated INPUTS declaration matches the converter's source configuration."
        if constants.get("INPUTS") == expected_inputs
        else "Generated INPUTS declaration is missing or differs from the source configuration.",
    )
    add(
        "outputs",
        "OUTPUTS metadata",
        constants.get("OUTPUTS") == expected_outputs,
        "Generated OUTPUTS declaration matches configured targets."
        if constants.get("OUTPUTS") == expected_outputs
        else "Generated OUTPUTS declaration is missing or differs from configured targets.",
    )
    expected_metadata = {
        "VARIABLES": converter.variables,
        "SECRET_VARIABLES": converter.secret_variables,
        "CONNECTIONS": converter.connections,
        "SECRET_CONNECTION_KEYS": converter.secret_connection_keys,
    }
    for name, expected in expected_metadata.items():
        present = constants.get(name) == expected
        add(
            "runtime_config",
            name,
            present,
            f"Generated {name} metadata matches the JsonFlow configuration."
            if present
            else f"Generated {name} metadata is missing or differs from JsonFlow.",
        )

    assignments = [
        node for node in ast.walk(tree) if isinstance(node, ast.Assign) and _target_frame(node)
    ]
    by_target: dict[str, list[ast.Assign]] = {}
    for assignment in assignments:
        by_target.setdefault(_target_frame(assignment) or "", []).append(assignment)

    actual_inputs = constants.get("INPUTS")
    if not isinstance(actual_inputs, dict):
        actual_inputs = {}
    for input_id in expected_inputs:
        present = any(
            any(
                isinstance(node, ast.Call)
                and isinstance(node.func, ast.Name)
                and node.func.id == "_load_input"
                and len(node.args) > 1
                and isinstance(node.args[1], ast.Constant)
                and node.args[1].value == input_id
                for node in ast.walk(assignment.value)
            )
            for assignment in by_target.get(input_id, [])
        )
        add(
            "inputs",
            input_id,
            present,
            "Generated script loads this configured input."
            if present
            else "No generated _load_input call found for this input.",
        )
        expected_config = expected_inputs[input_id]
        actual_config = actual_inputs.get(input_id, {})
        if not isinstance(actual_config, dict):
            actual_config = {}
        for key, value in expected_config.items():
            if key == "options":
                for option_key, option_value in value.items():
                    option_present = actual_config.get("options", {}).get(option_key) == option_value
                    add(
                        "input_options",
                        f"{input_id}.{option_key}",
                        option_present,
                        "Configured source option is present in generated INPUTS."
                        if option_present
                        else "Configured source option is missing or changed.",
                    )
            else:
                option_present = actual_config.get(key) == value
                add(
                    "input_options",
                    f"{input_id}.{key}",
                    option_present,
                    "Configured source setting is present in generated INPUTS."
                    if option_present
                    else "Configured source setting is missing or changed.",
                )

    expected_operators = {
        "map": "select",
        "join": "join",
        "union": "unionByName",
        "agg": "agg",
        "sql": "sql",
    }
    stage_blocks = _stage_blocks(source, converter.stages)
    for stage_id, stage_type in converter.stages:
        expected_operator = expected_operators[stage_type]
        stage_block = stage_blocks.get(stage_id)
        matching_assignment = next(
            (
                assignment
                for assignment in ast.walk(stage_block) if isinstance(assignment, ast.Assign)
                if expected_operator in _called_methods(assignment.value)
            ),
            None,
        ) if stage_block is not None else None
        if stage_type == "map" and not converter._mapping_values(stage_id):
            matching_assignment = matching_assignment or next(
                (
                    assignment
                    for assignment in ast.walk(stage_block) if isinstance(assignment, ast.Assign)
                    if isinstance(assignment.value, ast.Name)
                ),
                None,
            ) if stage_block is not None else None
        add(
            "stages",
            stage_id,
            matching_assignment is not None,
            f"Generated assignment uses the expected {stage_type!r} operation."
            if matching_assignment is not None
            else f"No generated assignment using {expected_operator!r} was found.",
        )

        if stage_type in {"map", "agg"}:
            source_id = converter._source_for_map(stage_id)
            sources = [source_id]
        elif stage_type in {"join", "union"}:
            settings = converter._join_settings(stage_id)
            sources = [str(settings.get("sourceA", "")), str(settings.get("sourceB", ""))]
        else:
            sources = []
        for source_id in sources:
            found = matching_assignment is not None and any(
                _frame_key(node) == source_id
                for node in ast.walk(stage_block)
            )
            add(
                "dependencies",
                f"{stage_id} <- {source_id}",
                found,
                "Configured dataframe dependency is referenced by the generated stage."
                if found
                else "Configured dependency was not found in the generated stage assignment.",
            )

    actual_outputs = constants.get("OUTPUTS")
    if not isinstance(actual_outputs, list):
        actual_outputs = []
    for output in expected_outputs:
        write_found = any(
            isinstance(node, ast.Call)
            and isinstance(node.func, ast.Name)
            and node.func.id == "_write_output"
            and node.args
            and _frame_key(node.args[0]) == output["dataframe"]
            for node in ast.walk(tree)
        )
        add(
            "outputs",
            f"{output['dataframe']} -> {output['target']}",
            write_found,
            "Generated script writes this configured dataframe."
            if write_found
            else "No matching _write_output call found.",
        )
        actual_output = next(
            (
                item
                for item in actual_outputs
                if isinstance(item, dict) and item.get("target") == output["target"]
            ),
            {},
        )
        if not isinstance(actual_output, dict):
            actual_output = {}
        for key, value in output.items():
            if key == "options":
                for option_key, option_value in value.items():
                    option_present = actual_output.get("options", {}).get(option_key) == option_value
                    add(
                        "output_options",
                        f"{output['target']}.{option_key}",
                        option_present,
                        "Configured target option is present in generated OUTPUTS."
                        if option_present
                        else "Configured target option is missing or changed.",
                    )
            else:
                option_present = actual_output.get(key) == value
                add(
                    "output_options",
                    f"{output['target']}.{key}",
                    option_present,
                    "Configured target setting is present in generated OUTPUTS."
                    if option_present
                    else "Configured target setting is missing or changed.",
                )

    stage_calls = {
        stage_id: _callable_ast(block)
        for stage_id, block in stage_blocks.items()
    }
    add(
        "predicate_semantics",
        "_or_conditions",
        _or_helper_is_correct(tree),
        "Generated helper combines predicate lists with logical OR."
        if _or_helper_is_correct(tree)
        else "Generated helper does not implement logical OR with reduce(or_, ...).",
    )

    for mapping_id in converter.mapping:
        if mapping_id.endswith(".query"):
            continue
        stage_id = mapping_id.split(".", 1)[0]
        values = converter._mapping_values(mapping_id)
        for index, expression in enumerate(values):
            try:
                translated = ast.parse(_expression_code(expression), mode="eval").body
                translated_key = ast.dump(translated, include_attributes=False)
            except (ConversionError, SyntaxError) as error:
                add(
                    "expressions",
                    f"{mapping_id}[{index}]",
                    False,
                    f"Could not translate configured expression: {error}",
                )
                continue
            calls = stage_calls.get(stage_id, Counter())
            if calls[translated_key] > 0:
                calls[translated_key] -= 1
                present = True
            else:
                present = False
            add(
                "expressions",
                f"{mapping_id}[{index}]",
                present,
                "Configured expression appears in generated PySpark."
                if present
                else f"Expression is absent: {expression}",
            )

    for mapping_id in converter.mapping:
        suffix = mapping_id.rsplit(".", 1)[-1]
        if suffix not in {"joinExpression", "srcFilter", "srcAFilter", "srcBFilter"}:
            continue
        expressions = converter._mapping_values(mapping_id)
        expected_group = Counter(
            ast.dump(
                ast.parse(_expression_code(expression), mode="eval").body,
                include_attributes=False,
            )
            for expression in expressions
        )
        stage_id = mapping_id.rsplit(".", 1)[0]
        stage_tree = stage_blocks.get(stage_id)
        predicate_groups = (
            _or_predicate_groups(stage_tree) if stage_tree is not None else []
        )
        found = expected_group in predicate_groups
        add(
            "predicate_semantics",
            mapping_id,
            bool(expressions) and found and _or_helper_is_correct(tree),
            "All configured predicates are grouped into a generated OR condition."
            if expressions and found
            else "Configured predicates are missing from a generated OR group.",
        )

    for stage_id, stage_type in converter.stages:
        if stage_type != "sql":
            continue
        stage_queries = converter._mapping_values(f"{stage_id}.query")
        stage_tree = stage_blocks.get(stage_id)
        queries = _sql_queries(stage_tree) if stage_tree is not None else Counter()
        for index, query in enumerate(stage_queries):
            if queries[query] > 0:
                queries[query] -= 1
                present = True
            else:
                present = False
            add(
                "sql",
                f"{stage_id}.query[{index}]",
                present,
                "Configured SQL query appears in a generated spark.sql call."
                if present
                else "Configured SQL query was not found in a generated spark.sql call.",
            )

    return Reconciliation(
        config=str(config_path),
        script=str(script_path),
        checks=checks,
    )


def _batch_configs(root: Path) -> list[Path]:
    return sorted(
        path
        for directory in CONFIG_DIRECTORIES
        for path in (root / directory).glob("*.json")
        if path.is_file()
    )


def _csv_report(results: list[Reconciliation | dict[str, str]]) -> str:
    buffer = io.StringIO(newline="")
    columns = [
        "record_type",
        "config",
        "script",
        "status",
        "translation_coverage_percent",
        "passed_checks",
        "failed_checks",
        "category",
        "item",
        "check_status",
        "detail",
    ]
    writer = csv.DictWriter(buffer, fieldnames=columns)
    writer.writeheader()
    for result in results:
        if isinstance(result, dict):
            writer.writerow(
                {
                    "record_type": "summary",
                    "config": result["config"],
                    "script": result["script"],
                    "status": "ERROR",
                    "detail": result["error"],
                }
            )
            continue
        writer.writerow(
            {
                "record_type": "summary",
                "config": result.config,
                "script": result.script,
                "status": "PASS" if result.failed == 0 else "FAIL",
                "translation_coverage_percent": result.coverage_percent,
                "passed_checks": result.passed,
                "failed_checks": result.failed,
            }
        )
        for check in result.checks:
            writer.writerow(
                {
                    "record_type": "check",
                    "config": result.config,
                    "script": result.script,
                    "category": check.category,
                    "item": check.item,
                    "check_status": check.status.upper(),
                    "detail": check.detail,
                }
            )
    return buffer.getvalue()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description=(
            "Measure structural translation coverage between JsonFlow JSON and "
            "generated PySpark scripts; this does not prove runtime equivalence."
        )
    )
    parser.add_argument("config", type=Path, nargs="?", help="One JsonFlow JSON config")
    parser.add_argument("--script", type=Path, help="Generated script for CONFIG")
    parser.add_argument(
        "--root",
        type=Path,
        default=Path(__file__).resolve().parent,
        help="Workspace root when reconciling all pipeline configs",
    )
    report_format = parser.add_mutually_exclusive_group()
    report_format.add_argument("--json", action="store_true", help="Print machine-readable JSON")
    report_format.add_argument("--csv", action="store_true", help="Print spreadsheet-friendly CSV")
    parser.add_argument("-o", "--output", type=Path, help="Write the report to this file")
    args = parser.parse_args(argv)

    if args.script and not args.config:
        parser.error("--script requires CONFIG")
    if args.config:
        config_paths = [args.config.resolve()]
        root = args.config.resolve().parent
        script_paths = [args.script.resolve() if args.script else root / f"{args.config.stem}_pyspark.py"]
    else:
        root = args.root.resolve()
        config_paths = _batch_configs(root)
        script_paths = [
            path.with_name(f"{path.stem}_pyspark.py") for path in config_paths
        ]
    if not config_paths:
        print(f"No JsonFlow configs found under {root}", file=sys.stderr)
        return 2

    results: list[Reconciliation | dict[str, str]] = []
    for config_path, script_path in zip(config_paths, script_paths):
        try:
            results.append(reconcile(config_path, script_path))
        except (ConversionError, OSError) as error:
            results.append(
                {
                    "config": str(config_path),
                    "script": str(script_path),
                    "status": "error",
                    "error": str(error),
                }
            )

    if args.csv:
        output_text = _csv_report(results)
    elif args.json:
        output_text = json.dumps(
            [result.as_dict() if isinstance(result, Reconciliation) else result for result in results],
            indent=2,
        )
    else:
        lines: list[str] = []
        for result in results:
            if isinstance(result, dict):
                lines.append(f"ERROR {result['config']}: {result['error']}")
                continue
            status = "PASS" if result.failed == 0 else "FAIL"
            lines.append(
                f"{status} {result.config}: {result.coverage_percent:.2f}% "
                f"({result.passed}/{len(result.checks)} checks)"
            )
            for check in result.checks:
                if check.status == "fail":
                    lines.append(f"  - {check.category}: {check.item}: {check.detail}")
        output_text = "\n".join(lines) + "\n"

    if args.output:
        try:
            args.output.write_text(output_text, encoding="utf-8")
        except OSError as error:
            print(f"Cannot write report {args.output}: {error}", file=sys.stderr)
            return 2
    else:
        print(output_text, end="")
    return 1 if any(
        not isinstance(result, Reconciliation) or result.failed
        for result in results
    ) else 0


if __name__ == "__main__":
    raise SystemExit(main())

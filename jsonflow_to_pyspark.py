#!/usr/bin/env python3
"""Convert JsonFlow configs to PySpark and run Graphify over the generated code.

Usage:
    python jsonflow_to_pyspark.py
    python jsonflow_to_pyspark.py finance/ap_aging_complex.json
    spark-submit finance/ap_aging_complex_pyspark.py

Lists of join predicates and filter predicates are combined with OR. Projection,
grouping, aggregation, and sorting lists retain their usual Spark semantics.
Running without a config converts every pipeline, graphs Python files, and names
Graphify communities using its configured labeling backend.
"""

from __future__ import annotations

import argparse
import json
import os
import pprint
import re
import shutil
import subprocess
import sys
from pathlib import Path
from typing import Any


JSONFLOW_KEYS = {
    "variablesMP",
    "connectionDetailsMP",
    "srcDFsOptionsMP",
    "derivedDfPipelineMappingMap",
    "derivedDfPipelineMapSrcMap",
    "derivedDfPipelineJoiSrcMap",
    "sourceDfPipeline",
    "derivedDfPipeline",
    "outputDfPipeline",
    "tgtDFsMP",
    "tgtDFsOptionsMP",
}

SECRET_KEY = re.compile(
    r"(?:password|passwd|pwd|secret|token|credential|api[_-]?key|access[_-]?key)",
    re.IGNORECASE,
)


class ConversionError(ValueError):
    """Raised when a JsonFlow configuration cannot be translated safely."""


def _python_literal(value: Any) -> str:
    return pprint.pformat(value, sort_dicts=False, width=100)


def _as_bool(value: Any) -> bool:
    if isinstance(value, bool):
        return value
    if isinstance(value, str):
        normalized = value.strip().lower()
        if normalized in {"true", "yes", "y", "1"}:
            return True
        if normalized in {"false", "no", "n", "0", ""}:
            return False
    return bool(value)


def _read_parenthesized(text: str, opening: int) -> tuple[str, int]:
    if opening >= len(text) or text[opening] != "(":
        raise ConversionError(f"Expected '(' in expression: {text!r}")
    depth = 0
    quote: str | None = None
    index = opening
    while index < len(text):
        char = text[index]
        if quote is not None:
            if char == quote:
                if index + 1 < len(text) and text[index + 1] == quote:
                    index += 1
                else:
                    quote = None
        elif char in {"'", '"', "`"}:
            quote = char
        elif char == "(":
            depth += 1
        elif char == ")":
            depth -= 1
            if depth == 0:
                return text[opening + 1 : index], index + 1
        index += 1
    raise ConversionError(f"Unbalanced parentheses in expression: {text!r}")


def _parse_call(text: str, name: str) -> tuple[str, str] | None:
    prefix = f"{name}("
    if not text.startswith(prefix):
        return None
    inner, end = _read_parenthesized(text, len(name))
    return inner, text[end:]


def _alias_argument(value: str) -> str:
    value = value.strip()
    if len(value) >= 2 and value[0] == value[-1] and value[0] in {"'", '"', "`"}:
        return value[1:-1]
    return value


def _sql_literal_text(value: str) -> str:
    stripped = value.strip()
    if (
        len(stripped) >= 2
        and stripped[0] == stripped[-1]
        and stripped[0] in {"'", '"'}
    ):
        return stripped
    if stripped.upper() in {"NULL", "TRUE", "FALSE"}:
        return stripped.upper()
    if re.fullmatch(r"[-+]?\d+(?:\.\d+)?", stripped):
        return stripped
    return "'" + stripped.replace("'", "''") + "'"


def _normalize_sql_expression(value: str) -> str:
    value = re.sub(
        r"\bLITERAL\(([^()]*)\)",
        lambda match: _sql_literal_text(match.group(1)),
        value,
        flags=re.IGNORECASE,
    )
    return re.sub(r"(?<![<>=!])==(?!=)", "=", value)


def _expression_code(expression: str) -> str:
    expression = expression.strip()
    if not expression:
        raise ConversionError("Empty expression in derivedDfPipelineMappingMap")

    column_call = _parse_call(expression, "col")
    if column_call is not None:
        column_name, suffix = column_call
        code = f"F.col({_alias_argument(column_name)!r})"
    else:
        expression_call = _parse_call(expression, "expr")
        if expression_call is not None:
            sql_expression, suffix = expression_call
        else:
            sql_expression, suffix = expression, ""
        sql_expression = _normalize_sql_expression(sql_expression)
        code = f"F.expr(_render_template({sql_expression!r}))"

    while suffix:
        if not suffix.startswith("."):
            raise ConversionError(f"Unsupported expression suffix: {suffix!r}")
        matched = re.match(r"\.alias\(", suffix)
        if matched:
            method = "alias"
            argument, end = _read_parenthesized(suffix, len(method) + 1)
            if not argument.strip():
                raise ConversionError(f"Invalid .{method}() expression: {expression!r}")
            code += f".alias({_alias_argument(argument)!r})"
            suffix = suffix[end:]
        elif suffix.startswith(".cast("):
            argument, end = _read_parenthesized(suffix, len(".cast"))
            cast_type = _alias_argument(argument)
            if not cast_type:
                raise ConversionError(f"Invalid .cast() expression: {expression!r}")
            code += f".cast({cast_type!r})"
            suffix = suffix[end:]
        elif suffix.startswith(".desc()"):
            code += ".desc()"
            suffix = suffix[len(".desc()") :]
        elif suffix.startswith(".asc()"):
            code += ".asc()"
            suffix = suffix[len(".asc()") :]
        else:
            raise ConversionError(f"Unsupported expression suffix: {suffix!r}")
    return code


def _options(entry: dict[str, Any], *, values_required: bool = False) -> dict[str, Any]:
    raw_options = entry.get("Options", [])
    if not isinstance(raw_options, list):
        raise ConversionError(f"Options must be a list for ID {entry.get('ID')!r}")
    result: dict[str, Any] = {}
    for option in raw_options:
        if not isinstance(option, dict) or not isinstance(option.get("key"), str):
            raise ConversionError(f"Invalid Options item for ID {entry.get('ID')!r}")
        key = option["key"]
        if key in result:
            raise ConversionError(f"Duplicate option {key!r} for ID {entry.get('ID')!r}")
        if values_required and "value" not in option:
            raise ConversionError(
                f"Option {key!r} requires a value for ID {entry.get('ID')!r}"
            )
        result[key] = option.get("value")
    return result


class JsonFlowConverter:
    def __init__(self, config: dict[str, Any], job_name: str = "JsonFlow pipeline") -> None:
        if not isinstance(config, dict):
            raise ConversionError("The JSON root must be an object")
        unexpected = set(config) - JSONFLOW_KEYS
        if unexpected:
            raise ConversionError(
                "Unsupported top-level JsonFlow fields: " + ", ".join(sorted(unexpected))
            )
        self.config = config
        self.job_name = job_name
        self.variables: dict[str, Any] = {}
        self.secret_variables: list[str] = []
        self.connections: dict[str, dict[str, Any]] = {}
        self.secret_connection_keys: dict[str, list[str]] = {}
        self.input_configs: dict[str, dict[str, Any]] = {}
        self.output_configs: list[dict[str, Any]] = []
        self.mapping: dict[str, dict[str, Any]] = {}
        self.map_sources: dict[str, dict[str, Any]] = {}
        self.join_sources: dict[str, dict[str, Any]] = {}
        self.stages: list[tuple[str, str]] = []
        self._load_variables()
        self._load_connections()
        self._index_sections()
        self._build_inputs()
        self._build_outputs()
        self._build_stages()

    def _section(self, name: str) -> list[dict[str, Any]]:
        value = self.config.get(name, [])
        if not isinstance(value, list):
            raise ConversionError(f"{name} must be a list")
        for row in value:
            if not isinstance(row, dict):
                raise ConversionError(f"{name} entries must be objects")
        return value

    def _load_variables(self) -> None:
        for entry in self._section("variablesMP"):
            for key, value in _options(entry, values_required=True).items():
                if key in self.variables or key in self.secret_variables:
                    raise ConversionError(f"Duplicate variable {key!r}")
                if SECRET_KEY.search(key):
                    self.secret_variables.append(key)
                else:
                    self.variables[key] = value
        job_ids = [row.get("ID") for row in self._section("variablesMP") if row.get("ID")]
        if job_ids:
            self.job_name = str(job_ids[0])

    def _load_connections(self) -> None:
        for entry in self._section("connectionDetailsMP"):
            if "ID" not in entry:
                raise ConversionError("Every connectionDetailsMP entry needs an ID")
            connection_id = str(entry["ID"])
            if connection_id in self.connections:
                raise ConversionError(f"Duplicate connection ID {connection_id!r}")
            safe_values: dict[str, Any] = {}
            secret_keys: list[str] = []
            for key, value in _options(entry, values_required=True).items():
                if SECRET_KEY.search(key):
                    if value not in (None, ""):
                        secret_keys.append(key)
                else:
                    safe_values[key] = value
            self.connections[connection_id] = safe_values
            if secret_keys:
                self.secret_connection_keys[connection_id] = secret_keys

    def _index_sections(self) -> None:
        self.mapping = self._index_by_id("derivedDfPipelineMappingMap")
        self.map_sources = self._index_by_id("derivedDfPipelineMapSrcMap")
        self.join_sources = self._index_by_id("derivedDfPipelineJoiSrcMap")

    def _index_by_id(self, section: str) -> dict[str, dict[str, Any]]:
        result: dict[str, dict[str, Any]] = {}
        for entry in self._section(section):
            if "ID" not in entry:
                raise ConversionError(f"Every {section} entry needs an ID")
            entry_id = str(entry["ID"])
            if entry_id in result:
                raise ConversionError(f"Duplicate ID {entry_id!r} in {section}")
            result[entry_id] = entry
        return result

    def _config_options(self, section: str, config_id: str) -> dict[str, Any]:
        entry_id = f"{config_id}.OPTIONS"
        entry = self._index_by_id(section).get(entry_id)
        if entry is None:
            return {}
        return _options(entry, values_required=True)

    def _build_inputs(self) -> None:
        for entry in self._section("sourceDfPipeline"):
            if "ID" not in entry:
                raise ConversionError("Every sourceDfPipeline entry needs an ID")
            input_id = str(entry["ID"])
            settings = _options(entry, values_required=True)
            source_type = str(settings.get("type", "")).lower()
            if source_type not in {"jdbc", "hive", "parquet"}:
                raise ConversionError(
                    f"Input {input_id!r} has unsupported type {source_type!r}"
                )
            source_settings = self._config_options(
                "srcDFsOptionsMP", str(settings.get("source", ""))
            )
            connection_id = settings.get("connection")
            if source_type in {"jdbc", "hive"}:
                if connection_id is None:
                    raise ConversionError(f"Input {input_id!r} needs a connection ID")
                if str(connection_id) not in self.connections:
                    raise ConversionError(
                        f"Input {input_id!r} references missing connection {connection_id!r}"
                    )
                if bool(source_settings.get("query")) == bool(source_settings.get("dbtable")):
                    raise ConversionError(
                        f"Input {input_id!r} must define exactly one of query or dbtable"
                    )
            elif not source_settings.get("path"):
                raise ConversionError(f"Parquet input {input_id!r} needs a path option")
            self.input_configs[input_id] = {
                "type": source_type,
                "connection": str(connection_id) if connection_id is not None else None,
                "broadcast": _as_bool(settings.get("broadcast", False)),
                "options": source_settings,
            }

    def _target_metadata(self, target_id: str, suffix: str) -> Any:
        target_meta = self._index_by_id("tgtDFsMP").get(f"{target_id}.{suffix}")
        if target_meta is None:
            return None
        raw = target_meta.get("Options", [])
        if not raw:
            return None
        option = raw[0]
        if not isinstance(option, dict):
            raise ConversionError(f"Invalid target metadata for {target_id}.{suffix}")
        return option.get("value", option.get("key"))

    def _build_outputs(self) -> None:
        for entry in self._section("outputDfPipeline"):
            if "ID" not in entry:
                raise ConversionError("Every outputDfPipeline entry needs an ID")
            output_id = str(entry["ID"])
            settings = _options(entry, values_required=True)
            target_id = str(settings.get("target", ""))
            output_type = str(settings.get("type", "")).lower()
            output_options = self._config_options("tgtDFsOptionsMP", target_id)
            target_format = self._target_metadata(target_id, "FORMAT")
            target_format = str(target_format or output_type).lower()
            if output_type and target_format != output_type:
                raise ConversionError(
                    f"Output {output_id!r} type {output_type!r} conflicts with "
                    f"target format {target_format!r}"
                )
            table = self._target_metadata(target_id, "TABLE")
            connection_id = settings.get("connection")
            if target_format == "jdbc":
                if connection_id is None or str(connection_id) not in self.connections:
                    raise ConversionError(
                        f"JDBC output {output_id!r} needs a valid connection ID"
                    )
                if not table and not output_options.get("dbtable"):
                    raise ConversionError(f"JDBC target {target_id!r} needs a TABLE")
            elif not output_options.get("path") and not table:
                raise ConversionError(
                    f"Output target {target_id!r} needs a path in OPTIONS or TABLE"
                )
            self.output_configs.append(
                {
                    "dataframe": output_id,
                    "target": target_id,
                    "type": target_format,
                    "connection": str(connection_id) if connection_id is not None else None,
                    "table": table,
                    "options": output_options,
                }
            )

    def _build_stages(self) -> None:
        for entry in self._section("derivedDfPipeline"):
            if "ID" not in entry:
                raise ConversionError("Every derivedDfPipeline entry needs an ID")
            stage_id = str(entry["ID"])
            stage_type = str(_options(entry, values_required=True).get("type", "")).lower()
            if stage_type not in {"map", "join", "union", "agg", "sql"}:
                raise ConversionError(
                    f"Pipeline stage {stage_id!r} has unsupported type {stage_type!r}"
                )
            self.stages.append((stage_id, stage_type))

    def _mapping_values(self, mapping_id: str) -> list[str]:
        entry = self.mapping.get(mapping_id)
        if entry is None:
            return []
        options = entry.get("Options", [])
        if not isinstance(options, list):
            raise ConversionError(f"Options must be a list for mapping {mapping_id!r}")
        values: list[str] = []
        for option in options:
            if not isinstance(option, dict) or not isinstance(option.get("key"), str):
                raise ConversionError(f"Invalid mapping option for {mapping_id!r}")
            values.append(option["key"])
        return values

    def _source_for_map(self, stage_id: str) -> str:
        entry = self.map_sources.get(stage_id)
        if entry is None:
            raise ConversionError(f"Missing map source for pipeline stage {stage_id!r}")
        source = _options(entry, values_required=True).get("source")
        if source is None:
            raise ConversionError(f"Missing source option for pipeline stage {stage_id!r}")
        return str(source)

    def _join_settings(self, stage_id: str) -> dict[str, Any]:
        entry = self.join_sources.get(stage_id)
        if entry is None:
            raise ConversionError(f"Missing join sources for pipeline stage {stage_id!r}")
        return _options(entry, values_required=True)

    def _ensure_available(self, name: str, available: set[str], stage_id: str) -> None:
        if name not in available:
            raise ConversionError(
                f"Pipeline stage {stage_id!r} references {name!r} before it is defined"
            )

    def _condition_code(self, mapping_id: str, context: str) -> str:
        expressions = self._mapping_values(mapping_id)
        if not expressions:
            raise ConversionError(f"{context} requires at least one condition")
        code = ",\n".join(f"                    {_expression_code(value)}" for value in expressions)
        return f"_or_conditions([\n{code},\n                ], {context!r})"

    def _filter_lines(self, frame: str, mapping_id: str, context: str) -> list[str]:
        expressions = self._mapping_values(mapping_id)
        if not expressions:
            return []
        return [
            f"{frame} = {frame}.filter(",
            f"    _or_conditions([",
            *[f"        {_expression_code(value)}," for value in expressions],
            f"    ], {context!r})",
            ")",
        ]

    def _render_stage(self, stage_id: str, stage_type: str, available: set[str]) -> list[str]:
        target = f"frames[{stage_id!r}]"
        source_filter_id = f"{stage_id}.srcFilter"
        mapping_expressions = self._mapping_values(stage_id)
        lines = [f"        # {stage_id} ({stage_type})"]

        if stage_type in {"map", "agg"}:
            source = self._source_for_map(stage_id)
            self._ensure_available(source, available, stage_id)
            frame = f"_df_{len(available)}"
            lines.append(f"        {frame} = frames[{source!r}]")
            lines.extend(
                f"        {line}"
                for line in self._filter_lines(
                    frame, source_filter_id, f"filter for {stage_id}"
                )
            )
            if stage_type == "map":
                if mapping_expressions:
                    expressions = ",\n".join(
                        f"                {_expression_code(value)}"
                        for value in mapping_expressions
                    )
                    lines.extend(
                        [
                            f"        {target} = {frame}.select(",
                            f"{expressions},",
                            "        )",
                        ]
                    )
                else:
                    lines.append(f"        {target} = {frame}")
            else:
                group_expressions = self._mapping_values(f"{stage_id}.groupBy")
                aggregate_expressions = self._mapping_values(f"{stage_id}.agg")
                if not aggregate_expressions:
                    raise ConversionError(f"Aggregate stage {stage_id!r} has no agg expressions")
                aggregates = ",\n".join(
                    f"                {_expression_code(value)}"
                    for value in aggregate_expressions
                )
                if group_expressions:
                    groups = ",\n".join(
                        f"                {_expression_code(value)}"
                        for value in group_expressions
                    )
                    lines.extend(
                        [
                            f"        {target} = {frame}.groupBy(",
                            f"{groups},",
                            "        ).agg(",
                            f"{aggregates},",
                            "        )",
                        ]
                    )
                else:
                    lines.extend(
                        [
                            f"        {target} = {frame}.agg(",
                            f"{aggregates},",
                            "        )",
                        ]
                    )

        elif stage_type == "join":
            settings = self._join_settings(stage_id)
            source_a = str(settings.get("sourceA", ""))
            source_b = str(settings.get("sourceB", ""))
            if not source_a or not source_b:
                raise ConversionError(f"Join stage {stage_id!r} needs sourceA and sourceB")
            self._ensure_available(source_a, available, stage_id)
            self._ensure_available(source_b, available, stage_id)
            how = str(settings.get("joinType", "inner")).lower().replace("-", "_")
            how = {
                "outer": "full",
                "full_outer": "full",
                "left_outer": "left",
                "right_outer": "right",
            }.get(how, how)
            if how not in {"inner", "left", "right", "full", "semi", "anti", "left_semi", "left_anti"}:
                raise ConversionError(f"Unsupported join type {how!r} for {stage_id!r}")
            left = f"_left_{len(available)}"
            right = f"_right_{len(available)}"
            lines.extend(
                [
                    f"        {left} = frames[{source_a!r}]",
                    f"        {right} = frames[{source_b!r}]",
                ]
            )
            if self.input_configs.get(source_a, {}).get("broadcast"):
                lines.append(f"        {left} = F.broadcast({left})")
            if self.input_configs.get(source_b, {}).get("broadcast"):
                lines.append(f"        {right} = F.broadcast({right})")
            lines.extend(
                f"        {line}"
                for line in self._filter_lines(
                    left, f"{stage_id}.srcAFilter", f"sourceA filter for {stage_id}"
                )
            )
            lines.extend(
                f"        {line}"
                for line in self._filter_lines(
                    right, f"{stage_id}.srcBFilter", f"sourceB filter for {stage_id}"
                )
            )
            condition = self._condition_code(
                f"{stage_id}.joinExpression", f"join condition for {stage_id}"
            )
            lines.extend(
                [
                    f"        {target} = {left}.join(",
                    f"            {right},",
                    f"            {condition},",
                    f"            how={how!r},",
                    "        )",
                ]
            )
            lines.extend(
                f"        {line}"
                for line in self._filter_lines(
                    target, source_filter_id, f"filter for {stage_id}"
                )
            )
            if mapping_expressions:
                expressions = ",\n".join(
                    f"                {_expression_code(value)}"
                    for value in mapping_expressions
                )
                lines.extend(
                    [
                        f"        {target} = {target}.select(",
                        f"{expressions},",
                        "        )",
                    ]
                )

        elif stage_type == "union":
            settings = self._join_settings(stage_id)
            sources = [str(settings.get(name, "")) for name in ("sourceA", "sourceB")]
            if any(not source for source in sources):
                raise ConversionError(f"Union stage {stage_id!r} needs sourceA and sourceB")
            for source in sources:
                self._ensure_available(source, available, stage_id)
            frames = [f"_union_{len(available)}_{index}" for index in range(2)]
            for index, (source, frame) in enumerate(zip(sources, frames)):
                lines.append(f"        {frame} = frames[{source!r}]")
                lines.extend(
                    f"        {line}"
                    for line in self._filter_lines(
                        frame,
                        f"{stage_id}.src{'A' if index == 0 else 'B'}Filter",
                        f"source{'A' if index == 0 else 'B'} filter for {stage_id}",
                    )
                )
                projection = self._mapping_values(
                    f"{stage_id}.{'sourceA' if index == 0 else 'sourceB'}"
                )
                if projection:
                    expressions = ",\n".join(
                        f"                {_expression_code(value)}" for value in projection
                    )
                    lines.extend(
                        [
                            f"        {frame} = {frame}.select(",
                            f"{expressions},",
                            "        )",
                        ]
                    )
            lines.append(f"        {target} = {frames[0]}.unionByName({frames[1]})")
            lines.extend(
                f"        {line}"
                for line in self._filter_lines(
                    target, source_filter_id, f"filter for {stage_id}"
                )
            )
            if mapping_expressions:
                expressions = ",\n".join(
                    f"                {_expression_code(value)}"
                    for value in mapping_expressions
                )
                lines.extend(
                    [
                        f"        {target} = {target}.select(",
                        f"{expressions},",
                        "        )",
                    ]
                )

        else:
            query = self._mapping_values(f"{stage_id}.query")
            if len(query) != 1:
                raise ConversionError(
                    f"SQL stage {stage_id!r} must have exactly one query expression"
                )
            lines.append(
                f"        {target} = spark.sql(_render_template({query[0]!r}))"
            )

        sort_expressions = self._mapping_values(f"{stage_id}.sort")
        if sort_expressions:
            expressions = ",\n".join(
                f"                {_expression_code(value)}" for value in sort_expressions
            )
            lines.extend(
                [
                    f"        {target} = {target}.orderBy(",
                    f"{expressions},",
                    "        )",
                ]
            )
        lines.extend(
            [
                f"        {target} = {target}.alias({stage_id!r})",
                f"        {target}.createOrReplaceTempView({stage_id!r})",
            ]
        )
        return lines

    def generate(self) -> str:
        available = set(self.input_configs)
        if not self.input_configs:
            raise ConversionError("No sourceDfPipeline inputs were found")

        pipeline_lines: list[str] = []
        for stage_id, stage_type in self.stages:
            if stage_id in available:
                raise ConversionError(f"Duplicate dataframe ID {stage_id!r}")
            pipeline_lines.extend(self._render_stage(stage_id, stage_type, available))
            available.add(stage_id)

        for output in self.output_configs:
            self._ensure_available(output["dataframe"], available, output["target"])
        if not self.output_configs:
            raise ConversionError("No outputDfPipeline outputs were found")

        app_name = self.job_name.replace("_", " ")
        header = _GENERATED_HEADER
        replacements = {
            "__APP_NAME__": _python_literal(app_name),
            "__VARIABLES__": _python_literal(self.variables),
            "__SECRET_VARIABLES__": _python_literal(self.secret_variables),
            "__CONNECTIONS__": _python_literal(self.connections),
            "__SECRET_CONNECTION_KEYS__": _python_literal(self.secret_connection_keys),
            "__INPUTS__": _python_literal(self.input_configs),
            "__OUTPUTS__": _python_literal(self.output_configs),
        }
        for marker, value in replacements.items():
            header = header.replace(marker, value)

        input_lines: list[str] = []
        for input_id in self.input_configs:
            input_lines.extend(
                [
                    f"        frames[{input_id!r}] = _load_input(spark, {input_id!r}, INPUTS[{input_id!r}])",
                    f"        frames[{input_id!r}] = frames[{input_id!r}].alias({input_id!r})",
                    f"        frames[{input_id!r}].createOrReplaceTempView({input_id!r})",
                ]
            )
        if not input_lines:
            input_lines = ["        pass"]

        output_lines: list[str] = []
        for index, output in enumerate(self.output_configs):
            output_lines.append(
                f"        _write_output(frames[{output['dataframe']!r}], OUTPUTS[{index}])"
            )

        generated = header.replace("__INPUT_LINES__", "\n".join(input_lines))
        generated = generated.replace("__PIPELINE_LINES__", "\n".join(pipeline_lines) or "        pass")
        generated = generated.replace("__OUTPUT_LINES__", "\n".join(output_lines) or "        pass")
        compile(generated, "<generated PySpark script>", "exec")
        return generated


_GENERATED_HEADER = '''#!/usr/bin/env python3
"""Generated from JsonFlow.

Set connection secrets with JSONFLOW_CONNECTION_<ID>_<KEY> and secret variables
with JSONFLOW_VARIABLE_<NAME>. Required JDBC drivers must be available to Spark.
"""

import os
import re
from functools import reduce
from operator import or_

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

APP_NAME = __APP_NAME__
VARIABLES = __VARIABLES__
SECRET_VARIABLES = __SECRET_VARIABLES__
CONNECTIONS = __CONNECTIONS__
SECRET_CONNECTION_KEYS = __SECRET_CONNECTION_KEYS__
INPUTS = __INPUTS__
OUTPUTS = __OUTPUTS__


def _sql_literal(value):
    if value is None:
        return "NULL"
    if isinstance(value, bool):
        return "TRUE" if value else "FALSE"
    if isinstance(value, (int, float)):
        return str(value)
    return "'" + str(value).replace("'", "''") + "'"


def _render_template(text):
    def resolve(match):
        name = match.group(1)
        env_name = "JSONFLOW_VARIABLE_" + re.sub(r"[^A-Za-z0-9_]", "_", name).upper()
        if env_name in os.environ:
            return _sql_literal(os.environ[env_name])
        if name in VARIABLES:
            return _sql_literal(VARIABLES[name])
        if name in SECRET_VARIABLES:
            raise RuntimeError(f"Set {env_name} before running this script")
        raise ValueError(f"Undefined JsonFlow variable: {name}")

    text = re.sub(r"'(\\$\\{[A-Za-z_][A-Za-z0-9_]*\\})'", r"\\1", text)
    return re.sub(r"\\$\\{([A-Za-z_][A-Za-z0-9_]*)\\}", resolve, text)


def _render_path(text):
    def resolve(match):
        name = match.group(1)
        env_name = "JSONFLOW_VARIABLE_" + re.sub(r"[^A-Za-z0-9_]", "_", name).upper()
        if env_name in os.environ:
            return os.environ[env_name]
        if name in VARIABLES:
            return str(VARIABLES[name])
        if name in SECRET_VARIABLES:
            raise RuntimeError(f"Set {env_name} before running this script")
        raise ValueError(f"Undefined JsonFlow variable: {name}")

    return re.sub(r"\\$\\{([A-Za-z_][A-Za-z0-9_]*)\\}", resolve, text)


def _option_string(value):
    if isinstance(value, bool):
        return str(value).lower()
    return str(value)


def _connection_options(connection_id):
    connection_id = str(connection_id)
    if connection_id not in CONNECTIONS:
        raise ValueError(f"Unknown JsonFlow connection: {connection_id}")
    options = {
        key: _option_string(value)
        for key, value in CONNECTIONS[connection_id].items()
        if value is not None
    }
    secret_keys = SECRET_CONNECTION_KEYS.get(connection_id, [])
    for key in set(options) | set(secret_keys):
        env_name = (
            "JSONFLOW_CONNECTION_"
            + re.sub(r"[^A-Za-z0-9_]", "_", connection_id).upper()
            + "_"
            + re.sub(r"[^A-Za-z0-9_]", "_", key).upper()
        )
        if env_name in os.environ:
            options[key] = os.environ[env_name]
        elif key in secret_keys:
            raise RuntimeError(f"Set {env_name} before running this script")
    return options


def _or_conditions(conditions, context):
    if not conditions:
        raise ValueError(f"No conditions were provided for {context}")
    return reduce(or_, conditions)


def _apply_filter(frame, conditions, context):
    if conditions:
        frame = frame.filter(
            _or_conditions(
                [F.expr(_render_template(condition)) for condition in conditions],
                context,
            )
        )
    return frame


def _load_input(spark, input_id, config):
    options = config["options"]
    source_type = config["type"]
    if source_type == "parquet":
        path = options.get("path")
        if not path:
            raise ValueError(f"Parquet input {input_id} has no path")
        frame = spark.read.parquet(_render_path(str(path)))
    else:
        reader_options = _connection_options(config["connection"])
        reader_options = {
            key: _render_path(value) for key, value in reader_options.items()
        }
        reader_options.update(
            {
                key: (
                    _render_path(str(value))
                    if key == "dbtable"
                    else _render_template(str(value))
                )
                for key, value in options.items()
                if key not in {"path", "sourceFilter"}
            }
        )
        frame = spark.read.format("jdbc").options(**reader_options).load()
    source_filters = options.get("sourceFilter", [])
    if isinstance(source_filters, str):
        source_filters = [source_filters]
    frame = _apply_filter(
        frame,
        [str(value) for value in source_filters],
        f"source filter for {input_id}",
    )
    return frame.alias(input_id)


def _write_output(frame, config):
    output_type = config["type"]
    options = dict(config["options"])
    mode = options.pop("mode", "errorifexists")
    writer = frame.write.mode(str(mode))
    if output_type == "jdbc":
        writer_options = _connection_options(config["connection"])
        writer_options.update(
            {
                key: value
                for key, value in options.items()
                if key not in {"path", "mode"}
            }
        )
        table = options.get("dbtable") or config.get("table")
        if not table:
            raise ValueError(f"JDBC output {config['target']} has no target table")
        writer_options["dbtable"] = _render_path(str(table))
        writer.format("jdbc").options(**{
            key: _option_string(value) for key, value in writer_options.items()
        }).save()
        return

    path = options.pop("path", None) or config.get("table")
    if not path:
        raise ValueError(f"Output {config['target']} has no path")
    writer.format(output_type).options(**{
        key: _option_string(value) for key, value in options.items()
    }).save(_render_path(str(path)))


def main():
    spark = SparkSession.builder.appName(APP_NAME).getOrCreate()
    frames = {}
    try:
        # INPUTS: read and register each source dataframe.
__INPUT_LINES__

        # PIPELINES: build derived dataframes in JsonFlow stage order.
__PIPELINE_LINES__

        # OUTPUTS: write each configured target.
__OUTPUT_LINES__
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
'''


def _load_config(path: Path) -> dict[str, Any]:
    try:
        with path.open(encoding="utf-8") as stream:
            config = json.load(stream)
    except OSError as error:
        raise ConversionError(f"Cannot read {path}: {error}") from error
    except json.JSONDecodeError as error:
        raise ConversionError(f"Invalid JSON in {path}: {error}") from error
    if not isinstance(config, dict):
        raise ConversionError(f"The JSON root in {path} must be an object")
    return config


CONFIG_DIRECTORIES = ("finance", "hr", "marketing", "sales", "supply_chain")
PLACEHOLDER_COMMUNITY = re.compile(
    r'^### Community \d+ - "Community \d+"$', re.MULTILINE
)


def _find_graphify() -> str:
    executable = shutil.which("graphify")
    if executable:
        return executable

    bin_directory = "Scripts" if sys.platform == "win32" else "bin"
    executable_name = "graphify.exe" if sys.platform == "win32" else "graphify"
    candidate = Path(sys.prefix) / bin_directory / executable_name
    if candidate.is_file():
        return str(candidate)
    raise RuntimeError(
        "Cannot find the Graphify CLI. Activate the environment where graphifyy "
        "is installed or pass --graphify PATH."
    )


def _pipeline_configs(root: Path) -> list[Path]:
    return sorted(
        path
        for directory in CONFIG_DIRECTORIES
        for path in (root / directory).glob("*.json")
        if path.is_file()
    )


def _convert_configs(
    root: Path, config_paths: list[Path]
) -> tuple[list[Path], list[tuple[Path, str]]]:
    successes: list[Path] = []
    failures: list[tuple[Path, str]] = []
    for config_path in config_paths:
        output_path = config_path.with_name(f"{config_path.stem}_pyspark.py")
        try:
            config = _load_config(config_path)
            generated = JsonFlowConverter(config, config_path.stem).generate()
            output_path.write_text(generated, encoding="utf-8")
        except (ConversionError, OSError) as error:
            failures.append((config_path, str(error)))
            print(f"[convert: skipped] {config_path.relative_to(root)}: {error}")
        else:
            successes.append(output_path)
            print(f"[convert: done] {output_path.relative_to(root)}")
    return successes, failures


def _run_graphify(
    root: Path,
    executable: str,
    backend: str | None,
    model: str | None,
) -> None:
    subprocess.run(
        [
            executable,
            "extract",
            ".",
            "--code-only",
            "--force",
            "--exclude",
            "*.json",
            "--exclude",
            "graphify-out",
            "--exclude",
            ".venv",
        ],
        cwd=root,
        check=True,
    )

    label_command = [executable, "label", "."]
    if backend:
        label_command.extend(["--backend", backend])
    if model:
        label_command.extend(["--model", model])
    subprocess.run(label_command, cwd=root, check=True)

    report_path = root / "graphify-out" / "GRAPH_REPORT.md"
    if not report_path.is_file():
        raise RuntimeError(f"Graphify did not create {report_path}")
    report = report_path.read_text(encoding="utf-8")
    if PLACEHOLDER_COMMUNITY.search(report):
        raise RuntimeError(
            "Graphify completed without naming every community. Configure an "
            "LLM backend for Graphify or pass --backend (and optionally --model), "
            "then run this script again."
        )


def _convert_one(config_path: Path, output_path: Path | None) -> int:
    try:
        config = _load_config(config_path)
        generated = JsonFlowConverter(config, config_path.stem).generate()
    except (ConversionError, OSError) as error:
        print(f"jsonflow_to_pyspark: {error}", file=sys.stderr)
        return 2

    if output_path is not None and str(output_path) == "-":
        sys.stdout.write(generated)
        return 0

    output = output_path or config_path.with_name(f"{config_path.stem}_pyspark.py")
    try:
        output.write_text(generated, encoding="utf-8")
    except OSError as error:
        print(f"jsonflow_to_pyspark: cannot write {output}: {error}", file=sys.stderr)
        return 2
    print(f"Generated {output}")
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description=(
            "Convert JsonFlow configs to PySpark and run Graphify. Without a "
            "config argument, processes every pipeline and labels communities."
        )
    )
    parser.add_argument(
        "config",
        type=Path,
        nargs="?",
        help="Convert one JSON config only; omit to run the full workspace pipeline",
    )
    parser.add_argument(
        "-o",
        "--output",
        type=Path,
        help="Single-config output path; use '-' to write the script to stdout",
    )
    parser.add_argument(
        "--all",
        action="store_true",
        help="Run the full conversion and Graphify workflow (the default without CONFIG)",
    )
    parser.add_argument(
        "--root",
        type=Path,
        default=Path(__file__).resolve().parent,
        help="Workspace root with the JsonFlow folders",
    )
    parser.add_argument(
        "--graphify",
        help="Graphify CLI path (default: graphify on PATH or in this Python environment)",
    )
    parser.add_argument(
        "--backend",
        help="Graphify community-labeling backend, for example ollama or gemini",
    )
    parser.add_argument("--model", help="Optional model name for community labeling")
    args = parser.parse_args(argv)

    if args.config is not None:
        if args.all or args.backend or args.model or args.graphify:
            parser.error("CONFIG is for single-file conversion; remove batch-only options")
        if args.output is not None and str(args.output) != "-":
            args.output = args.output.resolve()
        return _convert_one(args.config.resolve(), args.output)
    if args.output is not None:
        parser.error("--output can only be used with CONFIG")

    root = args.root.resolve()
    config_paths = _pipeline_configs(root)
    if not config_paths:
        print(f"No JsonFlow JSON configs found under {root}", file=sys.stderr)
        return 2

    generated, failures = _convert_configs(root, config_paths)
    if not generated:
        print("No PySpark scripts were generated; Graphify was not run.", file=sys.stderr)
        return 2

    try:
        executable = args.graphify or _find_graphify()
        _run_graphify(root, executable, args.backend, args.model)
    except (OSError, subprocess.CalledProcessError, RuntimeError) as error:
        print(f"jsonflow_to_pyspark: {error}", file=sys.stderr)
        return 2

    print("Graphify complete: graphify-out/graph.json, graph.html, and GRAPH_REPORT.md")
    if failures:
        print(
            f"Graphify completed, but {len(failures)} of {len(config_paths)} "
            "JsonFlow config(s) could not be converted.",
            file=sys.stderr,
        )
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

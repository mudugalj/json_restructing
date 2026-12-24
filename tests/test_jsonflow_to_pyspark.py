import sys
import types
import unittest
from unittest.mock import patch

from jsonflow_to_pyspark import ConversionError, JsonFlowConverter


class Predicate:
    def __init__(self, value):
        self.value = value

    def __or__(self, other):
        return Predicate(f"({self.value} OR {other.value})")


def option(key, value=None):
    result = {"key": key}
    if value is not None:
        result["value"] = value
    return result


class JsonFlowConverterTests(unittest.TestCase):
    def setUp(self):
        self.config = {
            "variablesMP": [],
            "connectionDetailsMP": [],
            "srcDFsOptionsMP": [
                {"ID": "1.OPTIONS", "Options": [option("path", "/input/a")]},
                {"ID": "2.OPTIONS", "Options": [option("path", "/input/b")]},
            ],
            "derivedDfPipelineMappingMap": [
                {
                    "ID": "joined",
                    "Options": [
                        option("col(a.id).alias(id)"),
                    ],
                },
                {
                    "ID": "joined.joinExpression",
                    "Options": [
                        option("expr(a.id == b.id)"),
                        option("expr(a.tenant_id == b.tenant_id)"),
                    ],
                },
                {
                    "ID": "joined.srcAFilter",
                    "Options": [option("expr(a.active = true)"), option("expr(a.id > 0)")],
                },
            ],
            "derivedDfPipelineMapSrcMap": [],
            "derivedDfPipelineJoiSrcMap": [
                {
                    "ID": "joined",
                    "Options": [
                        option("joinType", "left"),
                        option("sourceA", "a"),
                        option("sourceB", "b"),
                    ],
                }
            ],
            "sourceDfPipeline": [
                {
                    "ID": "a",
                    "Options": [
                        option("type", "parquet"),
                        option("source", 1),
                    ],
                },
                {
                    "ID": "b",
                    "Options": [
                        option("type", "parquet"),
                        option("source", 2),
                    ],
                },
            ],
            "derivedDfPipeline": [{"ID": "joined", "Options": [option("type", "join")]}],
            "outputDfPipeline": [
                {
                    "ID": "joined",
                    "Options": [option("type", "parquet"), option("target", 3)],
                }
            ],
            "tgtDFsMP": [
                {"ID": "3.FORMAT", "Options": [option("parquet")]},
                {"ID": "3.TABLE", "Options": [option("/output/joined")]},
            ],
            "tgtDFsOptionsMP": [],
        }

    def test_predicate_lists_generate_or_for_join_and_filters(self):
        generated = JsonFlowConverter(self.config).generate()

        self.assertIn("_or_conditions([", generated)
        self.assertIn("F.expr(_render_template('a.id = b.id'))", generated)
        self.assertIn("F.expr(_render_template('a.tenant_id = b.tenant_id'))", generated)
        self.assertIn("F.expr(_render_template('a.active = true'))", generated)
        self.assertIn("F.expr(_render_template('a.id > 0'))", generated)
        self.assertIn("return reduce(or_, conditions)", generated)

    def test_generated_script_has_explicit_sections(self):
        generated = JsonFlowConverter(self.config).generate()

        self.assertIn("# INPUTS:", generated)
        self.assertIn("# PIPELINES:", generated)
        self.assertIn("# OUTPUTS:", generated)

    def test_generated_helpers_or_conditions_and_escape_variables(self):
        generated = JsonFlowConverter(self.config).generate()
        pyspark = types.ModuleType("pyspark")
        pyspark_sql = types.ModuleType("pyspark.sql")
        pyspark_functions = types.ModuleType("pyspark.sql.functions")
        pyspark_sql.SparkSession = object()
        pyspark_sql.functions = pyspark_functions
        pyspark.sql = pyspark_sql
        pyspark_functions.expr = lambda text: text
        namespace = {"__name__": "generated_test"}

        with patch.dict(
            sys.modules,
            {
                "pyspark": pyspark,
                "pyspark.sql": pyspark_sql,
                "pyspark.sql.functions": pyspark_functions,
            },
        ):
            exec(compile(generated, "<generated test>", "exec"), namespace)

        namespace["VARIABLES"] = {"period": "2026-01", "company": "O'Neil"}
        self.assertEqual(
            namespace["_render_template"](
                "period = '${period}' AND company = ${company}"
            ),
            "period = '2026-01' AND company = 'O''Neil'",
        )
        self.assertEqual(
            namespace["_or_conditions"]([Predicate("first"), Predicate("second")], "test").value,
            "(first OR second)",
        )

    def test_unknown_top_level_field_fails_loudly(self):
        config = dict(self.config, unknownField=[])

        with self.assertRaisesRegex(ConversionError, "Unsupported top-level"):
            JsonFlowConverter(config)

    def test_join_without_condition_is_rejected(self):
        config = dict(self.config)
        config["derivedDfPipelineMappingMap"] = [
            row
            for row in self.config["derivedDfPipelineMappingMap"]
            if row["ID"] != "joined.joinExpression"
        ]

        with self.assertRaisesRegex(ConversionError, "requires at least one condition"):
            JsonFlowConverter(config).generate()

    def test_connection_secret_is_not_embedded(self):
        config = dict(self.config)
        config["connectionDetailsMP"] = [
            {
                "ID": 9,
                "Options": [
                    option("url", "jdbc:example"),
                    option("password", "do-not-embed-this"),
                ],
            }
        ]
        config["srcDFsOptionsMP"] = [
            {"ID": "1.OPTIONS", "Options": [option("query", "SELECT 1 AS id")]},
            {"ID": "2.OPTIONS", "Options": [option("path", "/input/b")]},
        ]
        config["sourceDfPipeline"] = [
            {
                "ID": "a",
                "Options": [
                    option("type", "jdbc"),
                    option("connection", 9),
                    option("source", 1),
                ],
            },
            {
                "ID": "b",
                "Options": [option("type", "parquet"), option("source", 2)],
            },
        ]
        generated = JsonFlowConverter(config).generate()

        self.assertNotIn("do-not-embed-this", generated)
        self.assertIn("SECRET_CONNECTION_KEYS = {'9': ['password']}", generated)


if __name__ == "__main__":
    unittest.main()

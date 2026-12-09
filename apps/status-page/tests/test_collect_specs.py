import json
import os
import sys
import tempfile
import time
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import collect  # noqa: E402
from test_collect_main import ready, prefect_post  # noqa: E402


def card(validator, issues=(), valid=True, name="model__x"):
    val = {"spec": "model-card", "version": "1", "valid": valid,
           "validator": validator, "issues": list(issues)}
    return {"name": name, "extras": [
        {"key": "other", "value": "x"},
        {"key": "model_card_validation", "value": json.dumps(val)}]}


def github_get(path):
    if "/tags" in path:
        return [{"name": "latest"}, {"name": "v0.7.1"}, {"name": "v0.7.0"}]
    return [{"name": "v1.schema.json"}, {"name": "checks.py"}, {"name": "examples"}]


def api_get(path):
    return {spec: {"versions": ["1"]} for spec in ("fdo", "model-card", "pathogen-card", "scenario-card",
                                                "publication", "benchmark-definition")}


def api_post(path, body=None):
    return {"valid": False, "validator": "episerve-specs 0.7.0"}


def ckan_get(path):
    if "type-benchmark-data" in path:
        val = {"validator": "episerve-specs 0.8.0", "valid": False, "issues": [{"severity": "error"}]}
        return {"result": {"count": 1, "results": [{"name": "q2", "resources": [
            {"name": "fdo.json"},
            {"name": "benchmark-definition.json", "spec_validation": json.dumps(val)}]}]}}
    if "type-publication" in path:
        val = {"validator": "episerve-specs 0.23.0", "valid": True, "issues": []}
        return {"result": {"count": 1, "results": [{"name": "q4", "extras": [
            {"key": "publication_validation", "value": json.dumps(val)}]}]}}
    if "type-scenario-card" in path:
        val = {"validator": "episerve-specs 0.19.0", "valid": True, "issues": [{"severity": "warning"}]}
        return {"result": {"count": 1, "results": [{"name": "q3", "extras": [
            {"key": "scenario_card_validation", "value": json.dumps(val)}]}]}}
    if "type-pathogen-card" in path:
        val = {"validator": "episerve-specs 0.8.0", "valid": True, "issues": []}
        return {"result": {"count": 1, "results": [{"name": "q1", "extras": [
            {"key": "pathogen_card_validation", "value": json.dumps(val)}]}]}}
    return {"result": {"count": 1, "results": [
        card("episerve-specs 0.7.1", [{"severity": "warning", "message": "secret text",
                                       "path": "a"}])]}}


class ParseTests(unittest.TestCase):
    def test_parse_release_forms(self):
        for t in ("v0.7.1", "0.7.1", "episerve-specs 0.7.1"):
            self.assertEqual(collect.parse_release(t), (0, 7, 1))
        self.assertIsNone(collect.parse_release("latest"))
        self.assertEqual(collect.release_str((0, 7, 1)), "0.7.1")

    def test_release_from_validator_string(self):
        self.assertEqual(collect.parse_release("episerve-specs 0.7.0"), (0, 7, 0))
        self.assertEqual(collect.parse_release("0.7.0"), (0, 7, 0))
        self.assertIsNone(collect.parse_release("something else 1.2"))
        self.assertIsNone(collect.parse_release(None))

    def test_latest_release_ignores_non_release_tags(self):
        tags = ["latest", "v0.10.0", "v0.9.1", "v1.0.0-rc1", "docs"]
        self.assertEqual(collect.latest_release(tags), "0.10.0")
        self.assertIsNone(collect.latest_release(["latest"]))

    def test_schema_versions_sorted(self):
        names = ["v10.schema.json", "v2.schema.json", "README.md", "checks.py"]
        self.assertEqual(collect.schema_versions(names), ["2", "10"])

    def test_catalog_reads_a_resource_validation(self):
        val = json.dumps({"validator": "episerve-specs 0.9.0", "valid": True,
                          "issues": [{"severity": "warning"}]})
        pk = [{"name": "b1", "resources": [{"name": "benchmark-definition.json", "spec_validation": val}]},
              {"name": "b2", "resources": [{"name": "fdo.json"}]}]
        self.assertEqual(collect.catalog_summary(pk, ("resource", "benchmark-definition.json")),
                         {"releases": ["0.9.0"], "valid": 1, "total": 2, "warnings": 1})

    def test_catalog_counts_cards_without_validation(self):
        pk = [card("episerve-specs 0.7.1", [{"severity": "warning"}]),
              card("episerve-specs 0.7.0"),
              {"name": "m3", "extras": [{"key": "x", "value": "y"}]},
              {"name": "m4", "extras": [{"key": "model_card_validation",
                                         "value": "{not json"}]}]
        self.assertEqual(collect.catalog_summary(pk),
                         {"releases": ["0.7.0", "0.7.1"], "valid": 2,
                          "total": 4, "warnings": 1})


class CollectTests(unittest.TestCase):
    def test_collect_specs_shape(self):
        s = collect.collect_specs(github_get, api_get, api_post, ckan_get)
        gh = {"release": "0.7.1", "versions": ["1"]}
        api = {"release": "0.7.0", "versions": ["1"]}
        self.assertEqual(s, {"latest": "0.7.1", "rows": [
            {"spec": "model-card", "github": gh, "api": api,
             "catalog": {"releases": ["0.7.1"], "valid": 1, "total": 1, "warnings": 1}},
            {"spec": "fdo", "github": gh, "api": api,
             "catalog": {"recorded": False}},
            {"spec": "pathogen-card", "github": gh, "api": api,
             "catalog": {"releases": ["0.8.0"], "valid": 1, "total": 1, "warnings": 0}},
            {"spec": "scenario-card", "github": gh, "api": api,
             "catalog": {"releases": ["0.19.0"], "valid": 1, "total": 1, "warnings": 1}},
            {"spec": "publication", "github": gh, "api": api,
             "catalog": {"releases": ["0.23.0"], "valid": 1, "total": 1, "warnings": 0}},
            {"spec": "benchmark-definition", "github": gh, "api": api,
             "catalog": {"releases": ["0.8.0"], "valid": 0, "total": 1, "warnings": 0}}]})

    def test_one_failing_catalog_query_keeps_the_other(self):
        def partly(path):
            if "type-pathogen-card" in path:
                raise OSError("down")
            return ckan_get(path)
        rows = {r["spec"]: r for r in collect.collect_specs(github_get, api_get, api_post, partly)["rows"]}
        self.assertIsNone(rows["pathogen-card"]["catalog"])
        self.assertEqual(rows["model-card"]["catalog"]["total"], 1)

    def test_collect_specs_api_without_a_new_spec(self):
        def old_get(path):
            return {k: v for k, v in api_get(path).items() if k != "pathogen-card"}

        def old_post(path, body=None):
            if path.endswith("/pathogen-card"):
                raise OSError("404")
            return api_post(path, body)
        s = collect.collect_specs(github_get, old_get, old_post, ckan_get)
        rows = {row["spec"]: row for row in s["rows"]}
        self.assertIsNone(rows["pathogen-card"]["api"])
        for spec in ("model-card", "fdo"):
            self.assertEqual(rows[spec]["api"], {"release": "0.7.0", "versions": ["1"]})

    def test_collect_specs_github_down(self):
        def down(path):
            raise OSError("secret-host")
        s = collect.collect_specs(down, api_get, api_post, ckan_get)
        self.assertIsNone(s["latest"])
        for row in s["rows"]:
            self.assertIsNone(row["github"])
            self.assertEqual(row["api"]["release"], "0.7.0")
        self.assertEqual(s["rows"][0]["catalog"]["total"], 1)

    def test_collect_specs_no_issue_text_leaks(self):
        text = json.dumps(collect.collect_specs(github_get, api_get, api_post, ckan_get))
        self.assertNotIn("secret text", text)
        self.assertNotIn("model__x", text)

    def test_main_writes_specs(self):
        src = collect.Sources(
            k8s_get=ready, prefect_post=prefect_post, alerts_get=lambda: [],
            previous_get=lambda: {"schema": 1, "history": {}}, check_url=lambda u: True,
            github_get=github_get, api_get=api_get, api_post=api_post,
            ckan_get=ckan_get)
        with tempfile.TemporaryDirectory() as d:
            out = os.path.join(d, "s.json")
            self.assertEqual(collect.main({"OUTPUT": out}, src), 0)
            with open(out) as f:
                data = json.load(f)
        self.assertEqual(data["specs"]["latest"], "0.7.1")


if __name__ == "__main__":
    unittest.main()

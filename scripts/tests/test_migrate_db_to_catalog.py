import contextlib
import io
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import MagicMock, Mock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import migrate_db_to_catalog as m


def rec(name, n=1):
    return dict(sql=f"CREATE VIEW {m.quote_ident(name)} AS SELECT {n} AS i;",
                columns=[["i", "INTEGER"]], column_comments={}, schema_name="main")


def snap(**views):
    return dict(views=views, exported_at="test", source="test")


class Dependencies(unittest.TestCase):
    def deps(self, query):
        return m.extract_dependencies("out", "CREATE VIEW out AS " + query, {"V_Base", "other", "Ä"})

    def test_nonrecursive_self(self):
        self.assertEqual(self.deps("WITH v_base AS (SELECT * FROM v_base) SELECT * FROM v_base"), ["V_Base"])

    def test_recursive(self):
        self.assertEqual(self.deps("WITH RECURSIVE v_base(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM v_base WHERE i<3) SELECT * FROM v_base"), [])

    def test_qualified(self):
        for prefix in ("main.", '"db".main.'):
            self.assertEqual(self.deps(f"WITH v_base AS (SELECT 1) SELECT * FROM {prefix}v_base"), ["V_Base"])

    def test_local_cte(self):
        inner = "(WITH v_base AS (SELECT 1) SELECT * FROM v_base)"
        self.assertEqual(self.deps(f"SELECT * FROM {inner} t JOIN other USING(i)"), ["other"])
        self.assertEqual(self.deps(f"SELECT * FROM {inner} t UNION ALL (SELECT * FROM v_base)"), ["V_Base"])

    def test_prior_cte_and_nested(self):
        self.assertEqual(self.deps('WITH v_base(i) AS NOT MATERIALIZED (SELECT 1), t AS (SELECT * FROM v_base) SELECT * FROM t, (SELECT * FROM other)'), ["other"])

    def test_ascii(self):
        self.assertEqual(m.ascii_lower("AZÄİß"), "azÄİß")
        self.assertEqual(self.deps("SELECT * FROM ä"), [])
        self.assertEqual(m.topological_sort_views({"a": {"sql": "SELECT * FROM z"}, "Z": rec("Z")}), (["Z", "a"], []))


class Audit(unittest.TestCase):
    def test_collision_pad(self):
        rows = [[("db","main","A","SELECT 1",None), ("db","main","a","SELECT 2",None),
                 ("db","main","B ","SELECT 3",None)], [("db","main","A","x ","INT",None)], [], []]
        with self.assertRaises(ValueError):
            m.extract_from_duckdb_conn(Mock(side_effect=rows), "test")
        s = m.extract_from_duckdb_conn(Mock(side_effect=rows), "test", allow_non_main_schema=True)
        report = m.audit_report(s, [])
        self.assertTrue(report["collisions"])
        self.assertEqual(len(report["trailing_spaces"]), 2)
        with self.assertRaises(ValueError):
            m.validate_snapshot_schemas(s)

    def test_paths(self):
        s = snap(**{k: {"sql": "SELECT * FROM " + v} for k,v in {
            "a":"read_parquet(['s3://b/x/1','s3://b/x/*.p'])", "b":"read_csv('s3://b/xx/a?')",
            "c":"read_json('/outside/[1]')", "d":"'s3://b/x/1'", "e":"'/outside/file'",
            "f":"read_parquet('s3://b/x/data') /* FROM '/bad' */",
            "g":"read_parquet('s3://b/x/../bad')", "h":"read_csv('data.csv')"
        }.items()})
        r = m.audit_report(s, ["s3://b/x", "/other/"])
        self.assertEqual(set(r["incompatible_or_needs_rewrite"]), set("abcde"))
        self.assertEqual(set(r["outside_allowed_prefix"]), set("bcegh"))
        self.assertFalse(m.audit_report(s, [])["outside_allowed_prefix"])

    def test_legacy_literal_rendering(self):
        paths, issues = m.external_references('SELECT * FROM "s3://b/path"')
        self.assertEqual((paths, issues), (["s3://b/path"], ["literal_table"]))
        self.assertEqual(m.external_references('SELECT * FROM "t"'), ([], []))

    def test_non_main(self):
        with self.assertRaises(ValueError):
            m.validate_snapshot_schemas(snap(a=dict(rec("a"), schema_name="other")))

    def test_rendered_join_spine_only(self):
        a = "a INNER JOIN b ON ((a.x = b.x))"
        b = " INNER JOIN c ON ((a.y = c.y))"
        self.assertTrue(m.same_definition(f"SELECT * FROM {a}{b}", f"SELECT * FROM (({a}){b})"))
        self.assertFalse(m.same_definition(f"SELECT * FROM {a}{b}", f"SELECT * FROM (({a}){b.replace('c.y','c.z')})"))
        self.assertFalse(m.same_definition("SELECT (i+2)*3 FROM t", "SELECT i+2*3 FROM t"))

    def test_equivalence(self):
        self.assertTrue(m.same_definition('CREATE VIEW main."v" AS SELECT "id" FROM "t";',
                                          'CREATE VIEW v AS SELECT id FROM t'))
        for a,b in [("1","2"),("j.A","j.a"),("j.'a'","j.'A'"),("v FROM t WHERE i>1","v FROM t WHERE i>2"),
                    ("x","y"),("struct_pack(unnest := 1)","struct_pack(UNNEST := 1)"),
                    ('"1"', '1'), ('"NULL"', 'NULL'), ("'x y'","'xy'")]:
            self.assertFalse(m.same_definition("SELECT "+a,"SELECT "+b))


class PostChecks(unittest.TestCase):
    def catalog(self, *, digest="abc", key="v", water=5, order="ORDER", sql=None, comments=None):
        driver = MagicMock()
        cursor = driver.connect.return_value.cursor.return_value.__enter__.return_value
        cursor.fetchall.side_effect = [
            [("5.7-OceanBase", "4.2.5.5")],
            [("alloc", f"CREATE TABLE alloc (...) AUTO_INCREMENT_MODE = '{order}'")],
            [(water,5)], [("V", key, digest, sql or rec("V")["sql"], None)], comments or []]
        with patch.dict(sys.modules, pymysql=driver), contextlib.redirect_stdout(io.StringIO()):
            m.verify_catalog("mysql://audit%40tenant@db/isolated", snap(v=rec("v")), "")
        for call in cursor.execute.call_args_list:
            self.assertTrue(call.args[0].startswith(("SELECT", "SHOW")))

    def test_catalog(self):
        self.catalog()

    def test_corrupt_catalog(self):
        for changes in (dict(digest=None), dict(key=None), dict(water=4), dict(order="NOORDER"),
                        dict(sql=rec("V", 2)["sql"]), dict(comments=[("V","i","extra")])):
            with self.subTest(changes=changes), self.assertRaises(ValueError):
                self.catalog(**changes)

    def test_reader_schema_and_sample(self):
        args = Mock(verify_reader_flights="grpc://a,grpc://b", verify_catalog_mysql_url="",
                    source_db="", source_flight="grpc://old", sample_compare=2)
        calls = []
        def query(conn, sql):
            calls.append((conn.uri, sql))
            if "information_schema" in sql:
                return [("V","i","INTEGER")]
            if "LIMIT 0" in sql:
                return []
            return [(1,)]

        with patch.object(m,"open_endpoint",side_effect=lambda _,u,*args: Mock(uri=u)), \
             patch.object(m,"flight_query",side_effect=query), contextlib.redirect_stdout(io.StringIO()):
            m.verify_endpoints(args, snap(v=rec("v")))
            self.assertEqual([u for u,q in calls if "LIMIT 0" in q], ["grpc://a","grpc://b"])
            self.assertEqual([u for u,q in calls if "ORDER BY ALL" in q], ["grpc://old","grpc://a","grpc://b"])
            with self.assertRaisesRegex(ValueError, "column type"):
                m.verify_endpoints(args, snap(v=dict(rec("v"),columns=[["i","DATE"]])))

    def test_sample_difference(self):
        args = Mock(verify_reader_flights="", verify_catalog_mysql_url="", source_db="", sample_compare=1)
        with patch.object(m,"open_endpoint"), \
             patch.object(m,"flight_query",side_effect=[[(1,)],[(10,)],[(1,)],[(20,)]]):
            with self.assertRaisesRegex(ValueError, "ordered sample mismatch"):
                m.verify_endpoints(args,snap(v=rec("v")))


class CLI(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.path = Path(tmp.name)/"owned.json"
        self.hash = m.compute_view_sql_sha256(rec("V")["sql"])
        self.old = {"V": {"sql_sha256":self.hash, "note":"keep"}}
        self.save(self.old)

    def save(self, entries):
        m.save_managed_manifest(str(self.path),"",entries,"grpc://target")

    def cli(self, source, target, *args, live=None):
        out = io.StringIO()
        steps = [target] + ([live] if live else []) + [target]
        with patch.object(sys,"argv",["tool","--mode","diff","--source-json","stub","--target-flight","grpc://target","--managed-manifest",str(self.path),*args]), \
             patch.object(m,"load_source_snapshot",return_value=source), \
             patch.object(m,"connect_flight"), patch.object(m,"flight_exec_ddl") as ddl, \
             patch.object(m,"extract_from_duckdb_conn",side_effect=steps), \
             contextlib.redirect_stdout(out), contextlib.redirect_stderr(out):
            try:
                m.main()
                rc = 0
            except SystemExit as e:
                rc = e.code
        self.calls = ddl.call_args_list
        self.out = out.getvalue()
        self.entries = json.loads(self.path.read_text()).get("managed_entries")
        return rc

    def test_drift_blocks_before_any_writes(self):
        before = self.path.read_bytes()
        self.assertNotEqual(self.cli(snap(V=rec("V",2),new=rec("new")),snap(V=rec("V",2))),0)
        self.assertIn("drifted_zero_write",self.out)
        self.assertEqual(self.path.read_bytes(),before)
        self.assertFalse(self.calls)

    def test_same_preserves_entry(self):
        s = snap(V=rec("V"))
        self.assertEqual(self.cli(s,s),0)
        self.assertEqual(self.entries,self.old)

    def test_adopt(self):
        s = snap(V=rec("V",2))
        self.assertEqual(self.cli(s,s,"--adopt-existing"),0)
        self.assertEqual(self.entries["V"]["sql_sha256"],m.compute_view_sql_sha256(rec("V",2)["sql"]))

    def test_legacy_no_hash(self):
        self.path.write_text(json.dumps({"manifest_version":2,"managed_views":["V"]}))
        s = snap(V=rec("V"))
        self.assertEqual(self.cli(s,s),0)
        self.assertEqual(self.entries,{"V":{}})
        self.assertNotEqual(self.cli(snap(),s,"--prune-deleted"),0)
        self.assertIn("SKIP LEGACY-UNVERIFIED",self.out)
        self.assertFalse(self.calls)

    def test_prune_drift(self):
        self.assertNotEqual(self.cli(snap(),snap(V=rec("V",2)),"--prune-deleted"),0)
        self.assertIn("SKIP DRIFTED",self.out)
        self.assertFalse(self.calls)

    def test_prune_recheck(self):
        self.assertNotEqual(self.cli(snap(),snap(V=rec("V")),"--prune-deleted",live=snap(V=rec("V",2))),0)
        self.assertIn("DRIFTED-AT-DROP",self.out)
        self.assertFalse(self.calls)

    def test_no_implicit_prune(self):
        self.assertNotEqual(self.cli(snap(),snap(V=rec("V"))),0)
        self.assertFalse(self.calls)

    def test_scope(self):
        self.assertEqual(self.cli(snap(),snap(),"--view-prefix","other_","--prune-deleted"),0)
        self.assertEqual(self.entries,self.old)
        with self.assertRaises(ValueError):
            m.resolve_effective_scope({"scope":{"view_prefix_filter":"x_"}},"")

    def test_case_drift(self):
        self.assertNotEqual(self.cli(snap(v=rec("v",2)),snap(V=rec("V",2)),"--prune-deleted"),0)
        self.assertIn("drifted_zero_write",self.out)
        self.assertFalse(self.calls)


if __name__ == "__main__":
    unittest.main()

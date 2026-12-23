#!/usr/bin/env python3
"""Offline tests for the Jarvis intelligence foundation."""
import ast
import asyncio
import hashlib
import hmac
import json
import sqlite3
import sys
import tempfile
import time
import unittest
from unittest.mock import patch
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from multibot.jarvis import (
    AnomalyModel, DecisionEngine, DeploymentApprovalGate, DependencyImpactAnalyzer, EngineeringChangeOrchestrator, EngineeringPlanner, ExperienceStore, IndependentCodeReviewer, IsolatedPatchWorkspace, JarvisCore, ModelGateway, PatchPreflight, RollbackManager, RuntimePostconditionVerifier, StagedReleaseAdapter,
)
from multibot import jarvis_telegram
from multibot import jarvis_operations

class JarvisTests(unittest.TestCase):
    def test_legacy_incident_database_migrates_in_place_to_jarvis_tables(self):
        db = sqlite3.connect(":memory:")
        db.row_factory = sqlite3.Row
        db.execute("CREATE TABLE guardian_meta(key TEXT PRIMARY KEY, value TEXT NOT NULL)")
        db.execute("INSERT INTO guardian_meta VALUES('schema_version','2')")
        db.execute("""CREATE TABLE guardian_events(
            event_id TEXT PRIMARY KEY, creator_id TEXT, source_incident_id TEXT,
            component TEXT NOT NULL, phase TEXT NOT NULL, severity TEXT NOT NULL,
            status TEXT NOT NULL, summary TEXT NOT NULL, diagnostic_json TEXT NOT NULL,
            fingerprint TEXT NOT NULL, problem_signature TEXT, created_at REAL NOT NULL,
            updated_at REAL NOT NULL, resolved_at REAL, resolution TEXT)""")
        db.execute("""INSERT INTO guardian_events VALUES(
            'evt-preserve','creator-a',NULL,'multibot/jarvis_service.py',
            'process_health','high','open','retained incident','{}','fingerprint',
            NULL,1.0,1.0,NULL,NULL)""")
        jarvis_operations.ensure_schema(db)
        row = db.execute("SELECT event_id,summary FROM jarvis_events").fetchone()
        self.assertEqual((row["event_id"], row["summary"]),
                         ("evt-preserve", "retained incident"))
        self.assertEqual(db.execute(
            "SELECT value FROM jarvis_meta WHERE key='schema_version'"
        ).fetchone()[0], "2")
        remaining = db.execute(
            "SELECT name FROM sqlite_master WHERE type='table' AND name LIKE 'guardian_%'"
        ).fetchall()
        self.assertEqual(remaining, [])
        db.close()

    def test_admin_bot_registers_owner_only_jarvis_chat_and_approval_handlers(self):
        admin_path = ROOT / "admin" / "legacy_admin" / "admin_bot.py"
        source = admin_path.read_text(encoding="utf-8")
        ast.parse(source)
        self.assertIn("register_admin_handlers(app, background_handler)", source)
        self.assertNotIn("async def jarvis_command(", source)
        self.assertNotIn('CommandHandler("jarvis"', source)
        telegram_source = (ROOT / "multibot" / "jarvis_telegram.py").read_text(encoding="utf-8")
        ast.parse(telegram_source)
        self.assertIn('CommandHandler("jarvis", background_handler(jarvis_command, "jarvis_command"))', telegram_source)
        self.assertIn('pattern=r"^jrv:(review|approve|reject):"', telegram_source)
        self.assertIn('filters.TEXT & ~filters.COMMAND', telegram_source)
        self.assertIn("query.from_user.id != admin_module.OWNER_ID", telegram_source)
        self.assertIn("admin_module.allowed(update)", telegram_source)
        self.assertIn('update.effective_chat.type != "private"', telegram_source)

    def test_telegram_review_returns_owner_scoped_patch_preview(self):
        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "telegram.sqlite3"
            service = jarvis_telegram.JarvisTelegramService(
                db_path=db_path, core=object(), orchestrator=object(), gateway=object(),
            )
            prepared = {
                "patch_preflight": {"files": ["engine/sample.py"], "diff_sha256": "a" * 64},
                "tests": {"status": "passed"},
                "review": {"verdict": "approve", "reviewer_provider": "groq"},
            }
            with jarvis_telegram._db(db_path) as db:
                db.execute(
                    "INSERT INTO jarvis_telegram_changes "
                    "(change_id,owner_id,goal,diff,prepared_json,status,created_at,updated_at) "
                    "VALUES(?,?,?,?,?,'awaiting_owner',?,?)",
                    ("jrv_0123456789abcdef", "1001", "Fix Telegram approvals",
                     "--- a/engine/sample.py\n+++ b/engine/sample.py\n@@ -1 +1 @@\n-old\n+new\n",
                     json.dumps(prepared), time.time(), time.time()),
                )
            denied = service.review_change(1002, "jrv_0123456789abcdef")
            self.assertEqual(denied["status"], "blocked")
            result = service.review_change(1001, "jrv_0123456789abcdef")
            self.assertEqual(result["status"], "awaiting_owner")
            self.assertIn("Fix Telegram approvals", result["message"])
            self.assertIn("groq", result["message"])
            self.assertIn("PATCH PREVIEW", result["message"])

    def test_telegram_owner_approval_expires_stale_proposals(self):
        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "telegram.sqlite3"
            service = jarvis_telegram.JarvisTelegramService(
                db_path=db_path, core=object(), orchestrator=object(), gateway=object(),
            )
            with jarvis_telegram._db(db_path) as db:
                db.execute(
                    "INSERT INTO jarvis_telegram_changes "
                    "(change_id,owner_id,goal,diff,prepared_json,status,created_at,updated_at) "
                    "VALUES(?,?,?,?,?,'awaiting_owner',?,?)",
                    ("jrv_fedcba9876543210", "1001", "Old change", "diff", "{}",
                     time.time() - 7200, time.time() - 7200),
                )
            result = service.approve_change(1001, "jrv_fedcba9876543210")
            self.assertEqual(result["status"], "blocked")
            self.assertIn("expired", result["message"])
            self.assertEqual(service.pending(1001), [])

    def test_telegram_pending_change_is_owner_scoped_and_rejection_is_explicit(self):
        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "telegram.sqlite3"
            service = jarvis_telegram.JarvisTelegramService(
                db_path=db_path, core=object(), orchestrator=object(), gateway=object(),
            )
            with jarvis_telegram._db(db_path) as db:
                db.execute(
                    "INSERT INTO jarvis_telegram_changes "
                    "(change_id,owner_id,goal,diff,prepared_json,status,created_at,updated_at) "
                    "VALUES(?,?,?,?,?,'awaiting_owner',?,?)",
                    ("jrv_0123456789abcdef", "1001", "Fix the test", "diff", "{}", time.time(), time.time()),
                )
            self.assertEqual(len(service.pending(1001)), 1)
            self.assertEqual(service.pending(1002), [])
            denied = service.reject_change(1002, "jrv_0123456789abcdef")
            self.assertEqual(denied["status"], "blocked")
            rejected = service.reject_change(1001, "jrv_0123456789abcdef")
            self.assertEqual(rejected["status"], "rejected")
            self.assertEqual(service.pending(1001), [])

    def test_telegram_redacts_secrets_and_rejects_credential_bearing_source(self):
        clean = jarvis_telegram._redact_message("please fix api_key=supersecretvalue123456")
        self.assertNotIn("supersecretvalue123456", clean)
        self.assertIn("[REDACTED]", clean)
        self.assertTrue(jarvis_telegram._source_contains_secret(
            "API_KEY = 'supersecretvalue1234567890'"
        ))
        self.assertFalse(jarvis_telegram._source_contains_secret(
            "API_KEY = os.environ.get('SERVICE_API_KEY')"
        ))

    def test_telegram_large_source_uses_only_requested_ast_symbols(self):
        with tempfile.TemporaryDirectory() as tmp:
            source = Path(tmp) / "large.py"
            source.write_text(
                "unused = '" + ("x" * 15000) + "'\n"
                "def selected_feature():\n    return 42\n",
                encoding="utf-8",
            )
            context = jarvis_telegram._source_context(
                "multibot/large.py", source, ["selected_feature"],
            )
            self.assertIn("def selected_feature", context)
            self.assertNotIn("unused =", context)

    def test_telegram_diff_extraction_and_source_allowlist_fail_closed(self):
        diff = jarvis_telegram._extract_diff(
            "--- a/engine/sample.py\n+++ b/engine/sample.py\n@@ -1 +1 @@\n-old\n+new\n"
        )
        self.assertTrue(diff.startswith("--- a/engine/sample.py"))
        preflight = PatchPreflight.validate(diff)
        self.assertEqual(preflight["files"], ["engine/sample.py"])
        with self.assertRaises(ValueError):
            jarvis_telegram._safe_source_path("../secrets/token.txt")
        with self.assertRaises(ValueError):
            jarvis_telegram._extract_diff("Here is a suggestion, not a diff.")

    def test_change_learning_requires_all_verification_gates(self):
        with tempfile.TemporaryDirectory() as tmp:
            store = ExperienceStore(Path(tmp) / "learning.sqlite3")
            features = {"cpu_pressure": 0.2, "queue_backlog": 0}
            digest = "a" * 64
            blocked = store.record_change_outcome(
                "change_0001", digest, features, "recovered",
                tests_passed=True, independent_review_passed=True,
                postconditions_passed=False,
            )
            self.assertFalse(blocked["verified"])
            forged = store.record_change_outcome(
                "change_0003", digest, features, "healthy",
                tests_passed=True, independent_review_passed=True,
                postconditions_passed=True,
                postcondition_evidence_sha256="e" * 64,
            )
            self.assertFalse(forged["verified"])
            self.assertEqual(len(store.training_rows()), 0)
            store.record_change_evidence(
                "change_0002", digest, dependency_paths=[],
                test_profiles=["jarvis"], tests_passed=True,
                implementer_provider="gemini", reviewer_provider="groq",
                review_verdict="approve", review_confidence=0.98,
                findings=[], review_passed=True,
            )
            passed = store.record_change_outcome(
                "change_0002", digest, features, "healthy",
                tests_passed=True, independent_review_passed=True,
                postconditions_passed=True,
                postcondition_evidence_sha256="e" * 64,
            )
            self.assertTrue(passed["eligible_for_training"])
            self.assertEqual(len(store.training_rows()), 1)

    def test_change_evidence_is_persisted_without_raw_review_output(self):
        with tempfile.TemporaryDirectory() as tmp:
            store = ExperienceStore(Path(tmp) / "evidence.sqlite3")
            result = store.record_change_evidence(
                "change_0020", "c" * 64,
                dependency_paths=["engine/core.py"],
                test_profiles=["jarvis", "workflow"],
                tests_passed=True, implementer_provider="gemini",
                reviewer_provider="groq", review_verdict="approve", review_confidence=0.96,
                findings=[{"severity": "low", "issue": "Minor naming concern"}],
                review_passed=True,
            )
            self.assertTrue(result["evidence_persisted"])
            with store.session() as db:
                row = db.execute(
                    "SELECT tests_passed,review_passed,reviewer_provider,review_verdict "
                    "FROM change_evidence WHERE change_id=?",
                    ("change_0020",),
                ).fetchone()
            self.assertEqual(tuple(row), (1, 1, "groq", "approve"))
            with self.assertRaises(ValueError):
                store.record_change_evidence(
                    "change_0020", "d" * 64,
                    dependency_paths=[], test_profiles=["jarvis"],
                    tests_passed=True, implementer_provider="gemini",
                    reviewer_provider="groq", review_verdict="approve",
                    review_confidence=0.96, findings=[], review_passed=True,
                )

    def test_recurrence_evaluation_counts_only_verified_linked_outcomes(self):
        with tempfile.TemporaryDirectory() as tmp:
            store = ExperienceStore(Path(tmp) / "recurrence.sqlite3")
            for index, digest_char in enumerate(("a", "b"), start=1):
                change_id = f"regression_{index:04d}"
                digest = digest_char * 64
                store.record_change_evidence(
                    change_id, digest, dependency_paths=[],
                    test_profiles=["jarvis"], tests_passed=True,
                    implementer_provider="gemini", reviewer_provider="groq",
                    review_verdict="approve", review_confidence=0.96,
                    findings=[], review_passed=True,
                )
                store.record_change_outcome(
                    change_id, digest, {"error_rate": 0.2}, "recovered",
                    tests_passed=True, independent_review_passed=True,
                    postconditions_passed=True,
                    postcondition_evidence_sha256="f" * 64,
                    regression_key="jarvis_process_health",
                )
            result = store.evaluate_recurrence("jarvis_process_health", window_days=30)
            self.assertEqual(result["verified_occurrences"], 2)
            self.assertTrue(result["recurrence_detected"])
            self.assertFalse(result["automatic_remediation"])

    def test_experience_store_only_trains_verified_rows(self):
        with tempfile.TemporaryDirectory() as tmp:
            store = ExperienceStore(Path(tmp) / "memory.sqlite3")
            store.record({"cpu_pressure": 0.2, "queue_backlog": 1}, "observed", verified=False)
            with self.assertRaises(ValueError):
                store.record({"cpu_pressure": 0.3, "queue_backlog": 0}, "healthy", verified=True)
            store.record_change_evidence(
                "verified_0001", "b" * 64, dependency_paths=[],
                test_profiles=["jarvis"], tests_passed=True,
                implementer_provider="gemini", reviewer_provider="groq",
                review_verdict="approve", review_confidence=0.95,
                findings=[], review_passed=True,
            )
            store.record_change_outcome(
                "verified_0001", "b" * 64,
                {"cpu_pressure": 0.3, "queue_backlog": 0}, "healthy",
                tests_passed=True, independent_review_passed=True,
                postconditions_passed=True,
                postcondition_evidence_sha256="f" * 64,
            )
            self.assertEqual(len(store.training_rows()), 1)
            self.assertEqual(len(store.training_rows(verified_only=False)), 2)

    def test_rejects_invalid_or_sensitive_feature_names(self):
        with self.assertRaises(ValueError):
            ExperienceStore.normalize_features({"api_key": "secret"})
        with self.assertRaises(ValueError):
            ExperienceStore.normalize_features({"cpu_pressure": float("nan")})

    def test_anomaly_model_fallback_and_score(self):
        model = AnomalyModel()
        rows = [{"features": {"cpu_pressure": 0.1 + i * 0.001}, "verified": True, "outcome": "healthy"}
                for i in range(14)]
        trained = model.fit(rows)
        self.assertTrue(trained["ready"])
        self.assertEqual(trained["backend"], "robust-median-mad")
        scored = model.score({"cpu_pressure": 0.9})
        self.assertTrue(scored["anomaly"])

    def test_anomaly_model_persists_and_reloads_integrity_checked_artifact(self):
        with tempfile.TemporaryDirectory() as tmp:
            artifact = Path(tmp) / "model.json"
            rows = [{"features": {"cpu_pressure": 0.10 + i * 0.001,
                                  "queue_backlog": float(i % 3)},
                     "verified": True, "outcome": "healthy"} for i in range(20)]
            model = AnomalyModel(artifact)
            trained = model.fit(rows)
            self.assertTrue(trained["ready"])
            self.assertTrue(trained["artifact_saved"])
            self.assertEqual(artifact.stat().st_mode & 0o777, 0o600)
            restored = AnomalyModel(artifact)
            loaded = restored.load()
            self.assertTrue(loaded["loaded"])
            self.assertEqual(restored.training_data_sha256, model.training_data_sha256)
            self.assertTrue(restored.score({"cpu_pressure": 0.9})["anomaly"])
            reused = AnomalyModel(artifact).fit(rows)
            self.assertTrue(reused["reused_artifact"])
            self.assertEqual(reused["artifact_sha256"], trained["artifact_sha256"])
            artifact.write_text(artifact.read_text(encoding="utf-8").replace(
                '"samples":20', '"samples":21'), encoding="utf-8")
            tampered = AnomalyModel(artifact).load()
            self.assertFalse(tampered["loaded"])

    def test_anomaly_model_refuses_unverified_or_insufficient_training_data(self):
        with tempfile.TemporaryDirectory() as tmp:
            artifact = Path(tmp) / "must-not-exist.json"
            rows = [{"features": {"cpu_pressure": 0.1}, "verified": False, "outcome": "healthy"}
                    for _ in range(30)]
            model = AnomalyModel(artifact)
            result = model.fit(rows)
            self.assertFalse(result["ready"])
            self.assertFalse(artifact.exists())
            scored = model.score({"cpu_pressure": 0.9})
            self.assertFalse(scored["available"])
            self.assertEqual(scored["reason"], "model_not_ready")

    def test_model_update_audit_is_append_only_and_deduplicated(self):
        with tempfile.TemporaryDirectory() as tmp:
            store = ExperienceStore(Path(tmp) / "audit.sqlite3")
            kwargs = {"artifact_sha256": "a" * 64, "training_data_sha256": "b" * 64,
                      "sample_count": 20, "feature_names": ["cpu_pressure"]}
            first = store.record_model_update(**kwargs)
            second = store.record_model_update(**kwargs)
            self.assertTrue(first["inserted"])
            self.assertFalse(second["inserted"])
            history = store.model_update_history()
            self.assertEqual(len(history), 1)
            self.assertEqual(history[0]["artifact_sha256"], "a" * 64)
            with store.session() as db:
                with self.assertRaises(sqlite3.IntegrityError):
                    db.execute("UPDATE model_updates SET sample_count=999")
                with self.assertRaises(sqlite3.IntegrityError):
                    db.execute("DELETE FROM model_updates")

    def test_prediction_drift_monitor_requires_minimum_evidence(self):
        with tempfile.TemporaryDirectory() as tmp:
            store = ExperienceStore(Path(tmp) / "drift.sqlite3")
            digest = "f" * 64
            initial = store.evaluate_model_drift(digest)
            self.assertEqual(initial["status"], "insufficient_data")
            for index in range(10):
                store.record_model_prediction(
                    artifact_sha256=digest,
                    features={"cpu_pressure": 0.9, "queue_backlog": 10},
                    anomaly_score=4.0, anomaly=True,
                )
            result = store.evaluate_model_drift(digest)
            self.assertEqual(result["status"], "drift_signal")
            self.assertTrue(result["drift_signal"])
            self.assertEqual(result["samples"], 10)
            self.assertEqual(result["anomaly_rate"], 1.0)

    def test_model_quality_uses_verified_stratified_holdout_and_reports_metrics(self):
        model = AnomalyModel()
        rows = []
        for i in range(48):
            rows.append({"features": {"cpu_pressure": 0.10 + (i % 7) * 0.005,
                                      "queue_backlog": float(i % 3)},
                         "outcome": "healthy", "verified": True,
                         "signature": "healthy-" + str(i)})
        for i in range(24):
            rows.append({"features": {"cpu_pressure": 0.90 + (i % 5) * 0.01,
                                      "queue_backlog": 20.0 + (i % 4)},
                         "outcome": "failed", "verified": True,
                         "signature": "failed-" + str(i)})
        rows.append({"features": {"cpu_pressure": 1.0}, "outcome": "failed",
                     "verified": False, "signature": "unverified"})
        result = model.evaluate_quality(rows)
        self.assertEqual(result["status"], "evaluated")
        self.assertFalse(result["calibrated"])
        self.assertEqual(result["holdout_normal"], 12)
        self.assertEqual(result["holdout_incident"], 6)
        self.assertEqual(result["confusion"]["true_positive"], 6)
        self.assertEqual(result["confusion"]["false_positive"], 0)
        self.assertEqual(result["false_positive_rate"], 0.0)
        self.assertTrue(result["quality_gate_passed"])

    def test_model_quality_refuses_insufficient_independent_labels(self):
        rows = [{"features": {"cpu_pressure": 0.1}, "outcome": "healthy",
                 "verified": True, "signature": "h-" + str(i)} for i in range(15)]
        rows += [{"features": {"cpu_pressure": 0.9}, "outcome": "failed",
                  "verified": True, "signature": "f-" + str(i)} for i in range(4)]
        result = AnomalyModel().evaluate_quality(rows)
        self.assertEqual(result["status"], "insufficient_evidence")
        self.assertFalse(result["calibrated"])

    def test_anomaly_training_excludes_verified_failed_and_degraded_outcomes(self):
        rows = [{"features": {"cpu_pressure": 0.1 + i * 0.001},
                 "verified": True, "outcome": "failed"} for i in range(20)]
        result = AnomalyModel().fit(rows)
        self.assertFalse(result["ready"])
        self.assertEqual(result["samples"], 0)

    def test_store_filters_training_rows_to_stable_outcomes(self):
        with tempfile.TemporaryDirectory() as tmp:
            store = ExperienceStore(Path(tmp) / "stable.sqlite3")
            for outcome in ("healthy", "recovered", "failed", "degraded"):
                store.record_change_evidence(
                    "stable_" + outcome, ({"healthy":"a","recovered":"b","failed":"c","degraded":"d"}[outcome]) * 64,
                    dependency_paths=[], test_profiles=["jarvis"], tests_passed=True,
                    implementer_provider="gemini", reviewer_provider="groq",
                    review_verdict="approve", review_confidence=0.96, findings=[], review_passed=True,
                )
                store.record_change_outcome(
                    "stable_" + outcome, ({"healthy":"a","recovered":"b","failed":"c","degraded":"d"}[outcome]) * 64,
                    {"cpu_pressure": 0.2}, outcome, tests_passed=True,
                    independent_review_passed=True, postconditions_passed=True,
                    postcondition_evidence_sha256="e" * 64,
                )
            rows = store.training_rows(verified_only=True, outcomes={"healthy", "recovered"})
            self.assertEqual({row["outcome"] for row in rows}, {"healthy", "recovered"})
            self.assertEqual(len(rows), 2)

    def test_anomaly_model_training_fingerprint_is_order_independent(self):
        rows = [{"features": {"cpu_pressure": 0.1 + i * 0.001},
                 "verified": True, "outcome": "healthy"} for i in range(15)]
        first = AnomalyModel().fit(rows)
        second = AnomalyModel().fit(list(reversed(rows)))
        self.assertEqual(first["training_data_sha256"], second["training_data_sha256"])

    def test_decisions_never_let_ml_override_sensitive_state(self):
        result = DecisionEngine.decide(
            severity="low", confidence=0.99, reversible=True,
            verified_playbook=True, touches_sensitive_state=True,
        )
        self.assertEqual(result["authority"], "admin_approval")
        self.assertEqual(result["action"], "escalate")

    def test_unverified_playbook_never_auto_executes(self):
        result = DecisionEngine.decide(
            severity="medium", confidence=0.99, reversible=True,
            verified_playbook=False,
        )
        self.assertEqual(result["action"], "prepare_repair_plan")
        self.assertEqual(result["authority"], "review_required")

    def test_model_gateway_routes_only_to_cloud_providers(self):
        import sys
        from types import SimpleNamespace
        calls = []
        fake = SimpleNamespace(
            _omniroute=lambda prompt, **kw: calls.append(("omniroute", kw)) or "omni",
            _gemini=lambda prompt, **kw: calls.append(("gemini", kw)) or "gemini",
            _groq=lambda prompt, **kw: calls.append(("groq", kw)) or "groq",
        )
        previous = sys.modules.get("intelligence")
        sys.modules["intelligence"] = fake
        try:
            gateway = ModelGateway()
            with self.assertRaises(ValueError):
                gateway.complete("{}", "omniroute")
            self.assertEqual(gateway.complete("{}", "gemini"), "gemini")
            self.assertEqual(gateway.complete("{}", "groq"), "groq")
            with self.assertRaises(ValueError):
                gateway.complete("{}", "local_model")
        finally:
            if previous is None:
                sys.modules.pop("intelligence", None)
            else:
                sys.modules["intelligence"] = previous
        self.assertEqual([item[0] for item in calls], ["gemini", "groq"])

    def test_model_gateway_retries_transient_gemini_failure_once(self):
        import sys
        from types import SimpleNamespace
        from unittest.mock import patch
        calls = []
        def gemini(prompt, **kwargs):
            calls.append(kwargs)
            if len(calls) == 1:
                raise RuntimeError("AI provider HTTP 503: service_unavailable")
            return "ok"
        fake = SimpleNamespace(
            _gemini=gemini,
            _groq=lambda prompt, **kw: "groq",
        )
        previous = sys.modules.get("intelligence")
        sys.modules["intelligence"] = fake
        try:
            with patch("multibot.jarvis.time.sleep"):
                self.assertEqual(ModelGateway().complete("{}", "gemini"), "ok")
        finally:
            if previous is None:
                sys.modules.pop("intelligence", None)
            else:
                sys.modules["intelligence"] = previous
        self.assertEqual(len(calls), 2)

    def test_auto_gateway_falls_through_unavailable_providers(self):
        import sys
        from types import SimpleNamespace
        from unittest.mock import patch
        calls = []
        def gemini(prompt, **kw):
            calls.append("gemini")
            raise RuntimeError("AI provider HTTP 503: service_unavailable")
        def groq(prompt, **kw):
            calls.append("groq")
            return "verified cloud response"
        fake = SimpleNamespace(_gemini=gemini, _groq=groq)
        previous = sys.modules.get("intelligence")
        sys.modules["intelligence"] = fake
        try:
            with patch("multibot.jarvis.time.sleep"):
                result = JarvisCore().complete_any("test", timeout=1)
        finally:
            if previous is None:
                sys.modules.pop("intelligence", None)
            else:
                sys.modules["intelligence"] = previous
        self.assertEqual(result["status"], "passed")
        self.assertEqual(result["provider"], "groq")
        self.assertEqual(result["response"], "verified cloud response")
        self.assertEqual([row["provider"] for row in result["failed_providers"]], ["gemini"])
        self.assertEqual(calls, ["gemini", "gemini", "groq"])

    def test_auto_gateway_rejects_invalid_provider_chains(self):
        with self.assertRaises(ValueError):
            ModelGateway().complete_any("test", providers=("groq", "groq"))
        with self.assertRaises(ValueError):
            ModelGateway().complete("test", "local_model")

    def test_jarvis_diagnostic_handoff_uses_cloud_models(self):
        from unittest.mock import patch
        from multibot import jarvis_operations as jarvis
        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "jarvis.sqlite3"
            event_id, created = jarvis.record_event(
                "creator_test", "multibot/bridge.py", "synthetic_phase",
                "synthetic_fault", "Synthetic Jarvis handoff test",
                {"category": "synthetic_fault", "message": "sanitized fixture"},
                db_path,
            )
            self.assertTrue(created)
            calls = []
            def fake_consult(event, path=None, providers=None):
                calls.append((event, path, tuple(providers or ())))
                return {"primary_diagnosis": {"likely_cause": "synthetic test only"}}
            with patch.object(jarvis, "consult_event_ai", side_effect=fake_consult):
                results = JarvisCore().consult_pending_events(path=db_path, limit=1)
            self.assertEqual(len(results), 1)
            self.assertEqual(calls, [(event_id, db_path, ("gemini", "groq"))])

    def test_engineering_plan_is_reviewable_and_non_executing(self):
        plan = EngineeringPlanner.plan(
            "Improve queue observability",
            affected_paths=["tools/mythveil_agent.py", "../../etc/passwd", "secrets/token.json"],
        )
        self.assertEqual(plan["deployment"], "blocked_until_tests_review_and_policy_approval")
        self.assertEqual(plan["affected_paths"], ["tools/mythveil_agent.py"])
        self.assertTrue(plan["rollback_required"])

    def test_independent_reviewer_requires_distinct_provider_and_blocks_high_findings(self):
        class FakeGateway:
            def complete_any(self, prompt, **kwargs):
                self.providers = kwargs["providers"]
                return {"status": "passed", "response": json.dumps({
                    "verdict": "approve", "confidence": 0.99,
                    "findings": [{"severity": "high", "file": "engine/a.py",
                                  "line": 12, "issue": "Unsafe state mutation",
                                  "suggestion": "Add a guarded transaction."}],
                    "summary": "One blocking issue remains.",
                })}
        reviewer = IndependentCodeReviewer()
        gateway = FakeGateway()
        with self.assertRaises(ValueError):
            reviewer.review("--- a/engine/a.py\n+++ b/engine/a.py\n@@ -1 +1 @@\n-old\n+new\n", implementer_provider="gemini",
                            reviewer_provider="gemini", gateway=gateway)
        result = reviewer.review("--- a/engine/a.py\n+++ b/engine/a.py\n@@ -1 +1 @@\n-old\n+new\n", implementer_provider="gemini",
                                  reviewer_provider="groq", gateway=gateway)
        self.assertEqual(gateway.providers, ("groq",))
        self.assertEqual(result["review_gate"], "blocked")
        self.assertFalse(result["deployment_authorized"])
        self.assertTrue(result["blocking_findings"])

    def test_dependency_impact_analysis_follows_transitive_imports(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            files = {
                "engine/base.py": "VALUE = 1\n",
                "engine/middle.py": "from engine.base import VALUE\n",
                "creator/entry.py": "from engine.middle import VALUE\n",
            }
            for name, content in files.items():
                path = root / name
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_text(content, encoding="utf-8")
            result = DependencyImpactAnalyzer(root).analyze(["engine/base.py"])
            self.assertEqual(
                result["direct_and_transitive_dependents"],
                ["creator/entry.py", "engine/middle.py"],
            )
            self.assertFalse(result["code_executed"])

    def test_dependency_impact_analysis_resolves_relative_package_imports(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            files = {
                "creator/pkg/__init__.py": "",
                "creator/pkg/sibling.py": "VALUE = 1\n",
                "creator/pkg/entry.py": "from . import sibling\n",
            }
            for name, content in files.items():
                path = root / name
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_text(content, encoding="utf-8")
            result = DependencyImpactAnalyzer(root).analyze(["creator/pkg/sibling.py"])
            self.assertEqual(
                result["direct_and_transitive_dependents"],
                ["creator/pkg/entry.py"],
            )

    def test_patch_preflight_allows_only_bounded_source_diffs(self):
        diff = "--- a/engine/sample.py\n+++ b/engine/sample.py\n@@ -1 +1 @@\n-old\n+new\n"
        result = PatchPreflight.validate(diff)
        self.assertEqual(result["files"], ["engine/sample.py"])
        self.assertFalse(result["execution_performed"])
        new_file = "diff --git a/engine/new_module.py b/engine/new_module.py\nnew file mode 100644\n--- /dev/null\n+++ b/engine/new_module.py\n@@ -0,0 +1 @@\n+VALUE = 1\n"
        self.assertEqual(PatchPreflight.validate(new_file)["files"], ["engine/new_module.py"])
        with self.assertRaises(ValueError):
            PatchPreflight.validate(new_file.replace("100644", "120000"))
        with self.assertRaises(ValueError):
            PatchPreflight.validate("--- a/secrets/token.json\n+++ b/secrets/token.json\n@@ -1 +1 @@\n-x\n+y\n")
        with self.assertRaises(ValueError):
            PatchPreflight.validate("--- a/engine/sample.py\n+++ /dev/null\n@@ -1 +0,0 @@\n-old\n")

    def test_isolated_patch_workspace_applies_without_touching_live_tree(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            source = root / "engine" / "sample.py"
            source.parent.mkdir()
            source.write_text("value = 1\n", encoding="utf-8")
            diff = "--- a/engine/sample.py\n+++ b/engine/sample.py\n@@ -1 +1 @@\n-value = 1\n+value = 2\n"
            result = IsolatedPatchWorkspace(root).apply_and_check(diff)
            self.assertEqual(result["status"], "passed")
            self.assertFalse(result["live_tree_modified"])
            self.assertEqual(source.read_text(encoding="utf-8"), "value = 1\n")

    def test_engineering_orchestrator_requires_tests_then_independent_review(self):
        diff = "--- a/engine/sample.py\n+++ b/engine/sample.py\n@@ -1 +1 @@\n-old\n+new\n"
        class FakeAnalyzer:
            def analyze(self, paths):
                return {"status": "passed", "review_scope": paths,
                        "direct_and_transitive_dependents": []}
        class FakeWorkspace:
            def __init__(self, status):
                self.status = status
            def apply_and_test(self, patch, profiles):
                return {"status": self.status, "test_profiles": profiles}
        class FakeStore:
            def record_change_evidence(self, *args, **kwargs):
                self.evidence = kwargs
                return {"evidence_persisted": True}
        class FakeRollback:
            def create_plan(self, change_id, paths):
                return {"verified": True, "rollback_plan_sha256": "b" * 64}
            def verify_plan(self, change_id, digest):
                return digest == "b" * 64
        class FakeGateway:
            def __init__(self):
                self.called = False
            def complete_any(self, prompt, **kwargs):
                self.called = True
                return {"status": "passed", "response": json.dumps({
                    "verdict": "approve", "confidence": 0.98,
                    "findings": [], "summary": "No blocking issues found.",
                })}
        gateway = FakeGateway()
        orchestrator = EngineeringChangeOrchestrator(
            workspace=FakeWorkspace("passed"), analyzer=FakeAnalyzer(),
            gateway=gateway, evidence_store=FakeStore(), rollback_manager=FakeRollback(),
        )
        result = orchestrator.prepare(
            diff, change_id="change_0009", implementer_provider="gemini",
            reviewer_provider="groq", test_profiles=["jarvis"],
        )
        self.assertEqual(result["status"], "ready_for_owner_approval")
        self.assertTrue(gateway.called)
        self.assertFalse(result["deployment_authorized"])
        self.assertFalse(result["live_tree_modified"])
        self.assertTrue(result["evidence"]["evidence_persisted"])

    def test_engineering_orchestrator_stops_before_review_when_tests_fail(self):
        diff = "--- a/engine/sample.py\n+++ b/engine/sample.py\n@@ -1 +1 @@\n-old\n+new\n"
        class FakeAnalyzer:
            def analyze(self, paths):
                return {"status": "passed", "review_scope": paths}
        class FakeWorkspace:
            def apply_and_test(self, patch, profiles):
                return {"status": "blocked", "test_results": [{"passed": False}]}
        class FakeGateway:
            called = False
            def complete_any(self, prompt, **kwargs):
                self.called = True
                raise AssertionError("Review must not run after test failure.")
        class FakeStore:
            def record_change_evidence(self, *args, **kwargs):
                self.evidence = kwargs
                return {"evidence_persisted": True}
        class FakeRollback:
            def create_plan(self, change_id, paths):
                return {"verified": True, "rollback_plan_sha256": "b" * 64}
            def verify_plan(self, change_id, digest):
                return digest == "b" * 64
        gateway = FakeGateway()
        orchestrator = EngineeringChangeOrchestrator(
            workspace=FakeWorkspace(), analyzer=FakeAnalyzer(), gateway=gateway,
            evidence_store=FakeStore(), rollback_manager=FakeRollback(),
        )
        result = orchestrator.prepare(
            diff, change_id="change_0010", implementer_provider="gemini",
            reviewer_provider="groq", test_profiles=["jarvis"],
        )
        self.assertEqual(result["stage"], "isolated_tests")
        self.assertFalse(gateway.called)
        self.assertFalse(result["deployment_authorized"])

    def test_independent_reviewer_fails_closed_on_malformed_output(self):
        class FakeGateway:
            def complete_any(self, prompt, **kwargs):
                return {"status": "passed", "response": "{not-json"}
        with self.assertRaises(ValueError):
            IndependentCodeReviewer().review(
                "--- a/engine/sample.py\n+++ b/engine/sample.py\n@@ -1 +1 @@\n-old\n+new\n", implementer_provider="gemini",
                reviewer_provider="gemini", gateway=FakeGateway()
            )

    def test_rollback_manager_restores_only_after_authorized_verified_snapshot(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp) / "project"
            backup_root = Path(tmp) / "backups"
            target = root / "engine" / "sample.py"
            target.parent.mkdir(parents=True)
            target.write_text("value = 1\n", encoding="utf-8")
            manager = RollbackManager(root, backup_root)
            plan = manager.create_plan("rollback_0001", ["engine/sample.py"])
            self.assertTrue(plan["verified"])
            target.write_text("value = 2\n", encoding="utf-8")
            current_hash = hashlib.sha256(target.read_bytes()).hexdigest()
            denied = manager.restore(
                "rollback_0001", plan["rollback_plan_sha256"],
                expected_current_hashes={"engine/sample.py": current_hash},
                owner_authorized=False,
            )
            self.assertEqual(denied["status"], "blocked")
            restored = manager.restore(
                "rollback_0001", plan["rollback_plan_sha256"],
                expected_current_hashes={"engine/sample.py": current_hash},
                owner_authorized=True,
            )
            self.assertTrue(restored["rollback_verified"])
            self.assertEqual(target.read_text(encoding="utf-8"), "value = 1\n")
            target.unlink()
            recovered_missing = manager.restore(
                "rollback_0001", plan["rollback_plan_sha256"],
                expected_current_hashes={"engine/sample.py": None},
                owner_authorized=True,
            )
            self.assertTrue(recovered_missing["rollback_verified"])
            self.assertEqual(target.read_text(encoding="utf-8"), "value = 1\n")

    def test_deployment_approval_requires_valid_owner_signature_and_rollback_binding(self):
        key = b"test-only-approval-key-material-32bytes"
        gate = DeploymentApprovalGate(key)
        payload = {
            "change_id": "change_0030",
            "diff_sha256": "d" * 64,
            "approved_by": "owner",
            "issued_at": 950,
            "expires_at": 1100,
            "rollback_plan_sha256": "b" * 64,
        }
        payload["signature"] = hmac.new(
            key, gate._canonical(payload), hashlib.sha256
        ).hexdigest()
        result = gate.verify(
            payload, change_id="change_0030", diff_sha256="d" * 64,
            tests_passed=True, review_passed=True,
            rollback_plan_sha256="b" * 64, now=1000,
        )
        self.assertTrue(result["deployment_authorized"])
        self.assertIn("no deployment was performed", result["note"])
        mismatched = dict(payload)
        mismatched["rollback_plan_sha256"] = "x" * 64
        denied = gate.verify(
            mismatched, change_id="change_0030", diff_sha256="d" * 64,
            tests_passed=True, review_passed=True,
            rollback_plan_sha256="b" * 64, now=1000,
        )
        self.assertFalse(denied["deployment_authorized"])

    def test_orchestrator_binds_owner_approval_to_verified_change(self):
        key = b"another-test-only-approval-key-material"
        gate = DeploymentApprovalGate(key)
        class FakeRollback:
            def verify_plan(self, change_id, digest):
                return digest == "b" * 64
        orchestrator = EngineeringChangeOrchestrator(
            deployment_gate=gate, rollback_manager=FakeRollback()
        )
        prepared = {
            "status": "ready_for_owner_approval",
            "deployment_authorized": False,
            "change_id": "change_0040",
            "patch_preflight": {"diff_sha256": "a" * 64},
            "rollback_plan": {"verified": True, "rollback_plan_sha256": "b" * 64},
            "tests": {"status": "passed"},
            "review": {"review_gate": "approved"},
            "evidence": {"evidence_persisted": True},
        }
        now = time.time()
        approval = {
            "change_id": "change_0040", "diff_sha256": "a" * 64,
            "approved_by": "owner", "issued_at": now - 10, "expires_at": now + 600,
            "rollback_plan_sha256": "b" * 64,
        }
        approval["signature"] = hmac.new(
            key, gate._canonical(approval), hashlib.sha256
        ).hexdigest()
        result = orchestrator.authorize_staging(
            prepared, approval, rollback_plan_sha256="b" * 64,
        )
        self.assertEqual(result["status"], "approved_for_staging")
        self.assertTrue(result["deployment_authorized"])
        self.assertIn("no live deployment was performed", result["note"])

    def test_failed_runtime_postconditions_are_explained_in_jarvis_handoff(self):
        class FakeStore:
            def record_change_outcome(self, *args, **kwargs):
                return {"verified": False, "eligible_for_training": False}
        class FakeGate:
            def verify(self, approval, **kwargs):
                return {"deployment_authorized": False}
        prepared = {
            "status": "ready_for_owner_approval",
            "change_id": "change_0070",
            "patch_preflight": {"diff_sha256": "a" * 64},
            "tests": {"status": "passed"},
            "review": {"review_gate": "approved"},
            "evidence": {"evidence_persisted": True},
        }
        runtime = {
            "status": "failed",
            "postconditions_passed": False,
            "evidence": {
                "file_results": {"engine/sample.py": {"passed": False, "reason": "hash_mismatch"}},
                "test_results": [{"profile": "workflow", "passed": False, "exit_code": 1}],
                "service_results": {},
                "agent_heartbeat": {"passed": True},
            },
        }
        orchestrator = EngineeringChangeOrchestrator(
            evidence_store=FakeStore(), deployment_gate=FakeGate(),
        )
        with patch("multibot.jarvis_operations.record_event") as record:
            result = orchestrator.record_runtime_outcome(
                prepared, runtime, features={}, jarvis_path=":memory:"
            )
        self.assertFalse(result["verified"])
        self.assertEqual(record.call_count, 1)
        diagnostic = record.call_args.args[5]
        self.assertIn("file:engine/sample.py:hash_mismatch", diagnostic["message"])
        self.assertIn("test:workflow:exit_1", diagnostic["message"])

    def test_failed_runtime_postconditions_are_explained_in_jarvis_handoff(self):
        class FakeStore:
            def record_change_outcome(self, *args, **kwargs):
                return {"verified": False, "eligible_for_training": False}
        class FakeGate:
            def verify(self, approval, **kwargs):
                return {"deployment_authorized": False}
        prepared = {
            "status": "ready_for_owner_approval",
            "change_id": "change_0070",
            "patch_preflight": {"diff_sha256": "a" * 64},
            "tests": {"status": "passed"},
            "review": {"review_gate": "approved"},
            "evidence": {"evidence_persisted": True},
        }
        runtime = {
            "status": "failed",
            "postconditions_passed": False,
            "evidence": {
                "file_results": {"engine/sample.py": {"passed": False, "reason": "hash_mismatch"}},
                "test_results": [{"profile": "workflow", "passed": False, "exit_code": 1}],
                "service_results": {},
                "agent_heartbeat": {"passed": True},
            },
        }
        orchestrator = EngineeringChangeOrchestrator(
            evidence_store=FakeStore(), deployment_gate=FakeGate(),
        )
        with patch("multibot.jarvis_operations.record_event") as record:
            result = orchestrator.record_runtime_outcome(
                prepared, runtime, features={}, jarvis_path=":memory:"
            )
        self.assertFalse(result["verified"])
        self.assertEqual(record.call_count, 1)
        diagnostic = record.call_args.args[5]
        self.assertIn("file:engine/sample.py:hash_mismatch", diagnostic["message"])
        self.assertIn("test:workflow:exit_1", diagnostic["message"])

    def test_runtime_postcondition_verifier_checks_hashes_and_allowlisted_tests(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            source = root / "engine" / "sample.py"
            source.parent.mkdir(parents=True)
            source.write_text("value = 2\n", encoding="utf-8")
            test_script = root / "tools" / "workflow_routing_contract_tests.py"
            test_script.parent.mkdir(parents=True)
            test_script.write_text("raise SystemExit(0)\n", encoding="utf-8")
            digest = hashlib.sha256(source.read_bytes()).hexdigest()
            verifier = RuntimePostconditionVerifier(root)
            result = verifier.verify(
                {"engine/sample.py": digest}, test_profiles=["workflow"],
                check_services=False, require_agent_heartbeat=False,
            )
            self.assertEqual(result["status"], "passed")
            self.assertTrue(result["postconditions_passed"])
            self.assertEqual(len(result["postcondition_evidence_sha256"]), 64)
            source.write_text("value = 3\n", encoding="utf-8")
            mismatch = verifier.verify(
                {"engine/sample.py": digest}, test_profiles=["workflow"],
                check_services=False, require_agent_heartbeat=False,
            )
            self.assertEqual(mismatch["status"], "failed")

    def test_runtime_postcondition_result_flows_into_verified_learning(self):
        class FakeStore:
            def record_change_outcome(self, *args, **kwargs):
                self.args = args
                self.kwargs = kwargs
                return {"verified": kwargs["postconditions_passed"],
                        "eligible_for_training": kwargs["postconditions_passed"]}
        class FakeGate:
            def verify(self, approval, **kwargs):
                return {"deployment_authorized": True, "approval_sha256": "c" * 64}
        store = FakeStore()
        orchestrator = EngineeringChangeOrchestrator(
            evidence_store=store, deployment_gate=FakeGate(),
        )
        prepared = {
            "status": "ready_for_owner_approval", "change_id": "change_0060",
            "patch_preflight": {"diff_sha256": "a" * 64},
            "tests": {"status": "passed"},
            "review": {"review_gate": "approved"},
            "evidence": {"evidence_persisted": True},
        }
        runtime = {
            "status": "passed", "postconditions_passed": True,
            "postcondition_evidence_sha256": "b" * 64,
        }
        result = orchestrator.record_runtime_outcome(
            prepared, runtime, features={"error_rate": 0.0},
            regression_key="jarvis_release_health", approval={"signed": "owner-token"},
        )
        self.assertTrue(result["eligible_for_training"])
        self.assertTrue(store.kwargs["postconditions_passed"])
        self.assertEqual(store.kwargs["postcondition_evidence_sha256"], "b" * 64)

    def test_runtime_failure_is_handed_to_jarvis_and_verified_recovery_closes_it(self):
        from multibot import jarvis_operations as jarvis
        class FakeStore:
            def record_change_outcome(self, *args, **kwargs):
                verified = kwargs["postconditions_passed"]
                return {"verified": verified, "eligible_for_training": verified}
        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "jarvis.sqlite3"
            orchestrator = EngineeringChangeOrchestrator(evidence_store=FakeStore())
            prepared = {
                "status": "ready_for_owner_approval", "change_id": "change_jarvis_01",
                "patch_preflight": {"diff_sha256": "a" * 64},
                "tests": {"status": "passed"},
                "review": {"review_gate": "approved"},
                "evidence": {"evidence_persisted": True},
                "rollback_plan": {"rollback_plan_sha256": "b" * 64},
            }
            failed = orchestrator.record_runtime_outcome(
                prepared, {"postconditions_passed": False},
                features={"error_rate": 1.0}, jarvis_path=db_path,
            )
            self.assertEqual(failed["jarvis_handoff"]["status"], "recorded")
            event_id = failed["jarvis_handoff"]["event_id"]
            with jarvis.connect(db_path) as db:
                row = db.execute(
                    "SELECT status,phase,source_incident_id FROM jarvis_events WHERE event_id=?",
                    (event_id,),
                ).fetchone()
                diagnostic_row = db.execute(
                    "SELECT diagnostic_json FROM jarvis_events WHERE event_id=?",
                    (event_id,),
                ).fetchone()
            self.assertEqual(row["status"], "investigating")
            self.assertEqual(row["phase"], "engineering_runtime")
            self.assertEqual(row["source_incident_id"], "jarvis-change:change_jarvis_01")
            diagnostic = json.loads(diagnostic_row[0])
            self.assertIn("runtime_result_missing_structured_evidence;keys=postconditions_passed",
                          diagnostic["message"])
            recovered = orchestrator.record_runtime_outcome(
                prepared,
                {"postconditions_passed": True, "postcondition_evidence_sha256": "c" * 64},
                features={"error_rate": 0.0}, jarvis_path=db_path,
            )
            self.assertTrue(recovered["verified"])
            self.assertEqual(recovered["jarvis_handoff"],
                             {"status": "verified_recovery", "resolved": 1})
            with jarvis.connect(db_path) as db:
                row = db.execute(
                    "SELECT status,resolution FROM jarvis_events WHERE event_id=?",
                    (event_id,),
                ).fetchone()
            self.assertEqual(row["status"], "resolved")
            self.assertIn("passed its runtime postcondition", row["resolution"])

    def test_failed_runtime_postconditions_trigger_only_signed_rollback(self):
        class FakeStore:
            def record_change_outcome(self, *args, **kwargs):
                self.kwargs = kwargs
                return {"verified": False, "eligible_for_training": False}
        class FakeGate:
            def verify(self, approval, **kwargs):
                return {"deployment_authorized": True}
        class FakeRollback:
            def restore(self, change_id, plan_digest, **kwargs):
                self.kwargs = kwargs
                return {"status": "passed", "rollback_verified": True}
        store, rollback = FakeStore(), FakeRollback()
        orchestrator = EngineeringChangeOrchestrator(
            evidence_store=store, deployment_gate=FakeGate(),
            rollback_manager=rollback,
        )
        prepared = {
            "status": "ready_for_owner_approval", "change_id": "change_0070",
            "patch_preflight": {"diff_sha256": "a" * 64},
            "rollback_plan": {"rollback_plan_sha256": "b" * 64, "verified": True},
            "tests": {"status": "passed"},
            "review": {"review_gate": "approved"},
            "evidence": {"evidence_persisted": True},
        }
        runtime = {
            "postconditions_passed": False,
            "current_file_hashes": {"engine/sample.py": None},
        }
        result = orchestrator.record_runtime_outcome(
            prepared, runtime, features={"error_rate": 1.0},
            approval={"signed": "owner-token"},
        )
        self.assertTrue(result["rollback"]["rollback_verified"])
        self.assertTrue(rollback.kwargs["owner_authorized"])
        self.assertFalse(store.kwargs["postconditions_passed"])
        self.assertFalse(result["eligible_for_training"])

    def test_orchestrator_stages_approved_release_without_activating_production(self):
        diff = "--- a/engine/sample.py\n+++ b/engine/sample.py\n@@ -1 +1 @@\n-old\n+new\n"
        digest = hashlib.sha256(diff.encode("utf-8")).hexdigest()
        class FakeGate:
            def verify(self, approval, **kwargs):
                return {
                    "status": "passed", "deployment_authorized": True,
                    "approval_sha256": "c" * 64,
                    "scope": {"rollback_plan_sha256": "b" * 64},
                }
        class FakeRollback:
            def verify_plan(self, change_id, plan_sha256):
                return plan_sha256 == "b" * 64
        prepared = {
            "status": "ready_for_owner_approval", "deployment_authorized": False,
            "change_id": "change_0050",
            "patch_preflight": {"diff_sha256": digest},
            "rollback_plan": {"verified": True, "rollback_plan_sha256": "b" * 64},
            "tests": {"status": "passed", "test_results": [{"profile": "jarvis"}]},
            "review": {"review_gate": "approved", "reviewer_provider": "groq",
                       "verdict": "approve", "confidence": 0.98},
            "dependency_impact": {"review_scope": ["engine/sample.py"]},
            "evidence": {"evidence_persisted": True},
        }
        with tempfile.TemporaryDirectory() as tmp:
            orchestrator = EngineeringChangeOrchestrator(
                deployment_gate=FakeGate(), rollback_manager=FakeRollback(),
                staging_adapter=StagedReleaseAdapter(Path(tmp) / "staging"),
            )
            result = orchestrator.stage_release(
                prepared, diff, {}, rollback_plan_sha256="b" * 64,
            )
            self.assertEqual(result["status"], "staged")
            self.assertFalse(result["production_activated"])
            self.assertTrue((Path(result["artifact_directory"]) / "change.diff").is_file())
            verified = orchestrator.staging_adapter.verify_stage(
                "change_0050", result["manifest_sha256"],
            )
            self.assertEqual(verified["status"], "passed")
            (Path(result["artifact_directory"]) / "change.diff").write_text("tampered", encoding="utf-8")
            tampered = orchestrator.staging_adapter.verify_stage(
                "change_0050", result["manifest_sha256"],
            )
            self.assertEqual(tampered["status"], "blocked")

    def test_deployment_approval_fails_closed_without_key_or_verification(self):
        gate = DeploymentApprovalGate()
        result = gate.verify(
            {}, change_id="change_0031", diff_sha256="d" * 64,
            tests_passed=True, review_passed=True,
            rollback_plan_sha256="b" * 64, now=1000,
        )
        self.assertFalse(result["deployment_authorized"])
        denied = DeploymentApprovalGate(b"k" * 32).verify(
            {}, change_id="change_0031", diff_sha256="d" * 64,
            tests_passed=False, review_passed=True,
            rollback_plan_sha256="b" * 64, now=1000,
        )
        self.assertFalse(denied["deployment_authorized"])

    def test_jarvis_context_manager_closes_sqlite_connection(self):
        from multibot import jarvis_operations as jarvis
        with tempfile.TemporaryDirectory() as tmp:
            connection = jarvis.connect(Path(tmp) / "close.sqlite3")
            with connection as db:
                jarvis.ensure_schema(db)
                db.execute("SELECT 1")
            with self.assertRaises(sqlite3.ProgrammingError):
                connection.execute("SELECT 1")

    def test_jarvis_runtime_metrics_feed_read_only_ml_observation(self):
        from multibot import jarvis_operations as jarvis
        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "jarvis.sqlite3"
            with jarvis.connect(db_path) as db:
                jarvis.ensure_schema(db)
                now = time.time()
                db.execute("""
                  INSERT INTO jarvis_events
                  (event_id,component,phase,severity,status,summary,diagnostic_json,
                   fingerprint,created_at,updated_at)
                  VALUES(?,?,?,?,?,?,?,?,?,?)
                """, ("event_ml_0001", "creator/bot.py", "process_health", "high",
                      "investigating", "test event", "{}", "fingerprint_ml", now, now))
                db.execute("""
                  INSERT INTO jarvis_ai_consultations
                  (event_id,provider,status,attempted_at,attempts)
                  VALUES(?,?,?,?,?)
                """, ("event_ml_0001", "gemini", "failed", now, 1))
            result = JarvisCore().observe_jarvis_health(path=db_path)
            self.assertEqual(result["status"], "observed")
            self.assertEqual(result["unresolved_events"], 1)
            self.assertEqual(result["provider_failures"], 1)
            self.assertEqual(result["authority"], "read_only")
            self.assertFalse(result["automatic_remediation"])
            self.assertEqual(result["features"]["error_rate"], 1.0)
            self.assertFalse(result["lifecycle"]["scheduled_rotation_active"])
            self.assertEqual(result["lifecycle"]["process_recovery_owner"], "jarvis_runtime")

    def test_jarvis_acknowledges_planned_four_hour_rotation_window(self):
        from multibot import jarvis_operations as jarvis
        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "jarvis.sqlite3"
            with jarvis.connect(db_path) as db:
                jarvis.ensure_schema(db)
                db.execute(
                    "INSERT INTO jarvis_meta(key,value) VALUES(?,?)",
                    ("supervisor_rotation_until", str(time.time() + 90)),
                )
            result = JarvisCore().observe_jarvis_health(path=db_path)
            self.assertTrue(result["lifecycle"]["scheduled_rotation_active"])
            self.assertGreater(result["lifecycle"]["rotation_grace_seconds_remaining"], 0)
            self.assertNotIn("restart_rate", result["features"])
            self.assertEqual(result["lifecycle"]["zero_process_count_during_rotation"],
                             "expected_transition")

    def test_jarvis_closes_stale_supervisor_alert_after_verified_recovery(self):
        from multibot import jarvis_operations as jarvis
        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "jarvis.sqlite3"
            event_id, created = jarvis.record_event(
                None, "multibot/supervisor.py", "process_health",
                "runtime_process_missing", "Supervisor process count is 0.",
                {"category": "runtime_process", "component": "supervisor"},
                db_path,
            )
            self.assertTrue(created)
            self.assertEqual(jarvis._resolve_stale_supervisor_process_events(db_path), 1)
            with jarvis.connect(db_path) as db:
                row = db.execute(
                    "SELECT status,resolution FROM jarvis_events WHERE event_id=?",
                    (event_id,),
                ).fetchone()
            self.assertEqual(row["status"], "resolved")
            self.assertIn("independently verified healthy", row["resolution"])

    def test_jarvis_suppresses_only_zero_supervisor_count_during_rotation(self):
        from multibot import jarvis_operations as jarvis
        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "jarvis.sqlite3"
            with jarvis.connect(db_path) as db:
                jarvis.ensure_schema(db)
                db.execute(
                    "INSERT INTO jarvis_meta(key,value) VALUES(?,?)",
                    ("supervisor_rotation_until", str(time.time() + 30)),
                )
            self.assertTrue(jarvis._supervisor_rotation_grace_active(db_path))
            self.assertFalse(jarvis._supervisor_rotation_grace_active(db_path, now=time.time() + 60))

    def test_jarvis_creator_restart_grace_accepts_four_hour_rotation(self):
        from multibot import jarvis_operations as jarvis
        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "jarvis.sqlite3"
            with jarvis.connect(db_path) as db:
                jarvis.ensure_schema(db)
                db.execute("""
                  CREATE TABLE bot_runtime(
                    bot_key TEXT PRIMARY KEY, enabled INTEGER NOT NULL DEFAULT 1,
                    last_exit REAL, last_error TEXT
                  )
                """)
                db.execute(
                    "INSERT OR REPLACE INTO bot_runtime(bot_key,enabled,last_exit,last_error) "
                    "VALUES(?,1,?,?)",
                    ("creator:creator_2", time.time(), "Four-hour graceful service rotation."),
                )
            self.assertTrue(jarvis._supervisor_restart_grace_active(
                "creator_2", db_path,
            ))
            self.assertTrue(jarvis._supervisor_restart_grace_active(
                "creator_2", db_path, now=time.time() + 60,
            ))
            self.assertFalse(jarvis._supervisor_restart_grace_active(
                "creator_2", db_path, now=time.time() + 180,
            ))

    def test_scheduled_diagnostics_collect_ml_observation_before_consulting(self):
        from multibot import jarvis as jarvis_module

        calls = []

        class ImmediateThread:
            def __init__(self, *, target, name, daemon):
                self.target = target
                self.name = name
                self.daemon = daemon

            def start(self):
                self.target()

            def is_alive(self):
                return False

        core = JarvisCore()
        previous_thread = jarvis_module._DIAGNOSTIC_THREAD
        try:
            jarvis_module._DIAGNOSTIC_THREAD = None
            with patch.object(jarvis_module.threading, "Thread", ImmediateThread):
                with patch.object(core, "observe_jarvis_health",
                                  side_effect=lambda: calls.append("observe")):
                    with patch.object(core, "consult_pending_events",
                                      side_effect=lambda **kwargs: calls.append("consult")):
                        self.assertTrue(core.schedule_diagnostics())
            self.assertEqual(calls, ["observe", "consult"])
        finally:
            jarvis_module._DIAGNOSTIC_THREAD = previous_thread

    def test_jarvis_diagnostic_database_connection_is_closed(self):
        from multibot import jarvis_operations as jarvis
        original_connect = jarvis.connect
        opened = []

        def tracked_connect(path=None):
            connection = original_connect(path)
            opened.append(connection)
            return connection

        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "jarvis.sqlite3"
            with patch.object(jarvis, "connect", side_effect=tracked_connect):
                result = JarvisCore().consult_pending_events(limit=1, path=db_path)
            self.assertEqual(result, [])
            self.assertEqual(len(opened), 1)
            with self.assertRaises(sqlite3.ProgrammingError):
                opened[0].execute("SELECT 1")

    def test_status_never_overstates_autonomous_engineering_readiness(self):
        status = JarvisCore().status()
        readiness = status["capability_readiness"]
        self.assertEqual(readiness["cloud_access_and_failover"]["status"], "implemented")
        self.assertEqual(readiness["autonomous_engineering"]["status"], "incomplete")
        self.assertEqual(readiness["independent_code_review"]["status"], "implemented")
        self.assertEqual(readiness["verified_learning_loop"]["status"], "partial")
        self.assertEqual(readiness["controlled_deployment"]["status"], "partial")
        self.assertIn("live_patch_activation_after_owner_approval",
                      readiness["autonomous_engineering"]["missing"])
        self.assertEqual(readiness["independent_code_review"]["missing"], [])
        self.assertIn("live_deployment_postcondition_event_integration",
                      readiness["verified_learning_loop"]["missing"])
        self.assertIn("controlled_live_activation",
                      readiness["controlled_deployment"]["missing"])

    def test_jarvis_script_failure_enters_jarvis_engineering_review(self):
        from multibot import jarvis_operations as jarvis
        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "jarvis.sqlite3"
            event_id, created = jarvis.record_event(
                "creator_test", "engine/intelligence.py", "story_generation",
                "script_generation_failure", "Cloud script writers returned invalid scene schema.",
                {"phase": "story_generation"}, db_path,
            )
            self.assertTrue(created)
            result = JarvisCore().plan_engineering_review(event_id, path=db_path)
            self.assertEqual(result["status"], "planned")
            self.assertFalse(result["deployment_authorized"])
            self.assertIn("engine/intelligence.py",
                          result["engineering_plan"]["affected_paths"])


    def test_jarvis_startup_invokes_guarded_legacy_service_retirement(self):
        source = (ROOT / "multibot" / "jarvis_service.py").read_text(encoding="utf-8")
        legacy = (ROOT / "multibot" / "jarvis_legacy_services.py").read_text(encoding="utf-8")
        self.assertIn("retire_legacy_gateway_services", source)
        self.assertIn("JARVIS_STARTUP_RETIREMENT", source)
        self.assertIn('os.environ["MYTHVEIL_OMNIROUTE_ENABLED"] = "0"', legacy)
        self.assertIn('os.environ["MYTHVEIL_HEADROOM_ENABLED"] = "0"', legacy)
        self.assertIn('("mythveil-omniroute", ("omniroute", "/integrations/omniroute/"), 20128, False, "omniroute")', legacy)
        self.assertIn("for name, expected, port, allow_missing_run, process_marker in operations:", legacy)
        self.assertIn("if expected and not all(token in source for token in expected):", legacy)
        self.assertIn("except Exception as exc:", legacy)
        self.assertIn("raw.split(bytes([0]))", legacy)


    def test_jarvis_self_updater_detects_changed_runtime_source_and_requests_one_safe_restart(self):
        import threading
        from multibot.jarvis_github_bridge import JarvisGitHubBridge

        class FakeAgent:
            EXACT_FILES = set()
            _AGENT_DRAINING = threading.Event()
            _AGENT_RELOAD_PENDING = threading.Event()

            @staticmethod
            def cycle():
                return None

        requested = []
        with tempfile.TemporaryDirectory() as tmp:
            bridge = JarvisGitHubBridge(
                agent=FakeAgent(), request_restart=lambda: requested.append("restart"),
                state_path=Path(tmp) / "self-update.json",
            )
            bridge._source_fingerprints = ("old",)
            with patch.object(bridge, "_fingerprints", return_value=("new",)):
                with patch.object(bridge, "_validate_synced_sources"):
                    asyncio.run(bridge._cycle_once())
            self.assertEqual(requested, ["restart"])
            raw_state = bridge.state_path.read_bytes()
            self.assertTrue(raw_state.endswith(b"\n"))
            self.assertFalse(raw_state.endswith(bytes((92, 110))))
            state = json.loads(raw_state.decode("utf-8"))
            self.assertEqual(state["status"], "restart_pending")
            self.assertEqual(state["candidate_fingerprint"], bridge._fingerprint_id(("new",)))
            bridge._request_safe_restart(bridge._fingerprint_id(("new",)))
            self.assertEqual(requested, ["restart"])

    def test_jarvis_self_update_is_confirmed_only_after_new_process_boots_healthy(self):
        from multibot.jarvis_github_bridge import JarvisGitHubBridge
        with tempfile.TemporaryDirectory() as tmp:
            state_path = Path(tmp) / "self-update.json"
            bridge = JarvisGitHubBridge(
                agent=object(), state_path=state_path,
            )
            candidate = bridge._fingerprint_id(("candidate",))
            bridge._boot_fingerprint = bridge._fingerprint_id(("previous",))
            bridge._request_safe_restart(candidate)
            raw_state = state_path.read_bytes()
            self.assertTrue(raw_state.endswith(b"\n"))
            self.assertFalse(raw_state.endswith(bytes((92, 110))))
            state = json.loads(raw_state.decode("utf-8"))
            self.assertEqual(state["status"], "restart_pending")
            bridge._verify_boot_candidate(candidate)
            state = json.loads(state_path.read_text(encoding="utf-8"))
            self.assertEqual(state["status"], "booting")
            self.assertTrue(state["boot_matches_candidate"])
            bridge.mark_healthy()
            state = json.loads(state_path.read_text(encoding="utf-8"))
            self.assertEqual(state["status"], "healthy")
            self.assertEqual(state["last_good_fingerprint"], candidate)
            self.assertNotIn("candidate_fingerprint", state)

    def test_jarvis_self_update_restores_verified_last_good_snapshot_after_failed_boot(self):
        from multibot.jarvis_github_bridge import JarvisGitHubBridge
        relative = "multibot/.jarvis-self-update-recovery-test.py"
        target = ROOT / relative
        target.parent.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory() as tmp:
            bridge = JarvisGitHubBridge(agent=object(), state_path=Path(tmp) / "self-update.json")
            with patch.object(bridge, "_snapshot_files", return_value=(relative,)):
                target.write_text("VALUE = 'known-good'\n", encoding="utf-8")
                fingerprint = "a" * 64
                snapshot_id = bridge._create_last_good_snapshot(fingerprint)
                target.write_text("VALUE = 'broken-candidate'\n", encoding="utf-8")
                bridge._write_update_state({
                    "schema_version": 1, "status": "booting",
                    "last_good_fingerprint": fingerprint,
                    "last_good_snapshot": snapshot_id,
                })
                restored = bridge._verify_boot_candidate("b" * 64)
                self.assertTrue(restored)
                self.assertEqual(target.read_text(encoding="utf-8"), "VALUE = 'known-good'\n")
                state = bridge._read_update_state()
                self.assertEqual(state["status"], "rollback_restored")
                self.assertEqual(state["rollback_fingerprint"], fingerprint)
        target.unlink(missing_ok=True)

    def test_jarvis_self_update_refuses_corrupt_last_good_snapshot(self):
        from multibot.jarvis_github_bridge import JarvisGitHubBridge
        relative = "multibot/.jarvis-self-update-corrupt-test.py"
        target = ROOT / relative
        target.parent.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory() as tmp:
            bridge = JarvisGitHubBridge(agent=object(), state_path=Path(tmp) / "self-update.json")
            with patch.object(bridge, "_snapshot_files", return_value=(relative,)):
                target.write_text("VALUE = 'current'\n", encoding="utf-8")
                snapshot_id = bridge._create_last_good_snapshot("c" * 64)
                snapshot_source = bridge.snapshot_root / snapshot_id / relative
                snapshot_source.write_text("VALUE = 'tampered'\n", encoding="utf-8")
                with self.assertRaisesRegex(RuntimeError, "hash verification failed"):
                    bridge._restore_last_good_snapshot({
                        "last_good_snapshot": snapshot_id,
                        "last_good_fingerprint": "c" * 64,
                    })
                self.assertEqual(target.read_text(encoding="utf-8"), "VALUE = 'current'\n")
        target.unlink(missing_ok=True)

    def test_jarvis_recovery_bootstrap_is_installed_once_outside_the_repository(self):
        import os
        from multibot.jarvis_github_bridge import JarvisGitHubBridge
        with tempfile.TemporaryDirectory() as tmp:
            service_dir = Path(tmp) / "var" / "service" / "mythveil-jarvis"
            service_dir.mkdir(parents=True)
            run_file = service_dir / "run"
            run_file.write_text("#!/bin/sh\n# old runit wrapper\n", encoding="utf-8")
            bridge = JarvisGitHubBridge(agent=object(), state_path=Path(tmp) / "cache" / "self-update.json")
            with patch.dict(os.environ, {"PREFIX": tmp}):
                self.assertTrue(bridge._install_recovery_bootstrap())
                installed = run_file.read_text(encoding="utf-8")
                self.assertIn("MYTHVEIL_JARVIS_RECOVERY_BOOTSTRAP_V1", installed)
                run_file.write_text(installed + "# preserve installed recovery wrapper\n", encoding="utf-8")
                self.assertFalse(bridge._install_recovery_bootstrap())
                self.assertTrue(run_file.read_text(encoding="utf-8").endswith("# preserve installed recovery wrapper\n"))

    def test_jarvis_service_confirms_self_update_after_all_services_and_workers_start(self):
        source = (ROOT / "multibot" / "jarvis_runtime.py").read_text(encoding="utf-8")
        resume = source.index("self.runtime.workers.resume_pending()")
        confirm = source.index("confirm = getattr(service, \"mark_healthy\", None)")
        self.assertGreater(confirm, resume)
        self.assertIn("for service in self.background_services:", source[resume:confirm])

    def test_provider_process_scan_fails_closed_when_proc_is_unreadable(self):
        from multibot import jarvis_legacy_services
        original_iterdir = Path.iterdir
        def unreadable_proc(path):
            if path == Path("/proc"):
                raise PermissionError("procfs unavailable")
            return original_iterdir(path)
        with patch.object(Path, "iterdir", unreadable_proc):
            with self.assertRaises(PermissionError):
                jarvis_legacy_services._matching_provider_processes("omniroute")

    def test_legacy_provider_retirement_inspection_requires_all_artifacts_absent(self):
        import os
        from multibot import jarvis_legacy_services
        with tempfile.TemporaryDirectory() as tmp:
            home = Path(tmp) / "home"
            prefix = Path(tmp) / "prefix"
            home.mkdir()
            (prefix / "var" / "service").mkdir(parents=True)
            with patch.object(Path, "home", return_value=home), \
                 patch.dict(os.environ, {"PREFIX": str(prefix)}), \
                 patch.object(jarvis_legacy_services, "_matching_provider_processes", return_value={}), \
                 patch.object(jarvis_legacy_services, "_matching_provider_listener_processes", return_value={}), \
                 patch.object(jarvis_legacy_services, "_port_open", return_value=False):
                results = jarvis_legacy_services.inspect_legacy_gateway_state()
        self.assertEqual([item["status"] for item in results], ["retired", "retired"])

    def test_legacy_provider_retirement_inspection_defers_when_process_remains(self):
        import os
        from multibot import jarvis_legacy_services
        with tempfile.TemporaryDirectory() as tmp:
            home = Path(tmp) / "home"
            prefix = Path(tmp) / "prefix"
            home.mkdir()
            (prefix / "var" / "service").mkdir(parents=True)
            with patch.object(Path, "home", return_value=home), \
                 patch.dict(os.environ, {"PREFIX": str(prefix)}), \
                 patch.object(jarvis_legacy_services, "_matching_provider_processes", side_effect=[
                     {}, {201: "node /integrations/omniroute/cli.js serve"}
                 ]), \
                 patch.object(jarvis_legacy_services, "_matching_provider_listener_processes", return_value={}), \
                 patch.object(jarvis_legacy_services, "_port_open", return_value=False):
                results = jarvis_legacy_services.inspect_legacy_gateway_state()
        self.assertEqual(results[0]["status"], "retired")
        self.assertEqual(results[1]["status"], "deferred")
        self.assertEqual(results[1]["process_pids"], [201])

    def test_device_sync_retired_source_allowlist_covers_provider_artifacts(self):
        source = (ROOT / "tools" / "mythveil_agent.py").read_text(encoding="utf-8")
        tree = ast.parse(source)
        retired = next(
            ast.literal_eval(node.value)
            for node in tree.body
            if isinstance(node, ast.Assign)
            and any(isinstance(target, ast.Name) and target.id == "RETIRED_SOURCE_FILES"
                    for target in node.targets)
        )
        expected = {
            "engine/headroom_adapter.py",
            "tools/headroom_adapter_tests.py",
            "tools/headroom_runtime_check.py",
            "tools/headroom_service_install.py",
            "tools/omniroute_integration_tests.py",
            "tools/omniroute_provider_transfer.py",
        }
        self.assertTrue(expected.issubset(retired))

    def test_provider_retirement_matches_only_processes_owning_dedicated_listener(self):
        from multibot import jarvis_legacy_services
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            unrelated = root / "111"
            listener = root / "222"
            unrelated.mkdir()
            listener.mkdir()
            (unrelated / "cmdline").write_bytes(
                b"/usr/bin/node\x00/home/user/integrations/omniroute/bin/cli.js\x00serve\x00"
            )
            (listener / "cmdline").write_bytes(
                b"/usr/bin/node\x00/home/user/integrations/omniroute/bin/cli.js\x00serve\x00"
            )
            original_iterdir = Path.iterdir
            def fake_iterdir(path):
                if path == Path("/proc"):
                    return iter((unrelated, listener))
                return original_iterdir(path)
            with patch.object(jarvis_legacy_services, "_listener_pids", return_value={222}), \
                 patch.object(Path, "iterdir", fake_iterdir):
                matches = jarvis_legacy_services._matching_provider_listener_processes(
                    20128, "omniroute"
                )
        self.assertEqual(set(matches), {222})

    def test_non_listener_provider_process_defers_retirement_without_signaling(self):
        from multibot import jarvis_legacy_services
        with patch.object(
            jarvis_legacy_services, "_matching_provider_processes",
            return_value={111: "node /integrations/omniroute/cli.js serve"},
        ), patch.object(
            jarvis_legacy_services, "_matching_provider_listener_processes",
            return_value={},
        ), patch.object(
            jarvis_legacy_services, "_port_open", return_value=False,
        ), patch.object(
            jarvis_legacy_services.time, "monotonic", side_effect=[0, 6, 6, 15],
        ), patch.object(jarvis_legacy_services.os, "kill") as kill:
            result = jarvis_legacy_services._stop_orphan_listener(20128, "omniroute")
        self.assertFalse(result)
        kill.assert_not_called()

    def test_provider_retirement_preserves_symlink_service_directory(self):
        import os
        from multibot import jarvis_legacy_services
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            prefix = root / "prefix"
            services = prefix / "var" / "service"
            services.mkdir(parents=True)
            target = root / "outside"
            target.mkdir()
            (target / "run").write_text("#!/bin/sh\n# omniroute /integrations/omniroute/\n")
            (services / "mythveil-omniroute").symlink_to(target, target_is_directory=True)
            with patch.dict(os.environ, {"PREFIX": str(prefix)}):
                result = jarvis_legacy_services._retire_service(
                    "mythveil-omniroute",
                    ("omniroute", "/integrations/omniroute/"),
                    20128,
                    False,
                    "omniroute",
                )
            self.assertIn("service directory is not a regular directory", result)
            self.assertTrue(target.exists())

    def test_legacy_process_cmdline_parser_splits_actual_null_delimiters(self):
        from multibot import jarvis_legacy_services
        with tempfile.TemporaryDirectory() as tmp:
            proc = Path(tmp) / "123"
            proc.mkdir()
            (proc / "cmdline").write_bytes(
                b"/data/data/com.termux/files/usr/bin/node\x00"
                b"/home/user/integrations/omniroute/bin/cli.js\x00"
                b"serve\x00"
            )
            parsed = jarvis_legacy_services._read_process_cmdline(proc)
        self.assertEqual(parsed, [
            "/data/data/com.termux/files/usr/bin/node",
            "/home/user/integrations/omniroute/bin/cli.js",
            "serve",
        ])

if __name__ == "__main__":
    unittest.main(verbosity=2)

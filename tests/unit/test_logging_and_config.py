from __future__ import annotations

import json
import logging

from app.config import Settings, get_settings
from app.logging_conf import JsonFormatter, configure_logging, order_id_var, request_id_var


def make_record(message: str = "hello", **extra) -> logging.LogRecord:
    record = logging.LogRecord(
        name="test.logger",
        level=logging.INFO,
        pathname=__file__,
        lineno=1,
        msg=message,
        args=(),
        exc_info=None,
    )
    record.__dict__.update(extra)
    return record


class TestJsonFormatter:
    def setup_method(self):
        self.formatter = JsonFormatter("svc", "inst-1")

    def test_emits_valid_json_with_core_fields(self):
        payload = json.loads(self.formatter.format(make_record()))
        assert payload["message"] == "hello"
        assert payload["level"] == "INFO"
        assert payload["service"] == "svc"
        assert payload["instance"] == "inst-1"
        assert payload["logger"] == "test.logger"
        assert payload["ts"].endswith("Z")

    def test_extra_fields_are_promoted_to_top_level_keys(self):
        payload = json.loads(self.formatter.format(make_record(duration_ms=12.5, status=202)))
        assert payload["duration_ms"] == 12.5
        assert payload["status"] == 202

    def test_context_ids_are_attached_when_set(self):
        request_token = request_id_var.set("req-abc")
        order_token = order_id_var.set("ord-xyz")
        try:
            payload = json.loads(self.formatter.format(make_record()))
            assert payload["request_id"] == "req-abc"
            assert payload["order_id"] == "ord-xyz"
        finally:
            request_id_var.reset(request_token)
            order_id_var.reset(order_token)

    def test_context_ids_are_absent_by_default(self):
        payload = json.loads(self.formatter.format(make_record()))
        assert "request_id" not in payload
        assert "order_id" not in payload

    def test_exceptions_are_serialised(self):
        try:
            raise ValueError("kaboom")
        except ValueError:
            import sys

            record = make_record("failed")
            record.exc_info = sys.exc_info()
        payload = json.loads(self.formatter.format(record))
        assert "kaboom" in payload["exception"]

    def test_non_serialisable_values_fall_back_to_str(self):
        payload = json.loads(self.formatter.format(make_record(obj=object())))
        assert payload["obj"].startswith("<object")


class TestConfigureLogging:
    def test_installs_a_single_json_handler(self, capsys):
        original = logging.getLogger().handlers[:]
        try:
            configure_logging("svc", "inst", "DEBUG")
            root = logging.getLogger()
            assert len(root.handlers) == 1
            assert isinstance(root.handlers[0].formatter, JsonFormatter)
            assert root.level == logging.DEBUG

            logging.getLogger("x").info("structured line")
            payload = json.loads(capsys.readouterr().out.strip().splitlines()[-1])
            assert payload["message"] == "structured line"
        finally:
            logging.getLogger().handlers = original

    def test_uvicorn_loggers_are_rewired_to_the_root(self):
        original = logging.getLogger().handlers[:]
        try:
            configure_logging("svc", "inst")
            access = logging.getLogger("uvicorn.access")
            assert access.handlers == []
            assert access.propagate is True
        finally:
            logging.getLogger().handlers = original


class TestSettings:
    def test_defaults_are_single_node_friendly(self):
        settings = Settings()
        assert settings.backend == "memory"
        assert settings.run_workers is True
        assert settings.worker_concurrency >= 1

    def test_environment_variables_override_defaults(self, monkeypatch):
        monkeypatch.setenv("OPS_BACKEND", "redis")
        monkeypatch.setenv("OPS_WORKER_CONCURRENCY", "16")
        settings = Settings()
        assert settings.backend == "redis"
        assert settings.worker_concurrency == 16

    def test_get_settings_is_cached(self):
        assert get_settings() is get_settings()

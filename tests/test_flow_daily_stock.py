"""
tests/test_flow_daily_stock.py
==============================
Unit Test untuk flow_daily_stock sesuai panduan Sesi 9 (Testing & CI/CD).
Menguji fungsi task secara langsung menggunakan '.fn' tanpa overhead orkestrator.
"""
import sys
import types
from pathlib import Path
from unittest.mock import create_autospec

import pytest
from prefect import Flow

# Add project root to sys.path
PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from flows import flow_daily_stock as stock


@pytest.fixture
def simulation(monkeypatch):
    """Mode simulasi, apa pun pengaturan di komputer yang menjalankan tes."""
    monkeypatch.setattr(stock, "STOCK_PIPELINE_MODULE", "")


@pytest.fixture
def fake_pipeline(monkeypatch):
    """Memasang modul pipeline tiruan yang perilakunya ditentukan oleh setiap tes."""
    def install(run_stock_daily):
        module = types.ModuleType("fake_stock_pipeline")
        module.run_stock_daily = run_stock_daily
        monkeypatch.setitem(sys.modules, "fake_stock_pipeline", module)
        monkeypatch.setattr(stock, "STOCK_PIPELINE_MODULE", "fake_stock_pipeline")
    return install


# --- Mode simulasi ---
def test_simulation_skips_when_nothing_changed(simulation):
    """Tanpa force, simulasi menganggap datanya belum berubah."""
    assert stock.task_sync_stock_daily.fn(force=False)["status"] == "skipped"


def test_simulation_syncs_when_forced(simulation):
    """Dengan force=True, sinkronisasi tetap dijalankan."""
    assert stock.task_sync_stock_daily.fn(force=True)["status"] == "synced"


# --- Pipeline sungguhan, dengan modul tiruan ---
@pytest.mark.parametrize("changed,status", [(True, "synced"), (False, "skipped")])
def test_real_pipeline_result_is_reported(fake_pipeline, changed, status):
    calls = []

    def run_stock_daily(**kwargs):
        calls.append(kwargs)
        return changed

    fake_pipeline(run_stock_daily)
    assert stock.task_sync_stock_daily.fn(force=True)["status"] == status
    assert calls == [{"force": True, "skip_on_no_change": True}]


def test_airflow_skip_is_not_a_failure(fake_pipeline):
    class AirflowSkipException(Exception):
        pass

    def run_stock_daily(**kwargs):
        raise AirflowSkipException("Tidak ada transaksi baru")

    fake_pipeline(run_stock_daily)
    assert stock.task_sync_stock_daily.fn() == {"status": "skipped", "message": "Tidak ada transaksi baru"}


def test_pipeline_error_is_not_hidden(fake_pipeline):
    def run_stock_daily(**kwargs):
        raise ConnectionError("Database tidak bisa dihubungi")

    fake_pipeline(run_stock_daily)
    with pytest.raises(ConnectionError):
        stock.task_sync_stock_daily.fn()


def test_missing_module_fails_instead_of_simulating(monkeypatch):
    monkeypatch.setattr(stock, "STOCK_PIPELINE_MODULE", "modul_yang_tidak_ada")
    with pytest.raises(ModuleNotFoundError):
        stock.task_sync_stock_daily.fn()


# --- Penjadwalan ---
def test_serve_uses_arguments_prefect_accepts(monkeypatch):
    """create_autospec menolak argumen yang tidak dikenal flow.serve(), jadi salah tulis langsung ketahuan."""
    serve = create_autospec(Flow.serve)
    monkeypatch.setattr(Flow, "serve", serve)
    stock.start_serve_deployment()
    options = serve.call_args.kwargs
    assert (options["schedule"].cron, options["schedule"].timezone) == ("*/2 7-21 * * *", "Asia/Jakarta")
    assert options["limit"] == 1

from pathlib import Path

from prefect import flow, task, get_run_logger

@task(name="fetch-warehouse-data")
def fetch_warehouse_data(limit: int) -> list[str]:
    logger = get_run_logger()
    logger.info(f"[EXTRACT] Worker mengambil {limit} baris data warehouse...")
    return [f"record_{i}" for i in range(limit)]

@flow(name="worker-pipeline-flow")
def worker_pipeline_flow(batch_size: int = 50):
    logger = get_run_logger()
    logger.info("=== Menjalankan worker_pipeline_flow di dalam Worker Isolated Process ===")
    data = fetch_warehouse_data(limit=batch_size)
    logger.info(f"=== Selesai memproses {len(data)} record via Worker ===")

if __name__ == "__main__":
    # Registrasi deployment ke work pool. Folder kodenya ikut dicatat, supaya worker menemukan berkas ini
    deploy_id = flow.from_source(
        source=str(Path(__file__).resolve().parents[1]),
        entrypoint="sesi-06/01_deploy_to_work_pool.py:worker_pipeline_flow",
    ).deploy(
        name="worker-process-deployment",
        work_pool_name="local-process-pool",
        parameters={"batch_size": 25},
        tags=["sesi-06", "worker", "process"],
        description="Deployment yang dieksekusi oleh Prefect Worker terisolasi.",
        ignore_warnings=True,
    )
    print(f"Deployment berhasil didaftarkan ke work pool 'local-process-pool' dengan ID: {deploy_id}")

"""
Dagster asset graph for the digital twin data pipeline.

Asset lineage: raw_sensor_readings → cleaned stream → features →
               pinn_training_dataset → pinn_model → rom → agent_context

Every materialization is automatically tracked. "What data produced this
agent prediction?" is answerable in the Dagster UI without additional tooling.

See adr/0004-dagster-vs-airflow.md for the decision rationale.
"""
from dagster import (
    AssetCheckResult,
    AssetExecutionContext,
    asset,
    asset_check,
    define_asset_job,
    schedule,
)
import pandas as pd


# ─────────────────────────────────────────────
# Layer 1: Ingestion
# ─────────────────────────────────────────────

@asset(group_name="ingestion", compute_kind="kafka")
def raw_sensor_readings(context: AssetExecutionContext) -> pd.DataFrame:
    """
    Raw sensor readings from Kafka → Iceberg landing zone.
    Partitioned by asset_id and ingestion_hour.
    """
    from src.ingestion.iceberg_writer import IcebergWriter
    writer = IcebergWriter(table="raw.sensor_readings")
    df = writer.read_latest_partition()
    context.log.info(f"Loaded {len(df)} raw readings")
    return df


@asset_check(asset=raw_sensor_readings)
def check_raw_readings_freshness(raw_sensor_readings: pd.DataFrame) -> AssetCheckResult:
    """Fail if no readings in the last 60 seconds — indicates sensor/Kafka issue."""
    latest_ts = raw_sensor_readings["timestamp_ms"].max()
    import time
    age_seconds = (time.time() * 1000 - latest_ts) / 1000
    return AssetCheckResult(
        passed=age_seconds < 60,
        description=f"Latest reading is {age_seconds:.1f}s old (threshold: 60s)",
    )


# ─────────────────────────────────────────────
# Layer 2: Feature Engineering
# ─────────────────────────────────────────────

@asset(group_name="features", compute_kind="spark", deps=[raw_sensor_readings])
def cleaned_sensor_stream(raw_sensor_readings: pd.DataFrame) -> pd.DataFrame:
    """Remove outliers, validate units, fill short gaps (<5s) via interpolation."""
    from src.ingestion.cleaner import SensorCleaner
    cleaner = SensorCleaner()
    return cleaner.clean(raw_sensor_readings)


@asset(group_name="features", compute_kind="spark", deps=[cleaned_sensor_stream])
def feature_table_vibration(cleaned_sensor_stream: pd.DataFrame) -> pd.DataFrame:
    """
    Vibration features: rolling mean, std, peak-to-peak over 1-min windows.
    Key input to the PINN and anomaly detection.
    """
    return (
        cleaned_sensor_stream
        .query("sensor_type == 'vibration'")
        .sort_values("timestamp_ms")
        .assign(
            rolling_mean=lambda df: df["value"].rolling(60).mean(),
            rolling_std=lambda df: df["value"].rolling(60).std(),
            peak_to_peak=lambda df: df["value"].rolling(60).max() - df["value"].rolling(60).min(),
        )
        .dropna()
    )


# ─────────────────────────────────────────────
# Layer 3: Model Training
# ─────────────────────────────────────────────

@asset(
    group_name="models",
    compute_kind="pytorch",
    deps=[feature_table_vibration],
    description="PINN training dataset: 90-day rolling window of cleaned features",
)
def pinn_training_dataset(
    feature_table_vibration: pd.DataFrame,
) -> pd.DataFrame:
    """Assemble multi-feature training dataset for PINN training."""
    # Joined with other feature tables (temperature, power) in production
    return feature_table_vibration


@asset(group_name="models", compute_kind="pytorch", deps=[pinn_training_dataset])
def pinn_model(context: AssetExecutionContext, pinn_training_dataset: pd.DataFrame):
    """
    Train PINN with physics constraints. Stored to S3 model registry.
    Training run logged to MLflow with snapshot ID.
    """
    from src.simulation.pinn_trainer import PINNTrainer
    trainer = PINNTrainer(physics_class="TurbinePhysicsConstraints")
    model_path = trainer.train(pinn_training_dataset)
    context.log.info(f"PINN trained, saved to {model_path}")
    return {"model_path": model_path, "snapshot_id": str(pinn_training_dataset.index.max())}


@asset(group_name="models", compute_kind="pytorch", deps=[pinn_model])
def rom(context: AssetExecutionContext, pinn_model: dict):
    """
    Distill lightweight ROM from the PINN for real-time inference.
    ROM must achieve R² > 0.97 vs full PINN before deployment.
    """
    from src.simulation.rom_distiller import ROMDistiller
    distiller = ROMDistiller(pinn_path=pinn_model["model_path"])
    rom_path = distiller.distill()
    context.log.info(f"ROM distilled, saved to {rom_path}")
    return {"rom_path": rom_path}


@asset_check(asset=rom)
def check_rom_accuracy(rom: dict) -> AssetCheckResult:
    """ROM must achieve R² > 0.97 vs PINN on held-out simulation set."""
    from src.simulation.rom_evaluator import evaluate_rom_accuracy
    r2 = evaluate_rom_accuracy(rom["rom_path"])
    return AssetCheckResult(
        passed=r2 >= 0.97,
        description=f"ROM R² = {r2:.4f} (threshold: 0.97)",
        metadata={"r2_score": r2},
    )


# ─────────────────────────────────────────────
# Jobs and Schedules
# ─────────────────────────────────────────────

weekly_model_refresh = define_asset_job(
    name="weekly_model_refresh",
    selection=[pinn_training_dataset, pinn_model, rom],
)

@schedule(job=weekly_model_refresh, cron_schedule="0 2 * * 1")  # Mondays at 2am
def weekly_refresh_schedule(_context):
    return {}

"""Minimal integration example; adapt image, secrets, and validation to your environment."""
from airflow.providers.cncf.kubernetes.operators.pod import KubernetesPodOperator

extract = KubernetesPodOperator(
    task_id="workloadguard_extract",
    name="workloadguard",
    namespace="data",
    image="workloadguard:0.1.0",
    cmds=["workloadguard"],
    arguments=["--config", "/config/workloadguard.yaml", "run"],
    env_vars={"RUST_LOG": "workloadguard=info"},
    get_logs=True,
    is_delete_operator_pod=True,
)


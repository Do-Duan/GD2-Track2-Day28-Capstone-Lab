"""Hai DAG điều phối pipeline. Dữ liệu KHÔNG đi qua Airflow: mỗi task là một lời gọi HTTP idempotent
tới service pipeline. Contract vi phạm (HTTP 422) -> task fail NGAY, không retry -> Gold không công bố."""
from __future__ import annotations

import os
from datetime import timedelta

import pendulum
import requests
from airflow import DAG
from airflow.exceptions import AirflowFailException
from airflow.operators.python import PythonOperator, ShortCircuitOperator

PIPELINE_URL = os.environ.get("PIPELINE_URL", "http://pipeline:8000")


def call_step(step: str, **context) -> dict:
    token = os.environ["PIPELINE_TOKEN"]
    r = requests.post(f"{PIPELINE_URL}/steps/{step}", json={"airflow_run_id": context["run_id"]},
                      headers={"Authorization": f"Bearer {token}"}, timeout=600)
    if r.status_code == 422:
        raise AirflowFailException(f"contract vi phạm ở bước {step}: {r.text[:1500]}")
    if r.status_code == 409:
        raise AirflowFailException(f"bước {step} chưa đủ điều kiện: {r.text[:500]}")
    r.raise_for_status()
    data = r.json()
    print(f"{step}: {data}")
    return data


def gate(step: str, **context) -> bool:
    """Bronze có sự kiện mới, hoặc còn việc dở (Gold chưa công bố tới offset hiện tại) -> chạy tiếp."""
    data = call_step(step, **context)
    return bool(data.get("changed") or data.get("pending"))


DEFAULTS = {"owner": "data", "retries": 2, "retry_delay": timedelta(seconds=15),
            "execution_timeout": timedelta(minutes=10)}
START = pendulum.datetime(2026, 1, 1, tz="UTC")

with DAG("day28_cdc_pipeline", schedule="* * * * *", start_date=START, catchup=False, max_active_runs=1,
         default_args=DEFAULTS, tags=["day28", "cdc"],
         doc_md="CDC -> Bronze -> Silver -> contract -> Gold -> publish (mỗi phút)") as cdc_dag:
    bronze = ShortCircuitOperator(task_id="cdc_to_bronze", python_callable=gate, op_kwargs={"step": "bronze"})
    silver = PythonOperator(task_id="bronze_to_silver", python_callable=call_step, op_kwargs={"step": "silver"})
    check = PythonOperator(task_id="contract_check", python_callable=call_step, op_kwargs={"step": "contract"},
                           retries=0)
    gold = PythonOperator(task_id="silver_to_gold", python_callable=call_step, op_kwargs={"step": "gold"})
    publish = PythonOperator(task_id="publish", python_callable=call_step, op_kwargs={"step": "publish"})
    bronze >> silver >> check >> gold >> publish

with DAG("day28_docs_pipeline", schedule="*/10 * * * *", start_date=START, catchup=False, max_active_runs=1,
         default_args=DEFAULTS, tags=["day28", "docs"],
         doc_md="Tài liệu JSON -> Bronze -> Silver -> contract -> embed (LiteLLM embed) -> Qdrant docs") as docs_dag:
    d_bronze = ShortCircuitOperator(task_id="docs_bronze", python_callable=gate, op_kwargs={"step": "docs_bronze"})
    d_silver = PythonOperator(task_id="docs_silver", python_callable=call_step, op_kwargs={"step": "docs_silver"})
    d_check = PythonOperator(task_id="docs_contract", python_callable=call_step,
                             op_kwargs={"step": "docs_contract"}, retries=0)
    # embed cần litellm + vllm-embedding: lúc máy trống khởi động, chúng sẵn sàng sau Airflow vài phút -> chờ lâu hơn
    d_embed = PythonOperator(task_id="docs_embed", python_callable=call_step, op_kwargs={"step": "docs_embed"},
                             retries=6, retry_delay=timedelta(seconds=45))
    d_bronze >> d_silver >> d_check >> d_embed

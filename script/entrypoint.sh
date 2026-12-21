#!/bin/bash
set -e

if [ -e "/opt/airflow/requirements.txt" ]; then
  python -m pip install --upgrade pip
  python -m pip install --user -r /opt/airflow/requirements.txt
fi

airflow db upgrade

exec airflow webserver

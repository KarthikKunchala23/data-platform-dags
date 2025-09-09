# data-platform-dags

This repo contains Airflow DAGs for the Data Platform. Airflow is expected to run on EKS with git-sync configured to pull this repo's `dags/` directory.

## Deploy model
- Airflow in EKS uses the git-sync sidecar to keep `/opt/airflow/dags` updated from this Git repository.
- Push DAGs to `main` branch (or branch configured in git-sync). Changes will appear in Airflow after `syncWait` interval.

## Requirements
- Airflow image must include `apache-airflow-providers-amazon`, `psycopg2-binary`, and `boto3`.
  - See `requirements.txt`.
  - Optionally build custom image or install provider packages into your Airflow image.

## Connections & Secrets
- `aws_default`: AWS credentials. If using **IRSA**, set `aws_conn_id` to `aws_default` and Airflow pod will use the role.
- `redshift_default`: Redshift connection. Add via Airflow UI or ExternalSecrets with:
  - Conn Type: Postgres
  - Host: `<redshift-workgroup-endpoint>`
  - Port: `5439`
  - Schema: `<database>`
  - Login / Password: stored in secret manager (ExternalSecrets)
- Airflow variable `s3_raw_bucket` should be set to your raw bucket name (or pass bucket name via DAG params).

## CI
- `.github/workflows/ci.yml` runs lint and tests.
- Optionally, CI can trigger Argo CD to refresh the Airflow app (if you want immediate reload beyond git-sync).

## Tests
- Unit tests are in `tests/` and can be run with `pytest`.

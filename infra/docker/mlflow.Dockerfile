FROM ghcr.io/mlflow/mlflow:v2.22.1@sha256:173b410d10c9a503e15f4d9f27ed7f07ae75390b24a642a446181039fed325c0
RUN mkdir -p /var/mlflow/artifacts && chown -R 10001:10001 /var/mlflow
USER 10001:10001

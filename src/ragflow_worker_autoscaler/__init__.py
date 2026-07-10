"""ragflow-worker-autoscaler: a self-healing, self-scaling watchdog for
docker-exec-driven worker pools (leak-recycle, self-heal, autoscale).

Originally extracted from a production RAGFlow task_executor.py deployment;
generalized to drive any pool of docker-exec-driven worker processes."""

__version__ = "0.1.0"

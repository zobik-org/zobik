# The backwards blueprint's Logic Container, on the base image.
# Build from the repository root, on the base image zobik init seeded in the
# tenant's registry (implementation §1.2.13):
#   docker build -f test/e2e/backwards/Dockerfile -t zobik-backwards:e2e \
#     --build-arg BASE=$(zobik base-image) .
ARG BASE=zobik-python:dev
FROM ${BASE}
COPY test/e2e/backwards/backwards.py /opt/backwards/backwards.py
# Readable by the UID the Spawner sets (implementation §2.4).
RUN chmod -R a+rX /opt/backwards
CMD ["python", "/opt/backwards/backwards.py"]

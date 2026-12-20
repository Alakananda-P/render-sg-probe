FROM python:3.13-slim
WORKDIR /app
COPY probe.py .
USER 65534:65534
CMD ["timeout", "300", "python", "-B", "probe.py"]

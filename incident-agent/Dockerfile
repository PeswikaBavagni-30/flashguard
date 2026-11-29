FROM python:3.12-slim
ARG KUBECTL_VERSION=v1.32.3
# kubectl for the Kubernetes platform adapter (the compose adapter uses the Docker API instead)
ADD https://dl.k8s.io/release/${KUBECTL_VERSION}/bin/linux/amd64/kubectl /usr/local/bin/kubectl
RUN chmod 755 /usr/local/bin/kubectl && useradd --system --uid 10001 agent && mkdir -p /data && chown agent /data
WORKDIR /srv
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY agent agent
EXPOSE 8000
CMD ["uvicorn", "agent.app:api", "--host", "0.0.0.0", "--port", "8000"]

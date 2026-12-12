FROM python:3.12-slim-bookworm AS tools
ADD --checksum=sha256:b4bb494e9466a7a94bb851414548bc0d3e2f8da90757e6eccc3371e648648591 https://dl.k8s.io/release/v1.34.13/bin/linux/amd64/kubectl /kubectl

FROM python:3.12-slim-bookworm
COPY --from=tools --chmod=755 /kubectl /usr/local/bin/kubectl
COPY runtime/broker.py runtime/kube.py /opt/lc/
ENV HOME=/tmp
USER 65532:65532
ENTRYPOINT ["/usr/local/bin/python", "-I", "-B", "-u", "/opt/lc/broker.py"]

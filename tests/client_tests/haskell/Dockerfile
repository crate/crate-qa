FROM haskell:9

RUN \
  groupadd jenkins && \
  useradd -u 1001 -g jenkins -m jenkins && \
  apt-get update && \
  apt-get -y install \
    libpq-dev \
    python3-venv \
    python3-dev \
    build-essential

ENV HOME /root
WORKDIR /root

# bookworm ships Python 3.11; cr8 needs 3.12+
COPY --from=ghcr.io/astral-sh/uv:0.13.14 /uv /bin/uv
# uv installs Python under $HOME by default (/root, mode 700), which the jenkins user can't read
ENV UV_PYTHON_INSTALL_DIR=/opt/uv-python
RUN uv python install 3.14 && \
    ln -s "$(uv python find 3.14)" /usr/local/bin/python3.14

USER jenkins

CMD ["/bin/bash"]

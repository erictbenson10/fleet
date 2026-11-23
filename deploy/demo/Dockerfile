# The `fleet` CLI, installed from this tree with its locked runtime dependencies
# only. compose.yaml builds it for the local quick start. It is not the agent pod
# image (deploy/pod/) and not how a fleet node is deployed (deploy/).
FROM python:3.12-slim AS build
COPY --from=ghcr.io/astral-sh/uv:0.9.11 /uv /usr/local/bin/uv
ENV UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    UV_PYTHON_DOWNLOADS=never \
    UV_PROJECT_ENVIRONMENT=/opt/venv
WORKDIR /src
# Dependencies first, so a source edit does not reinstall them.
COPY pyproject.toml uv.lock ./
RUN uv sync --locked --no-install-project --no-editable
COPY README.md LICENSE ./
COPY src ./src
COPY workflows ./workflows
COPY prompts ./prompts
COPY automations ./automations
RUN uv sync --locked --no-editable

FROM python:3.12-slim
COPY --from=build /opt/venv /opt/venv
ENV PATH=/opt/venv/bin:$PATH \
    PYTHONUNBUFFERED=1
RUN useradd --create-home --uid 10001 fleet
USER fleet
WORKDIR /home/fleet
ENTRYPOINT ["fleet"]
CMD ["--help"]

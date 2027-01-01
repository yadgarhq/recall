"""R4: what the chart renders for the query embedding (plans/the-recall-module.md
§ R4; ADR-1660, ADR-1664).

- `providers.<n>.wantsEmbedding` is a schema boolean rendered as
  `PROVIDER_<N>_WANTS_EMBEDDING` ("1" or "0") for every provider;
- `embed.requestTimeoutSeconds` is `required`, 14-59, default 15;
- `EMBED_*`, its CA mount and its client identity render only while some
  provider wants an embedding, because the binary reads `EMBED_*` only then;
- `embed.tls.enabled` is refused by name when absent while a provider wants an
  embedding.

`test_r2_chart.py::test_no_egress_rule_renders` holds the NetworkPolicy half.

Run: python3 -m pytest scripts/tests/ -q
"""

from __future__ import annotations

import json
import shutil
import subprocess
from pathlib import Path

import pytest
import yaml

REPO = Path(__file__).resolve().parents[2]
CHART = REPO / "chart"
CI_VALUES = CHART / "ci" / "values.yaml"
VALUES = CHART / "values.yaml"
SCHEMA_REFUSAL_WRAPPER = "values don't meet the specifications of the schema(s)"

WIKI = {
    "host": "wiki",
    "port": 50053,
    "requestTimeoutSeconds": 17,
    "wantsEmbedding": True,
    "tls": {"enabled": False},
}
MEMORY_WANTS = {"providers": {"memory": {"wantsEmbedding": True}}}


def helm(*arguments: str) -> subprocess.CompletedProcess[str]:
    binary = shutil.which("helm")
    # NOT A SKIP (ADR-0650): a pass reported without helm is a pass nobody earned.
    assert binary, "helm is not on PATH; install it rather than skipping"
    return subprocess.run([binary, *arguments], capture_output=True, text=True)


def render(tmp_path: Path, body: dict) -> subprocess.CompletedProcess[str]:
    values = tmp_path / "r4.yaml"
    values.write_text(yaml.safe_dump(body))
    return helm("template", "x", str(CHART), "-f", str(CI_VALUES), "-f", str(values))


def pod(result: subprocess.CompletedProcess[str]) -> dict:
    assert result.returncode == 0, result.stderr
    (deployment,) = [
        d
        for d in yaml.safe_load_all(result.stdout)
        if isinstance(d, dict) and d["kind"] == "Deployment"
    ]
    return deployment["spec"]["template"]["spec"]


def env(result: subprocess.CompletedProcess[str]) -> dict[str, str]:
    (container,) = pod(result)["containers"]
    return {e["name"]: e.get("value") for e in container["env"]}


def test_the_shipped_chart_wants_no_embedding_and_renders_no_embed_variable(tmp_path):
    result = render(tmp_path, {})
    rendered = env(result)
    assert rendered["PROVIDER_MEMORY_WANTS_EMBEDDING"] == "0"
    assert not [k for k in rendered if k.startswith("EMBED_")], rendered
    volumes = [v["name"] for v in pod(result)["volumes"]]
    assert not [v for v in volumes if v.startswith("embed")], volumes


def test_a_wanting_provider_renders_the_flag_and_every_embed_variable(tmp_path):
    result = render(tmp_path, MEMORY_WANTS)
    rendered = env(result)
    assert rendered["PROVIDER_MEMORY_WANTS_EMBEDDING"] == "1"
    assert rendered["EMBED_HOST"] == "embed"
    assert rendered["EMBED_PORT"] == "50052"
    assert rendered["EMBED_REQUEST_TIMEOUT_SECONDS"] == "15"
    assert rendered["EMBED_TLS_ENABLED"] == "1"
    assert rendered["EMBED_TLS_CA_FILE"] == "/var/run/config/embed-ca/ca.pem"
    (volume,) = [v for v in pod(result)["volumes"] if v["name"] == "embed-ca"]
    assert volume["secret"]["secretName"] == "embed-tls"


def test_each_provider_renders_its_own_flag(tmp_path):
    body = {"providerOrder": ["memory", "wiki"], "providers": {"wiki": WIKI}}
    rendered = env(render(tmp_path, body))
    assert rendered["PROVIDER_MEMORY_WANTS_EMBEDDING"] == "0"
    assert rendered["PROVIDER_WIKI_WANTS_EMBEDDING"] == "1"
    assert rendered["EMBED_HOST"] == "embed", "wiki wanting a vector renders embed"


def test_a_named_client_secret_mounts_embeds_own_identity(tmp_path):
    body = {**MEMORY_WANTS, "embed": {"tls": {"clientCertSecret": "recall-client-tls"}}}
    result = render(tmp_path, body)
    rendered = env(result)
    assert rendered["EMBED_TLS_CLIENT_CERT_FILE"] == (
        "/var/run/secrets/embed-client-cert/client.crt"
    )
    assert rendered["EMBED_TLS_CLIENT_KEY_FILE"] == (
        "/var/run/secrets/embed-client-cert/client.key"
    )
    (volume,) = [v for v in pod(result)["volumes"] if v["name"] == "embed-client-cert"]
    assert volume["secret"]["secretName"] == "recall-client-tls"


def render_without_embed_switch(tmp_path: Path, body: dict) -> subprocess.CompletedProcess[str]:
    """`chart/ci/values.yaml` with its `embed` block taken out, then `body`: a
    `null` override reaches the schema as `null` on helm 4 rather than
    deleting the key, so absence is rendered by leaving the key out."""
    base = yaml.safe_load(CI_VALUES.read_text())
    base.pop("embed")
    (tmp_path / "base.yaml").write_text(yaml.safe_dump(base))
    (tmp_path / "r4.yaml").write_text(yaml.safe_dump(body))
    return helm(
        "template", "x", str(CHART), "-f", str(tmp_path / "base.yaml"), "-f", str(tmp_path / "r4.yaml")
    )


def test_an_absent_embed_tls_switch_refuses_naming_it_while_a_provider_wants_one(tmp_path):
    result = render_without_embed_switch(tmp_path, MEMORY_WANTS)
    assert result.returncode != 0, result.stdout
    assert "`embed.tls.enabled` is absent" in result.stderr, result.stderr


def test_an_absent_embed_tls_switch_is_fine_while_no_provider_wants_one(tmp_path):
    rendered = env(render_without_embed_switch(tmp_path, {}))
    assert "EMBED_TLS_ENABLED" not in rendered


@pytest.mark.parametrize(
    "body",
    [
        {"embed": {"requestTimeoutSeconds": 13}},
        {"embed": {"requestTimeoutSeconds": 60}},
        {"embed": {"requestTimeoutSeconds": None}},
        {"embed": {"tls": {"enabled": "true"}}},
        {"providers": {"memory": {"wantsEmbedding": "true"}}},
        {"providers": {"memory": {"wantsEmbedding": None}}},
        {"embed": {"bogus": 1}},
    ],
    ids=json.dumps,
)
def test_the_schema_refuses_a_bad_embed_value(tmp_path, body):
    result = render(tmp_path, body)
    assert result.returncode != 0, result.stdout
    assert SCHEMA_REFUSAL_WRAPPER in result.stderr, result.stderr


@pytest.mark.parametrize("seconds", [14, 59])
def test_the_schema_accepts_the_embed_timeout_bounds(tmp_path, seconds):
    rendered = env(render(tmp_path, {**MEMORY_WANTS, "embed": {"requestTimeoutSeconds": seconds}}))
    assert rendered["EMBED_REQUEST_TIMEOUT_SECONDS"] == str(seconds)


def test_the_shipped_embed_defaults_are_the_planned_values():
    values = yaml.safe_load(VALUES.read_text())
    assert values["embed"]["host"] == "embed"
    assert values["embed"]["port"] == 50052
    assert values["embed"]["requestTimeoutSeconds"] == 15
    assert "enabled" not in values["embed"]["tls"], "ADR-0845: no default"
    assert values["providers"]["memory"]["wantsEmbedding"] is False

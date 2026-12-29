"""R2: what the chart renders for the provider registry, and its NetworkPolicy.

`test_values_schema.py` holds the schema's census. This file holds the plan's
R2 chart criteria (plans/the-recall-module.md, § R2; ADR-1660):

- `providerOrder` renders `RECALL_PROVIDERS` in its own order, and a name in
  it with no `providers` block, or a block not in it, refuses the render
  naming the provider;
- the bounds the schema states for the registry's knobs, and the defaults
  `values.yaml` ships;
- the NetworkPolicy admits the gateway alone on 50052, and lets recall dial
  the `memory`, `rank` and `tag` pods on 50052, and DNS.

Every render goes through `chart/ci/values.yaml` first, as every other suite
here does.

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
SCHEMA = CHART / "values.schema.json"
VALUES = CHART / "values.yaml"
SCHEMA_REFUSAL_WRAPPER = "values don't meet the specifications of the schema(s)"

WIKI = {
    "host": "wiki",
    "port": 50053,
    "requestTimeoutSeconds": 17,
    "tls": {"enabled": False},
}


def helm(*arguments: str) -> subprocess.CompletedProcess[str]:
    binary = shutil.which("helm")
    # NOT A SKIP (ADR-0650): a pass reported without helm is a pass nobody earned.
    assert binary, "helm is not on PATH; install it rather than skipping"
    return subprocess.run([binary, *arguments], capture_output=True, text=True)


def render(tmp_path: Path, body: dict) -> subprocess.CompletedProcess[str]:
    values = tmp_path / "r2.yaml"
    values.write_text(yaml.safe_dump(body))
    return helm("template", "x", str(CHART), "-f", str(CI_VALUES), "-f", str(values))


def docs(result: subprocess.CompletedProcess[str]) -> list[dict]:
    assert result.returncode == 0, result.stderr
    return [d for d in yaml.safe_load_all(result.stdout) if isinstance(d, dict)]


def env(result: subprocess.CompletedProcess[str]) -> dict[str, str]:
    (deployment,) = [d for d in docs(result) if d["kind"] == "Deployment"]
    (container,) = deployment["spec"]["template"]["spec"]["containers"]
    return {e["name"]: e.get("value") for e in container["env"]}


def policy(result: subprocess.CompletedProcess[str], name: str) -> dict:
    (found,) = [
        d for d in docs(result) if d["kind"] == "NetworkPolicy" and d["metadata"]["name"] == name
    ]
    return found


# ── THE REGISTRY RENDERS ─────────────────────────────────────────────────────


def test_provider_order_renders_recall_providers_in_its_own_order(tmp_path):
    result = render(tmp_path, {"providerOrder": ["wiki", "memory"], "providers": {"wiki": WIKI}})
    rendered = env(result)
    assert rendered["RECALL_PROVIDERS"] == "wiki,memory"
    assert rendered["PROVIDER_WIKI_HOST"] == "wiki"
    assert rendered["PROVIDER_WIKI_PORT"] == "50053"
    assert rendered["PROVIDER_WIKI_REQUEST_TIMEOUT_SECONDS"] == "17"
    assert rendered["PROVIDER_WIKI_TLS_ENABLED"] == "0"
    assert rendered["PROVIDER_MEMORY_TLS_ENABLED"] == "1"


def test_the_shipped_registry_renders_every_upstream_variable(tmp_path):
    rendered = env(render(tmp_path, {}))
    assert rendered["RECALL_PROVIDERS"] == "memory"
    assert rendered["RECALL_PROVIDER_LIMIT"] == "50"
    assert rendered["RECALL_RANK_RESERVE_MILLISECONDS"] == "6570"
    for prefix, host in (("PROVIDER_MEMORY", "memory"), ("RANK", "rank"), ("TAG", "tag")):
        assert rendered[f"{prefix}_HOST"] == host
        assert rendered[f"{prefix}_PORT"] == "50052"
        assert rendered[f"{prefix}_REQUEST_TIMEOUT_SECONDS"] == "15"
        assert rendered[f"{prefix}_TLS_ENABLED"] == "1"
        assert rendered[f"{prefix}_TLS_CA_FILE"] == (
            f"/var/run/config/{'provider-memory' if prefix.startswith('PROVIDER') else host}-ca/ca.pem"
        )


def test_a_dashed_provider_name_maps_to_an_underscored_prefix(tmp_path):
    result = render(
        tmp_path,
        {"providerOrder": ["memory", "code-graph"], "providers": {"code-graph": WIKI}},
    )
    assert env(result)["PROVIDER_CODE_GRAPH_PORT"] == "50053"


def test_a_block_not_in_provider_order_refuses_naming_it(tmp_path):
    result = render(tmp_path, {"providerOrder": ["memory"], "providers": {"wiki": WIKI}})
    assert result.returncode != 0, result.stdout
    assert "`providers.wiki` is not in `providerOrder`" in result.stderr, result.stderr


def test_a_name_in_provider_order_with_no_block_refuses_naming_it(tmp_path):
    result = render(tmp_path, {"providerOrder": ["memory", "wiki"]})
    assert result.returncode != 0, result.stdout
    assert "`providerOrder` names `wiki` but `providers` has no `wiki` block" in result.stderr


def test_five_providers_at_fifty_refuse_naming_ranks_cap(tmp_path):
    names = ["memory", "a", "b", "c", "d"]
    body = {"providerOrder": names, "providers": {n: WIKI for n in names[1:]}}
    result = render(tmp_path, body)
    assert result.returncode != 0, result.stdout
    assert "names 5 providers and `providerLimit` is 50" in result.stderr, result.stderr
    assert "at most 200" in result.stderr
    body["providerLimit"] = 40
    env(render(tmp_path, body))


# ── THE SCHEMA'S BOUNDS ──────────────────────────────────────────────────────


@pytest.mark.parametrize(
    "body",
    [
        {"providerOrder": ["Memory"]},
        {"providerOrder": ["memory", "memory"]},
        {"providerOrder": ["a" * 33]},
        {"providerOrder": []},
        {"providerOrder": "memory"},
        {"providerLimit": 51},
        {"providerLimit": 0},
        {"rank": {"reserveMilliseconds": 10001}},
        {"rank": {"reserveMilliseconds": -1}},
        {"rank": {"requestTimeoutSeconds": 60}},
        {"providers": {"memory": {"requestTimeoutSeconds": 13}}},
        {"tag": {"requestTimeoutSeconds": 13}},
        {"providers": {"memory": {"tls": {"enabled": "true"}}}},
        {"providers": {"memory": {"bogus": 1}}},
        {"providers": {"Wiki": WIKI}},
    ],
    ids=json.dumps,
)
def test_the_schema_refuses_a_value_outside_its_bounds(tmp_path, body):
    result = render(tmp_path, body)
    assert result.returncode != 0, result.stdout
    assert SCHEMA_REFUSAL_WRAPPER in result.stderr, result.stderr


@pytest.mark.parametrize(
    "body",
    [
        {"providerLimit": 1},
        {"rank": {"reserveMilliseconds": 0}},
        {"rank": {"reserveMilliseconds": 10000, "requestTimeoutSeconds": 59}},
        {"providers": {"memory": {"requestTimeoutSeconds": 14}}},
        {"providerOrder": ["memory", "a" * 31], "providers": {"a" * 31: WIKI}},
    ],
    ids=json.dumps,
)
def test_the_schema_accepts_its_inclusive_bounds(tmp_path, body):
    env(render(tmp_path, body))


def test_the_shipped_defaults_are_the_planned_values():
    values = yaml.safe_load(VALUES.read_text())
    assert values["providerOrder"] == ["memory"]
    assert values["providerLimit"] == 50
    assert values["providers"]["memory"]["port"] == 50052
    assert values["providers"]["memory"]["requestTimeoutSeconds"] == 15
    assert values["rank"]["port"] == 50052
    assert values["rank"]["requestTimeoutSeconds"] == 15
    assert values["rank"]["reserveMilliseconds"] == 6570
    assert values["tag"]["port"] == 50052
    assert values["tag"]["requestTimeoutSeconds"] == 15
    for block in (values["providers"]["memory"], values["rank"], values["tag"]):
        assert "enabled" not in block["tls"], "ADR-0845: no default"


def test_no_schema_node_carries_a_default():
    def walk(node):
        if isinstance(node, dict):
            assert "default" not in node, node
            for child in node.values():
                walk(child)
        elif isinstance(node, list):
            for child in node:
                walk(child)

    walk(json.loads(SCHEMA.read_text()))


# ── THE NETWORKPOLICY ────────────────────────────────────────────────────────


def test_ingress_admits_the_gateway_alone_on_50052(tmp_path):
    ingress = policy(render(tmp_path, {"networkPolicy": {"enabled": True}}), "recall-ingress")
    assert ingress["spec"]["policyTypes"] == ["Ingress"]
    assert ingress["spec"]["ingress"] == [
        {
            "ports": [{"protocol": "TCP", "port": 50052}],
            "from": [{"podSelector": {"matchLabels": {"app": "gateway"}}}],
        }
    ]


def test_egress_reaches_memory_rank_and_tag_on_50052_and_dns(tmp_path):
    egress = policy(render(tmp_path, {"networkPolicy": {"enabled": True}}), "recall-egress")
    assert egress["spec"]["podSelector"] == {"matchLabels": {"app": "recall"}}
    assert egress["spec"]["policyTypes"] == ["Egress"]
    rules = egress["spec"]["egress"]
    for app in ("memory", "rank", "tag"):
        assert {
            "ports": [{"protocol": "TCP", "port": 50052}],
            "to": [{"podSelector": {"matchLabels": {"app": app}}}],
        } in rules, app
    dns = rules[-1]
    assert dns["ports"] == [{"protocol": "UDP", "port": 53}, {"protocol": "TCP", "port": 53}]
    assert dns["to"] == [
        {
            "namespaceSelector": {"matchLabels": {"kubernetes.io/metadata.name": "kube-system"}},
            "podSelector": {"matchLabels": {"k8s-app": "kube-dns"}},
        }
    ]
    assert len(rules) == 4, rules


def test_a_registered_provider_joins_the_egress(tmp_path):
    body = {
        "networkPolicy": {"enabled": True},
        "providerOrder": ["memory", "wiki"],
        "providers": {"wiki": WIKI},
    }
    egress = policy(render(tmp_path, body), "recall-egress")
    assert {
        "ports": [{"protocol": "TCP", "port": 50053}],
        "to": [{"podSelector": {"matchLabels": {"app": "wiki"}}}],
    } in egress["spec"]["egress"]


def test_no_policy_renders_while_it_is_off(tmp_path):
    assert [d for d in docs(render(tmp_path, {})) if d["kind"] == "NetworkPolicy"] == []


@pytest.mark.parametrize(
    ("body", "sentence"),
    [
        (
            {"rank": {"tls": {"caSecret": ""}}},
            "`rank.tls.caSecret` is empty while `rank.tls.enabled` is true",
        ),
        (
            {"providers": {"memory": {"tls": {"caSecretKey": ""}}}},
            "`providers.memory.tls.caSecretKey` is empty while",
        ),
        (
            {"tag": {"tls": {"clientCertSecret": "recall-client", "clientKeySecretKey": ""}}},
            "`tag.tls.clientKeySecretKey` is empty while `tag.tls.clientCertSecret` names",
        ),
    ],
    ids=json.dumps,
)
def test_an_empty_secret_name_refuses_naming_the_upstream(tmp_path, body, sentence):
    result = render(tmp_path, body)
    assert result.returncode != 0, result.stdout
    assert sentence in result.stderr, result.stderr


def test_a_named_client_secret_mounts_each_upstreams_own_identity(tmp_path):
    body = {"rank": {"tls": {"clientCertSecret": "recall-to-rank"}}}
    result = render(tmp_path, body)
    rendered = env(result)
    assert rendered["RANK_TLS_CLIENT_CERT_FILE"] == "/var/run/secrets/rank-client-cert/client.crt"
    assert rendered["RANK_TLS_CLIENT_KEY_FILE"] == "/var/run/secrets/rank-client-cert/client.key"
    assert "PROVIDER_MEMORY_TLS_CLIENT_CERT_FILE" not in rendered
    (deployment,) = [d for d in docs(result) if d["kind"] == "Deployment"]
    (volume,) = [
        v for v in deployment["spec"]["template"]["spec"]["volumes"] if v["name"] == "rank-client-cert"
    ]
    assert volume["secret"]["secretName"] == "recall-to-rank"

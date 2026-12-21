"""Fetch pinned shaded Pulsar libraries for the Flink client and task slots."""

from hashlib import sha256
from pathlib import Path
from urllib.request import urlopen

for name, digest in {
    "pulsar-client": "c0e572682b80815b8c7d3af89bd172be7a70e95c4a87441ac422403ccac395d8",
    "pulsar-client-api": "a928500c9740d2ccfd468f6321f484b0318308e3a2972cdc444cf300aff3938c",
    "pulsar-client-admin-api": "a52ed09661c2dba999b04806100b9c88a679d15a3ec1ce89453d45ccd1f37314",
    "opentelemetry-api": "b5903cf245e3a8ddf95b95031529ebcc70884a76b953798d3093a4ada7fcc140",
    "opentelemetry-api-incubator": "4a664ae100e727c42d22b099b168cdd4f43ed6fec9dc152f2e3afc6aa1143b03",
    "opentelemetry-context": "9b6dd4a2e758b0fd6da81faa882856085821ec60e1407a1113e1ba13a0eff5e0",
}.items():
    if name.startswith("pulsar"):
        group, version = "org/apache/pulsar", "3.3.4"
    else:
        group = "io/opentelemetry"
        version = "1.45.0-alpha" if name.endswith("incubator") else "1.45.0"
    jar = f"{name}-{version}.jar"
    url = f"https://repo.maven.apache.org/maven2/{group}/{name}/{version}/{jar}"
    with urlopen(url, timeout=180) as response:
        payload = response.read()
    if sha256(payload).hexdigest() != digest:
        raise ValueError(f"Unexpected digest for {jar}")
    Path(jar).write_bytes(payload)

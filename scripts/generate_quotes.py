#!/usr/bin/env python3
"""Carbon Quotes' generated messages, from Carbium's own contract.

  python scripts/generate_quotes.py fetch      downloads the published contract, byte for byte, to spec/quotes.proto
  python scripts/generate_quotes.py [out_dir]  writes the module (default src/carbium/_quotes) with grpcio-tools 1.85.3

The module is made from a copy under a proto package and a file name of its own, carbium.sdk.quotes.v1: protobuf keeps
one registry per process and refuses a second, different file for a name it knows, so a program's own copy of the
contract would otherwise not load beside this one. The bytes on the wire hold neither name. google.rpc.Status, which
carries a refusal, is added for the same reason; its Any comes with protobuf.
"""
from __future__ import annotations

import importlib.metadata
import importlib.resources
import shutil
import sys
import tempfile
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
PROTO = ROOT / "spec/quotes.proto"
PUBLISHED = "https://carbium.sh/proto/carbium/quotes/v1/quotes.proto"
TOOLS = "1.85.3"
PACKAGE = "package carbium.quotes.v1;\n"
PRIVATE = 'package carbium.sdk.quotes.v1;\n\nimport "google/protobuf/any.proto";\n'
STATUS = """
// google.rpc.Status, field for field: what the trailer grpc-status-details-bin holds.
message Status {
  int32 code = 1;
  string message = 2;
  repeated google.protobuf.Any details = 3;
}
"""


def fail(message: str) -> None:
    sys.exit(f"generate_quotes: {message}")


def fetch() -> None:
    request = urllib.request.Request(PUBLISHED, headers={"user-agent": "Mozilla/5.0"})  # urllib's own name is refused
    PROTO.write_bytes(urllib.request.urlopen(request, timeout=30).read())
    print(f"fetched {PUBLISHED} into {PROTO.relative_to(ROOT)}")


def generate(out: Path) -> None:
    if importlib.metadata.version("grpcio-tools") != TOOLS:
        fail(f"grpcio-tools {TOOLS} makes the committed files: install that version")
    from grpc_tools import protoc

    contract = PROTO.read_text()
    if contract.count(PACKAGE) != 1:
        fail("the contract no longer has the one package line this script renames")
    out.mkdir(parents=True, exist_ok=True)
    include = importlib.resources.files("grpc_tools") / "_proto"
    with tempfile.TemporaryDirectory() as scratch:
        name = "carbium/sdk/quotes/v1/quotes.proto"
        source = Path(scratch, name)
        source.parent.mkdir(parents=True)
        source.write_text(contract.replace(PACKAGE, PRIVATE) + STATUS)
        status = protoc.main(["protoc", f"-I{scratch}", f"-I{include}", f"--python_out={scratch}", f"--pyi_out={scratch}", name])
        if status != 0:
            fail(f"protoc stopped with {status}")
        for made in sorted(source.parent.glob("*_pb2.py*")):
            shutil.copyfile(made, out / made.name)
            print(f"generated {made.name}")


if __name__ == "__main__":
    if sys.argv[1:] == ["fetch"]:
        fetch()
    else:
        generate(Path(sys.argv[1]) if len(sys.argv) > 1 else ROOT / "src/carbium/_quotes")

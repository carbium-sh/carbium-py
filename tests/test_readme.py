"""The README's Python blocks, which become the PyPI page: each compiles as a script would, imports from carbium only
what it exports, binds a name before a top-level statement reads it, and reads only global names bound in the block,
builtins, or names the text around it assumes, declared here with their types. With mypy and pyright installed, each
passes both."""
from __future__ import annotations

import ast
import builtins
import os
import re
import subprocess
import symtable
import sys
from pathlib import Path

import pytest

import carbium

README = Path(__file__).resolve().parent.parent / "README.md"

# The names each block takes from the text around it, with their types, keyed by the block's first line after its plain imports.
DECLARES: dict[str, dict[str, str]] = {
    "from carbium import Carbium, CarbiumError": {},
    "from carbium import AsyncCarbium, Carbium": dict.fromkeys(["a", "b", "mint", "signed_base64", "SOL", "USDC", "treasury"], "str"),
    "from carbium import CarbiumSocket": {"pubkey": "str"},
    "from carbium import CarbiumStream": {"program_id": "str", "handle": "Callable[[object], None]", "reload_over_rpc": "Callable[[], None]"},
    "from carbium import Carbium": dict.fromkeys(["SOL", "USDC"], "str"),
    "from carbium import verify_webhook": {"raw_body": "bytes", "request": "Any"},
    "from carbium import CarbiumAccount": {"wallet": "str"},
    "from uuid import uuid4": {"account": "CarbiumAccount"},
    "from carbium import CarbiumDca": dict.fromkeys(["USDC", "SOL", "owner", "signed_base64"], "str"),
    "from carbium import CarbiumTokens": {"mints": "list[str]", "mint": "str"},
}


def blocks_of(text: str) -> list[tuple[int, str]]:
    """Each Python block with the line it starts on."""
    return [(text.count("\n", 0, m.start()) + 2, m.group(1)) for m in re.finditer(r"^```python.*\n([\s\S]*?)^```", text, re.M)]


def first_line(code: str) -> str:
    return next((l for l in code.splitlines() if l.strip() and not l.startswith("import ")), "")


def unbound(code: str, where: str) -> set[str]:
    """The global names a block reads, in any scope, that it never binds and that are not builtins."""
    top = symtable.symtable(code, where, "exec")
    bound, read, todo = set(), set(), [top]
    while todo:
        table = todo.pop()
        todo += table.get_children()
        for symbol in table.get_symbols():
            if (table is top or symbol.is_declared_global()) and (symbol.is_assigned() or symbol.is_imported()):
                bound.add(symbol.get_name())
            if symbol.is_referenced() and (table is top or symbol.is_global()):
                read.add(symbol.get_name())
    return read - bound - set(dir(builtins))


def runs_now(node: ast.AST):
    """The node and what runs with it: everything under it but the bodies of functions and lambdas."""
    yield node
    if not isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.Lambda)):
        for child in ast.iter_child_nodes(node):
            yield from runs_now(child)


def read_before_bound(tree: ast.Module) -> set[str]:
    """Names a top-level statement reads that only a later top-level statement binds."""
    bound: set[str] = set()
    early: set[str] = set()
    for statement in tree.body:
        nodes = list(runs_now(statement))
        binds = {n.id for n in nodes if isinstance(n, ast.Name) and isinstance(n.ctx, ast.Store)}
        binds |= {a.asname or a.name.split(".")[0] for n in nodes if isinstance(n, (ast.Import, ast.ImportFrom)) for a in n.names}
        binds |= {n.name for n in nodes if isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef))}
        early |= {n.id for n in nodes if isinstance(n, ast.Name) and isinstance(n.ctx, ast.Load)} - bound - binds
        bound |= binds
    return early & bound


def test_every_python_block_of_the_readme_compiles_and_reads_only_names_it_binds_or_declares():
    blocks = blocks_of(README.read_text())
    assert blocks, "no python block in README.md"
    unused = set(DECLARES)
    for line, code in blocks:
        where = f"README.md:{line}"
        compile(code, where, "exec")  # a top-level await or async with fails here, as it would in a script
        tree = ast.parse(code)
        imported = {a.name for n in ast.walk(tree) if isinstance(n, ast.ImportFrom) and n.module == "carbium" for a in n.names}
        assert imported <= set(carbium.__all__), f"{where} imports what carbium does not export: {sorted(imported - set(carbium.__all__))}"
        early = read_before_bound(tree)
        assert not early, f"{where} reads before a later statement binds: {sorted(early)}"
        first = first_line(code)
        assert first in DECLARES, f"{where} is a block with no DECLARES entry: add one keyed by its line {first!r}"
        unused.discard(first)
        assert unbound(code, where) == set(DECLARES[first]), where
    assert not unused, f"DECLARES entries that no README block has: {sorted(unused)}"


@pytest.mark.parametrize("command", [["mypy", "--strict"], ["pyright", "--pythonpath", sys.executable]], ids=["mypy", "pyright"])
def test_every_python_block_and_the_typed_calls_pass_a_type_checker(tmp_path, command):
    """Also the programs of the guides named in GUIDES, such as a copy of https://carbium.sh/sdk/python.md."""
    pytest.importorskip(command[0])
    for path in [README, *map(Path, os.environ.get("GUIDES", "").split())]:
        blocks = blocks_of(path.read_text())
        assert blocks, f"no python block in {path}"
        for line, code in blocks:
            names = DECLARES.get(first_line(code), {}) if path == README else {}
            name = f"{path.stem.lower()}_{line}"
            (tmp_path / f"given_{name}.pyi").write_text("from typing import Any, Callable\n\nfrom carbium import CarbiumAccount\n" + "".join(f"{n}: {t}\n" for n, t in names.items()))
            (tmp_path / f"{name}.py").write_text((f"from given_{name} import {', '.join(names)}\n" if names else "") + code)
    (tmp_path / "typed_calls.py").write_text((Path(__file__).parent / "typed_calls.py").read_text())
    run = subprocess.run([sys.executable, "-m", *command, "."], cwd=tmp_path, capture_output=True, text=True)
    assert run.returncode == 0, run.stdout + run.stderr

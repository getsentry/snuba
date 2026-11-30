#!/usr/bin/env python3
"""List the sentry test files that can have tests with the markers in MARKERS.

Usage, from the sentry checkout: MARKERS="snuba_ci snuba" list-marked-sentry-tests.py OUTPUT

As SELECTED_TESTS_FILE, the list makes sentry's pytest-selected.py split just
these files across the shards, so no shard imports sentry's whole suite to run
the marked tests. `-m` still picks the tests. A file that isn't listed is never
collected, so the list must cover every file with a marked test. Extra files
only cost collection time.

The check is static, with the `ast` module. A file is listed when its code
names a marker, or uses a sentry name whose code does, followed through
imports, re-exports, aliases, base classes, and helper functions across
modules. That covers `@pytest.mark.snuba` on a test, on a base class in
another module, or on a base class's test method, `pytestmark`,
`pytest.param(marks=...)`, imported mark aliases, functions that return marks,
and test classes a file imports, which pytest collects there too. A computed
`getattr(pytest.mark, name)` counts as every marker.

The one thing static analysis can't follow is a pytest hook or conftest.py
that names a marker, since it can add the marker to any test. Then, or if this
script fails, OUTPUT is empty, and pytest-selected.py and sentry's plugin
collect every file as before.

With GITHUB_OUTPUT set, also writes `markers`, the `-m` expression for MARKERS.
"""

from __future__ import annotations

import ast
import fnmatch
import os
import sys
import tomllib
from collections.abc import Iterator, Sequence
from dataclasses import dataclass
from pathlib import Path

# sentry imports its code from src/, and its tests as `tests.*` from the root.
IMPORT_ROOTS = (Path("src"), Path("."))
SOURCE_DIRS = (Path("src"), Path("tests"))
# Where `pytest.mark` can be imported from.
MARK_GENERATORS = {"pytest.mark", "_pytest.mark.MARK_GEN"}


@dataclass(frozen=True)
class External:
    """A name from outside sentry, such as `pytest.mark.snuba`."""

    path: str


@dataclass(frozen=True)
class Module:
    name: str


@dataclass(frozen=True)
class Symbol:
    """A module-level name defined in a sentry module."""

    module: str
    name: str


Ref = External | Module | Symbol | None
# Nodes of the reference graph: a sentry name, or ("file"|"hook", location).
Node = Symbol | tuple[str, str]


class Analyzer:
    def __init__(self, markers: set[str]) -> None:
        self.markers = markers
        self.module_paths: dict[str, Path | None] = {}
        self.trees: dict[str, ast.Module] = {}
        self.is_package: dict[str, bool] = {}
        # Per module: each top-level name, and the statements that bind it.
        self.defs: dict[str, dict[str, list[ast.stmt]]] = {}
        # Per module: each imported name -> (module, attribute or None).
        self.imports: dict[str, dict[str, tuple[str, str | None]]] = {}
        self.star_imports: dict[str, list[str]] = {}
        self.lookups: dict[tuple[str, str], Ref] = {}
        self.resolved: dict[tuple[str, tuple[str, ...]], Ref] = {}
        # Whether each node names a marker itself, and the sentry names it uses.
        self.direct: dict[Node, bool] = {}
        self.uses: dict[Node, set[Symbol]] = {}
        self.pending: list[Symbol] = []

    # Modules

    def module_path(self, name: str) -> Path | None:
        if name not in self.module_paths:
            self.module_paths[name] = None
            base_parts = name.split(".")
            for root in IMPORT_ROOTS:
                base = root.joinpath(*base_parts)
                for path in (base.with_suffix(".py"), base / "__init__.py"):
                    if path.is_file():
                        self.module_paths[name] = path
                        break
                if self.module_paths[name]:
                    break
        return self.module_paths[name]

    def load(self, name: str) -> ast.Module:
        if name in self.trees:
            return self.trees[name]
        path = self.module_path(name)
        assert path is not None, name
        tree = self.trees[name] = ast.parse(path.read_bytes(), str(path))
        is_package = self.is_package[name] = path.name == "__init__.py"
        defs: dict[str, list[ast.stmt]] = {}
        imports: dict[str, tuple[str, str | None]] = {}
        stars: list[str] = []
        for stmt in top_level(tree.body):
            if isinstance(stmt, ast.Import):
                for alias in stmt.names:
                    if alias.asname:
                        imports[alias.asname] = (alias.name, None)
                    else:
                        top = alias.name.split(".")[0]
                        imports[top] = (top, None)
            elif isinstance(stmt, ast.ImportFrom):
                source = absolute(name, is_package, stmt.level, stmt.module)
                for alias in stmt.names:
                    if alias.name == "*":
                        stars.append(source)
                    else:
                        imports[alias.asname or alias.name] = (source, alias.name)
            else:
                for bound in bound_names(stmt):
                    defs.setdefault(bound, []).append(stmt)
        self.defs[name] = defs
        self.imports[name] = imports
        self.star_imports[name] = stars
        return tree

    def first_party(self, module: str) -> bool:
        return self.module_path(module) is not None

    # Names

    def lookup(self, module: str, name: str) -> Ref:
        """What `name` means at the top level of `module`."""
        key = (module, name)
        if key not in self.lookups:
            self.lookups[key] = self._lookup(module, name, frozenset())
        return self.lookups[key]

    def _lookup(self, module: str, name: str, seen: frozenset[tuple[str, str]]) -> Ref:
        if (module, name) in seen:
            return None  # an import cycle
        seen |= {(module, name)}
        if not self.first_party(module):
            return External(f"{module}.{name}")
        self.load(module)
        if name in self.defs[module]:
            return Symbol(module, name)
        if name in self.imports[module]:
            source, attr = self.imports[module][name]
            if attr is None:
                return Module(source) if self.first_party(source) else External(source)
            if self.first_party(f"{source}.{attr}"):
                return Module(f"{source}.{attr}")
            return self._lookup(source, attr, seen)
        for source in self.star_imports[module]:
            if (ref := self._lookup(source, name, seen)) is not None:
                return ref
        # A package's submodules are its attributes once they're imported.
        if self.is_package[module] and self.first_party(f"{module}.{name}"):
            return Module(f"{module}.{name}")
        return None

    def resolve(self, module: str, node: ast.expr) -> Ref:
        """What a name or dotted attribute in `module` refers to."""
        path = dotted(node)
        if path is None:
            return None
        if not (
            path[0] in self.defs[module]
            or path[0] in self.imports[module]
            or self.star_imports[module]
        ):
            return None  # a local, a builtin, or undefined
        key = (module, path)
        if key not in self.resolved:
            ref = self.lookup(module, path[0])
            for attr in path[1:]:
                if isinstance(ref, External):
                    ref = External(f"{ref.path}.{attr}")
                elif isinstance(ref, Module):
                    ref = self.lookup(ref.name, attr)
                # An attribute of a sentry name, such as `Base.helper`, stands
                # for that name: a mark on `helper` is in `Base`'s code.
            self.resolved[key] = ref
        return self.resolved[key]

    def is_mark_generator(self, module: str, node: ast.expr) -> bool:
        ref = self.resolve(module, node)
        return isinstance(ref, External) and ref.path in MARK_GENERATORS

    # The reference graph

    def scan(self, module: str, code: Sequence[ast.AST]) -> tuple[bool, set[Symbol]]:
        """Whether this code names a marker itself, and the sentry names it uses."""
        direct = False
        uses: set[Symbol] = set()
        for root in code:
            for node in ast.walk(root):
                if isinstance(node, ast.Name | ast.Attribute):
                    ref = self.resolve(module, node)
                    if isinstance(ref, Symbol):
                        uses.add(ref)
                    elif isinstance(ref, External):
                        prefix, _, name = ref.path.rpartition(".")
                        direct |= prefix in MARK_GENERATORS and name in self.markers
                elif isinstance(node, ast.Call) and node.args:
                    func, first = node.func, node.args[0]
                    if (
                        isinstance(func, ast.Name)
                        and func.id == "getattr"
                        and self.is_mark_generator(module, first)
                    ):
                        attr = node.args[1] if len(node.args) > 1 else None
                        # A computed name could be any marker.
                        direct |= not isinstance(attr, ast.Constant) or attr.value in self.markers
                    elif isinstance(func, ast.Attribute) and func.attr == "add_marker":
                        direct |= isinstance(first, ast.Constant) and first.value in self.markers
                elif isinstance(node, ast.ImportFrom):
                    # Imports inside functions too. In a test file, pytest also
                    # collects the test classes and functions it imports.
                    source = absolute(module, self.is_package[module], node.level, node.module)
                    for alias in node.names:
                        if alias.name != "*":
                            ref = self.lookup(source, alias.name)
                            if isinstance(ref, Symbol):
                                uses.add(ref)
        return direct, uses

    def add(self, node: Node, module: str, code: Sequence[ast.AST]) -> None:
        self.direct[node], self.uses[node] = self.scan(module, code)
        self.pending += [symbol for symbol in self.uses[node] if symbol not in self.uses]

    def add_test_file(self, module: str) -> Node:
        node = ("file", module)
        self.add(node, module, [self.load(module)])
        return node

    def add_hooks(self, path: Path) -> list[tuple[str, str]]:
        """conftest.py code and pytest hooks, which can add a marker to any test."""
        module = module_name(path)
        tree = self.load(module)
        if path.name == "conftest.py":
            code: list[ast.AST] = [
                stmt
                for stmt in top_level(tree.body)
                if not isinstance(stmt, ast.Import | ast.ImportFrom)
            ]
        else:
            code = [
                node
                for node in ast.walk(tree)
                if isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef)
                and node.name.startswith("pytest_")
            ]
        nodes: list[tuple[str, str]] = []
        for stmt in code:
            node = ("hook", f"{path}:{getattr(stmt, 'lineno', 0)}")
            self.add(node, module, [stmt])
            nodes.append(node)
        return nodes

    def marked(self) -> set[Node]:
        """Add every sentry name the code uses, then return the nodes that can carry a marker."""
        while self.pending:
            symbol = self.pending.pop()
            if symbol not in self.uses:
                self.add(symbol, symbol.module, self.defs[symbol.module][symbol.name])
        users: dict[Node, list[Node]] = {}
        for node, uses in self.uses.items():
            for symbol in uses:
                users.setdefault(symbol, []).append(node)
        marked = {node for node, direct in self.direct.items() if direct}
        todo = list(marked)
        while todo:
            for user in users.get(todo.pop(), []):
                if user not in marked:
                    marked.add(user)
                    todo.append(user)
        return marked


def dotted(node: ast.expr) -> tuple[str, ...] | None:
    """("a", "b", "c") for `a.b.c`."""
    parts = []
    while isinstance(node, ast.Attribute):
        parts.append(node.attr)
        node = node.value
    if not isinstance(node, ast.Name):
        return None
    parts.append(node.id)
    return tuple(reversed(parts))


def top_level(body: list[ast.stmt]) -> Iterator[ast.stmt]:
    """Module-level statements, including those under if, try, with, and loops."""
    for stmt in body:
        yield stmt
        if isinstance(stmt, ast.If | ast.For | ast.While):
            yield from top_level(stmt.body)
            yield from top_level(stmt.orelse)
        elif isinstance(stmt, ast.With):
            yield from top_level(stmt.body)
        elif isinstance(stmt, ast.Try):
            for block in (stmt.body, stmt.orelse, stmt.finalbody):
                yield from top_level(block)
            for handler in stmt.handlers:
                yield from top_level(handler.body)


def bound_names(stmt: ast.stmt) -> list[str]:
    if isinstance(stmt, ast.FunctionDef | ast.AsyncFunctionDef | ast.ClassDef):
        return [stmt.name]
    targets: list[ast.expr] = []
    if isinstance(stmt, ast.Assign):
        targets = stmt.targets
    elif isinstance(stmt, ast.AnnAssign | ast.AugAssign):
        targets = [stmt.target]
    elif isinstance(stmt, ast.TypeAlias):
        targets = [stmt.name]
    return [
        node.id for target in targets for node in ast.walk(target) if isinstance(node, ast.Name)
    ]


def absolute(module: str, is_package: bool, level: int, name: str | None) -> str:
    """The module that `from <level dots><name> import ...` in `module` imports from."""
    if not level:
        return name or ""
    parts = module.split(".")
    if not is_package:
        parts = parts[:-1]
    parts = parts[: len(parts) - (level - 1)]
    return ".".join([*parts, name] if name else parts)


def module_name(path: Path) -> str:
    """The module name of a path under one of IMPORT_ROOTS."""
    if path.parts[0] == "src":
        path = path.relative_to("src")
    parts = path.with_suffix("").parts
    return ".".join(parts[:-1] if parts[-1] == "__init__" else parts)


def collected_by_pytest(path: Path, patterns: list[str]) -> bool:
    """pytest's python_files check: basename patterns, or path patterns with a slash."""
    for pattern in patterns:
        if "/" in pattern:
            if fnmatch.fnmatch(str(path), f"*/{pattern}") or fnmatch.fnmatch(str(path), pattern):
                return True
        elif fnmatch.fnmatch(path.name, pattern):
            return True
    return False


def list_marked(markers: set[str]) -> list[str]:
    with open("pyproject.toml", "rb") as f:
        ini = tomllib.load(f)["tool"]["pytest"]["ini_options"]
    patterns = ini.get("python_files", "test_*.py *_test.py")
    patterns = patterns.split() if isinstance(patterns, str) else patterns

    analyzer = Analyzer(markers)
    test_files: dict[Node, str] = {}
    hooks: list[tuple[str, str]] = []
    for root in SOURCE_DIRS:
        for path in sorted(root.rglob("*.py")):
            if "__pycache__" in path.parts:
                continue
            if path.name == "conftest.py" or "def pytest_" in path.read_text():
                hooks += analyzer.add_hooks(path)
            if root.name == "tests" and collected_by_pytest(path, patterns):
                test_files[analyzer.add_test_file(module_name(path))] = str(path)

    marked = analyzer.marked()
    if dynamic := sorted(hook[1] for hook in hooks if hook in marked):
        raise RuntimeError(f"conftest or pytest hook code names a marker: {', '.join(dynamic)}")
    files = [path for node, path in test_files.items() if node in marked]
    if not files:
        raise RuntimeError("no test file uses the markers")
    print(f"{len(files)} of {len(test_files)} sentry test files can have marked tests")
    return files


def main(output: str, markers: list[str]) -> None:
    if github_output := os.environ.get("GITHUB_OUTPUT"):
        with open(github_output, "a") as f:
            f.write(f"markers={' or '.join(markers)}\n")
    try:
        files = list_marked(set(markers))
    except Exception as e:
        # A bug here, or sentry code it can't parse, must not block snuba's CI.
        print(f"::warning::Collecting every sentry test file: {e!r}", file=sys.stderr)
        files = []
    with open(output, "w") as f:
        f.writelines(f"{path}\n" for path in files)


if __name__ == "__main__":
    if len(sys.argv) != 2 or not os.environ.get("MARKERS", "").split():
        sys.exit(__doc__)
    main(sys.argv[1], os.environ["MARKERS"].split())

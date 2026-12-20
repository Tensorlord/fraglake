"""The package installs and imports, and keeps its structural promises.

Structural promises are enforced on the source tree: no import of platform components, no
implicit environment reads outside LakeSettings.from_environment, no http endpoint literal.
"""

from __future__ import annotations

import ast
import importlib
import importlib.metadata
import importlib.resources
import re
import subprocess
import sys
from pathlib import Path

import pytest

import cs_platform_common

PACKAGE_DIR = Path(cs_platform_common.__file__).resolve().parent
SOURCE_FILES = sorted(PACKAGE_DIR.rglob("*.py"))
# Import roots a module of this package may use: the standard library, itself, and the optional
# extras (imported lazily by the capability that needs them).
ALLOWED_THIRD_PARTY = {"duckdb", "boto3", "botocore", "deltalake"}
# Parameters that carry the connection contract; none of them may have a default.
NO_DEFAULT_PARAMETERS = {"endpoint_url", "access_key_id", "secret_access_key", "bucket", "region"}


def _imported_roots(tree: ast.AST) -> set[str]:
    roots: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            roots.update(alias.name.split(".")[0] for alias in node.names)
        elif isinstance(node, ast.ImportFrom) and node.level == 0 and node.module:
            roots.add(node.module.split(".")[0])
    return roots


def test_distribution_metadata_and_import_name():
    assert importlib.metadata.version("cs-platform-common")
    assert cs_platform_common.__name__ == "cs_platform_common"


def test_package_ships_py_typed_marker():
    assert importlib.resources.files("cs_platform_common").joinpath("py.typed").is_file()


def test_distribution_has_no_hard_dependencies():
    requirements = importlib.metadata.requires("cs-platform-common") or []

    hard = [r for r in requirements if "extra ==" not in r]
    assert hard == []
    assert {re.match(r"[A-Za-z0-9_.-]+", r).group() for r in requirements}  # type: ignore[union-attr] == {"duckdb", "boto3"}


def test_importing_the_package_loads_no_optional_dependency():
    code = (
        "import sys; import cs_platform_common.lake_access, cs_platform_common.redaction, "
        "cs_platform_common.artifact_store; "
        "loaded = sorted(m for m in ('duckdb', 'boto3', 'botocore', 'deltalake') "
        "if m in sys.modules); "
        "assert not loaded, loaded"
    )

    result = subprocess.run([sys.executable, "-I", "-c", code], capture_output=True, text=True)

    assert result.returncode == 0, result.stderr


def test_package_imports_only_stdlib_itself_and_optional_extras():
    assert SOURCE_FILES, "no source files found"
    allowed = set(sys.stdlib_module_names) | {"cs_platform_common"} | ALLOWED_THIRD_PARTY
    offenders = {
        str(path.relative_to(PACKAGE_DIR)): sorted(
            _imported_roots(ast.parse(path.read_text("utf-8"))) - allowed
        )
        for path in SOURCE_FILES
    }

    assert {k: v for k, v in offenders.items() if v} == {}


def test_hard_imports_of_optional_extras_do_not_exist_at_module_level():
    for path in SOURCE_FILES:
        tree = ast.parse(path.read_text("utf-8"))
        for node in tree.body:
            roots = (
                _imported_roots(node) if isinstance(node, ast.Import | ast.ImportFrom) else set()
            )
            assert not roots & ALLOWED_THIRD_PARTY, f"{path.name} imports an extra at module level"


def _environment_read_scopes(tree: ast.Module) -> list[str]:
    """Names of the scopes (function or '<module>') that touch os.environ / os.getenv."""
    scopes: list[str] = []

    def visit(node: ast.AST, scope: str) -> None:
        for child in ast.iter_child_nodes(node):
            child_scope = (
                child.name if isinstance(child, ast.FunctionDef | ast.AsyncFunctionDef) else scope
            )
            if (
                isinstance(child, ast.Attribute)
                and isinstance(child.value, ast.Name)
                and child.value.id == "os"
                and child.attr in {"environ", "getenv", "putenv", "environb", "getenvb"}
            ):
                scopes.append(scope)
            if isinstance(child, ast.ImportFrom) and child.module == "os":
                scopes.extend(
                    "<import from os>" for a in child.names if a.name in {"environ", "getenv"}
                )
            visit(child, child_scope)

    visit(tree, "<module>")
    return scopes


def test_the_process_environment_is_read_only_inside_from_environment():
    found: dict[str, list[str]] = {}
    for path in SOURCE_FILES:
        scopes = _environment_read_scopes(ast.parse(path.read_text("utf-8")))
        if scopes:
            found[str(path.relative_to(PACKAGE_DIR)).replace("\\", "/")] = scopes

    assert found == {
        "artifact_store/settings.py": ["from_environment"],
        "lake_access/settings.py": ["from_environment"],
        "platform_pg.py": ["from_environment"],
    }


def _arguments_with_defaults(node: ast.FunctionDef) -> set[str]:
    positional = [*node.args.posonlyargs, *node.args.args]
    with_default = {a.arg for a in positional[len(positional) - len(node.args.defaults) :]}
    with_default |= {
        a.arg
        for a, d in zip(node.args.kwonlyargs, node.args.kw_defaults, strict=True)
        if d is not None
    }
    return with_default


def test_no_string_literal_is_an_http_url():
    for path in SOURCE_FILES:
        for node in ast.walk(ast.parse(path.read_text("utf-8"))):
            if isinstance(node, ast.Constant) and isinstance(node.value, str):
                assert not node.value.lower().startswith("http://"), f"{path.name}: http literal"


def test_no_credential_endpoint_or_bucket_parameter_has_a_default():
    for path in SOURCE_FILES:
        for node in ast.walk(ast.parse(path.read_text("utf-8"))):
            if isinstance(node, ast.FunctionDef):
                defaulted = _arguments_with_defaults(node) & NO_DEFAULT_PARAMETERS
                assert not defaulted, f"{path.name}:{node.name} gives {sorted(defaulted)} a default"


def test_importing_from_outside_the_source_tree_uses_the_installed_package():
    # src layout: nothing but the install can make this import succeed from the tests directory.
    assert Path(cs_platform_common.__file__).resolve().parent.name == "cs_platform_common"
    assert (
        Path(__file__).resolve().parent not in Path(cs_platform_common.__file__).resolve().parents
    )


@pytest.mark.parametrize(
    "name",
    [
        "cs_platform_common.artifact_store",
        "cs_platform_common.lake_access",
        "cs_platform_common.platform_pg",
        "cs_platform_common.redaction",
    ],
)
def test_capability_modules_import_cleanly(name):
    assert importlib.import_module(name)


# Public API of the builder modules, as consumers import it from the package root:
# (re-exported name, defining module).
BUILDER_EXPORTS = [
    ("connect", "duckdb_connection"),
    ("build_secret_ddl", "duckdb_connection"),
    ("scan_path", "duckdb_connection"),
    ("sql_string_literal", "duckdb_connection"),
    ("check_endpoint_reachable", "duckdb_connection"),
    ("LakeConnectionError", "duckdb_connection"),
    ("LakeEndpointUnreachableError", "duckdb_connection"),
    ("storage_options", "delta_options"),
    ("writer_post_commit_properties", "delta_log_cleanup"),
    ("cleanup_expired_logs", "delta_log_cleanup"),
    ("list_delta_table_uris", "delta_log_cleanup"),
    ("maintenance_storage_options", "delta_log_cleanup"),
    ("boto3_client_kwargs", "boto3_client"),
]


@pytest.mark.parametrize(("name", "module"), BUILDER_EXPORTS)
def test_lake_access_re_exports_the_builder_api_from_its_defining_module(name, module):
    package = importlib.import_module("cs_platform_common.lake_access")
    defining = importlib.import_module(f"cs_platform_common.lake_access.{module}")

    assert name in package.__all__
    assert getattr(package, name) is getattr(defining, name)


def test_lake_access_re_exports_the_redacted_options_type():
    from cs_platform_common.lake_access import RedactedOptions
    from cs_platform_common.redaction import RedactedOptions as Defined

    assert RedactedOptions is Defined


def test_every_name_in_lake_access_all_resolves():
    package = importlib.import_module("cs_platform_common.lake_access")

    assert [n for n in package.__all__ if not hasattr(package, n)] == []
    assert len(package.__all__) == len(set(package.__all__))

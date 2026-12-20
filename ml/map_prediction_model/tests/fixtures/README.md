# Test Fixtures

Fixtures in this directory are small deterministic inputs and expected outputs
for automated tests. Production-like model binaries do not belong here; tests
that need model behavior should build lightweight in-memory stubs or create
temporary artifacts under `tmp_path`.

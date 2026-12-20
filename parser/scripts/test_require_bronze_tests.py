import os
import shutil
import subprocess
import tempfile
import unittest
from pathlib import Path


SCRIPT_PATH = Path(__file__).with_name("require_bronze_tests.sh")


class RequireBronzeTestsGateTest(unittest.TestCase):
    def setUp(self):
        self.bash = find_bash()
        if self.bash is None:
            self.skipTest("bash executable not available")

    def test_fails_when_parser_change_has_no_test_update(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = create_repo(Path(tmp))
            base = git(root, "rev-parse", "HEAD").stdout.strip()

            write_file(root / "cmd" / "bronze_parser" / "main.go", "package main\n\nfunc main() { println(\"changed\") }\n")
            commit_all(root, "change parser only")
            head = git(root, "rev-parse", "HEAD").stdout.strip()

            result = run_gate(self.bash, root, base, head)

            self.assertNotEqual(0, result.returncode)
            self.assertIn("test governance failed", result.stderr)
            self.assertIn("cmd/bronze_parser/main.go", result.stderr)

    def test_passes_when_parser_change_includes_test_update(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = create_repo(Path(tmp))
            base = git(root, "rev-parse", "HEAD").stdout.strip()

            write_file(root / "cmd" / "bronze_parser" / "main.go", "package main\n\nfunc main() { println(\"changed\") }\n")
            write_file(root / "cmd" / "bronze_parser" / "main_test.go", "package main\n\n// parser test marker\n")
            commit_all(root, "change parser with test")
            head = git(root, "rev-parse", "HEAD").stdout.strip()

            result = run_gate(self.bash, root, base, head)

            self.assertEqual(0, result.returncode, result.stderr)
            self.assertIn("test governance passed", result.stdout)


def find_bash():
    candidates = [
        os.environ.get("BASH_EXE"),
        shutil.which("bash"),
        r"C:\Program Files\Git\bin\bash.exe",
    ]
    for candidate in candidates:
        if candidate and Path(candidate).exists():
            return candidate
    return None


def create_repo(root: Path) -> Path:
    (root / "scripts").mkdir()
    shutil.copy2(SCRIPT_PATH, root / "scripts" / "require_bronze_tests.sh")
    write_file(root / "cmd" / "bronze_parser" / "main.go", "package main\n\nfunc main() {}\n")
    write_file(root / "cmd" / "bronze_parser" / "main_test.go", "package main\n")
    git(root, "init", "-q")
    git(root, "add", ".")
    git(root, "-c", "user.email=test@example.com", "-c", "user.name=Test User", "commit", "-q", "-m", "baseline")
    return root


def write_file(path: Path, content: str):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(content, encoding="utf-8")


def commit_all(root: Path, message: str):
    git(root, "add", ".")
    git(root, "-c", "user.email=test@example.com", "-c", "user.name=Test User", "commit", "-q", "-m", message)


def git(root: Path, *args: str):
    return subprocess.run(
        ["git", *args],
        cwd=root,
        text=True,
        capture_output=True,
        check=True,
    )


def run_gate(bash: str, root: Path, base: str, head: str):
    return subprocess.run(
        [bash, "./scripts/require_bronze_tests.sh", base, head],
        cwd=root,
        text=True,
        capture_output=True,
        check=False,
    )


if __name__ == "__main__":
    unittest.main()

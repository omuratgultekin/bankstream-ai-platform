"""Exercise demo orchestration without starting Docker or touching local credentials."""
from pathlib import Path
import os
import shutil
import subprocess

ROOT = Path(__file__).resolve().parents[1]


def make_workspace(tmp_path):
    scripts = tmp_path / "scripts"
    scripts.mkdir()
    for name in ("start-demo.sh", "stop-demo.sh", "start-m2.sh", "start.sh",
                 "init-local-security.sh", "prepare-m3-env.py"):
        shutil.copy(ROOT / "scripts" / name, scripts / name)
    shutil.copy(ROOT / ".env.example", tmp_path / ".env.example")
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    docker = bin_dir / "docker"
    docker.write_text("""#!/usr/bin/env bash
echo "$*" >> "$COMMAND_LOG"
case "$*" in
  *"trino trino --execute"*) exit 1 ;;
  *"select run_id from dag_run"*) echo scheduled__test ;;
  *"select state from dag_run"*) echo success ;;
esac
exit 0
""")
    docker.chmod(0o755)
    kubectl = bin_dir / "kubectl"
    kubectl.write_text("#!/usr/bin/env bash\nexit 1\n")
    kubectl.chmod(0o755)
    return {**os.environ, "PATH": f"{bin_dir}:{os.environ['PATH']}",
            "COMMAND_LOG": str(tmp_path / "commands.log")}


def test_demo_reuses_active_batch_and_skips_optional_services(tmp_path):
    env = make_workspace(tmp_path)
    result = subprocess.run(["bash", "scripts/start-demo.sh"], cwd=tmp_path,
                            env=env, text=True, capture_output=True)
    assert result.returncode == 0, result.stderr
    commands = (tmp_path / "commands.log").read_text()
    assert "Waiting for the active lakehouse batch" in result.stdout
    assert "dags trigger" not in commands
    assert "superset" not in commands
    assert "grafana" not in commands
    assert "model-api risk-stream" in commands


def test_demo_optional_services_and_stop(tmp_path):
    env = make_workspace(tmp_path)
    result = subprocess.run(["bash", "scripts/start-demo.sh", "--bi", "--ops"],
                            cwd=tmp_path, env=env, text=True, capture_output=True)
    assert result.returncode == 0, result.stderr
    stopped = subprocess.run(["bash", "scripts/stop-demo.sh"], cwd=tmp_path,
                             env=env, text=True, capture_output=True)
    assert stopped.returncode == 0, stopped.stderr
    commands = (tmp_path / "commands.log").read_text()
    assert "up -d --build --wait --wait-timeout 1200 superset" in commands
    assert "prometheus grafana" in commands
    assert " stop" in commands
    assert "down -v" not in commands


def test_demo_refuses_to_interfere_with_active_m5(tmp_path):
    env = make_workspace(tmp_path)
    kubectl = tmp_path / "bin" / "kubectl"
    kubectl.write_text("#!/usr/bin/env bash\ncase \"$*\" in\n"
                       "  *current-context*) echo orbstack ;;\n"
                       "  *deployment*) echo 1 ;;\nesac\n")
    for script in ("start-demo.sh", "stop-demo.sh"):
        result = subprocess.run(["bash", f"scripts/{script}"], cwd=tmp_path,
                                env=env, text=True, capture_output=True)
        assert result.returncode != 0
        assert "M5" in result.stderr
    commands = (tmp_path / "commands.log").read_text()
    assert " up " not in commands and " stop" not in commands

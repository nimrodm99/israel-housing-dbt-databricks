"""Helper CLI to load .env automatically and execute dbt commands reproducibly."""

from __future__ import annotations

import os
import shutil
import subprocess
import sys
from pathlib import Path

from dotenv import load_dotenv

REPO_ROOT = Path(__file__).resolve().parent.parent


def find_dbt_executable() -> str:
    venv_dbt_win = REPO_ROOT / ".venv" / "Scripts" / "dbt.exe"
    venv_dbt_posix = REPO_ROOT / ".venv" / "bin" / "dbt"
    if venv_dbt_win.exists():
        return str(venv_dbt_win)
    if venv_dbt_posix.exists():
        return str(venv_dbt_posix)
    which_dbt = shutil.which("dbt")
    if which_dbt:
        return which_dbt
    raise FileNotFoundError("Could not locate 'dbt' executable in .venv or PATH.")


def main() -> int:
    env_path = REPO_ROOT / ".env"
    if env_path.exists():
        load_dotenv(env_path, override=False)

    args = sys.argv[1:]
    if not args:
        print("Usage: python scripts/run_dbt.py <dbt-subcommand> [options...]")
        return 1

    # Inject --profiles-dir . automatically for commands that accept it if not already specified
    subcmd = args[0]
    no_profile_cmds = {"deps", "clean", "init", "--version", "-V", "--help", "-h"}
    if subcmd not in no_profile_cmds and "--profiles-dir" not in args:
        args = [*args, "--profiles-dir", str(REPO_ROOT)]

    dbt_bin = find_dbt_executable()
    cmd = [dbt_bin, *args]
    print(f"[run_dbt] Executing: {' '.join(cmd)}", flush=True)
    completed = subprocess.run(cmd, cwd=REPO_ROOT, env=os.environ.copy(), check=False)
    return completed.returncode


if __name__ == "__main__":
    raise SystemExit(main())

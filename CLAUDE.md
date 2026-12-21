# CLAUDE.md

@AGENTS.md

Everything above comes from `AGENTS.md`, the shared instructions for all coding agents. Put guidance that applies to any agent there. This file holds only notes specific to Claude Code.

## Claude Code notes

- **Shell.** The Bash tool runs Git Bash on Windows. Call the workspace tools through uv (`uv run ruff ...`, `uv run ty check`, `uv run pytest`). This includes nox (`uv run nox`), because its sessions run with whichever interpreter started it and create no venv of their own. If `uv` is not found, it is usually in `~/.local/bin`, which Git Bash does not always have on `PATH`. Prefix `wsl` and `sqlpackage` calls with `MSYS_NO_PATHCONV=1`, or Git Bash rewrites their path arguments.
- **Line endings.** The repo is LF only (`.gitattributes`, `.editorconfig`). Git normalises on commit, but WSL runs `scripts/spark-test.sh` straight from the working copy, so a shell script saved with CRLF breaks the Spark runner before anything is committed.
- **Fabric facts.** Runtime 2.0, Spark 4.1 and Delta 4.2 are recent. Check behaviour against Microsoft Learn (the Microsoft Learn MCP tools, if connected) or the pinned library source rather than from memory, and record anything that only a Fabric workspace can confirm as unverified (see Definition of done).
- **Spark runs.** Start the WSL Spark runner with `run_in_background`, because the first run downloads Delta jars and takes minutes. Run one file or a few at a time. Don't start Spark runs from several subagents at once: `scripts/spark-test.sh` holds a single lock, so the extra runs only queue behind it.
- **Memory.** Don't save to auto-memory anything this repo already records (AGENTS.md, `specs/`, README). Keep memory for setup specific to this machine, such as local tool paths and database instances.

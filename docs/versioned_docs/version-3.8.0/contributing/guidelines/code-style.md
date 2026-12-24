---
sidebar_position: 2
title: "Code Style"
---

# Code Style

ChronoLog is a C++17 project. All formatting is enforced by **clang-format-18** in CI — pull requests that don't pass the format check cannot be merged.

## Formatting Tool

Install clang-format-18 from the default Ubuntu 24.04 repositories:

```bash
sudo apt-get update && sudo apt-get install -y clang-format-18
```

The project configuration lives at [`.github/code-style/ChronoLog.clang-format`](https://github.com/grc-iit/ChronoLog/tree/develop/.github/code-style/ChronoLog.clang-format). Key settings:

| Setting | Value |
|---|---|
| Column limit | 120 characters |
| Indent width | 4 spaces |
| Tabs | Never |
| Pointer alignment | Left (`int* p`) |
| Brace wrapping | Allman style (braces on their own line) |
| Sort includes | Never (preserves intentional ordering) |
| Bin-pack arguments/parameters | No (one per line when wrapped) |

## Running Locally

Format a single file:

```bash
clang-format-18 -i -style=file:.github/code-style/ChronoLog.clang-format path/to/file.cpp
```

### Pre-commit Hook

The repository includes a ready-made hook at `.github/code-style/pre-commit` that automatically formats staged C/C++ files before each commit. Install it by copying it into your local hooks directory:

```bash
cp .github/code-style/pre-commit .git/hooks/pre-commit
chmod +x .git/hooks/pre-commit
```

The hook searches for `clang-format-18` in `~/.local/bin`, `/usr/local/bin`, `/usr/bin`, and `$PATH`. You can override the binary by setting the `CLANG_FORMAT` environment variable.

## IDE Integration

### CLion

1. Go to **File > Settings > Editor > Code Style > C/C++**
2. Click the gear icon and choose **Import Scheme**
3. Import `.github/code-style/ChronoLog.xml`

### VS Code

Install the **Clang-Format** extension (or use clangd), then add to your workspace settings:

```json
{
  "C_Cpp.clang_format_path": "/usr/bin/clang-format-18",
  "C_Cpp.clang_format_style": "file:${workspaceFolder}/.github/code-style/ChronoLog.clang-format",
  "editor.formatOnSave": true
}
```

### Other Editors

Point your editor's clang-format integration at the `.github/code-style/ChronoLog.clang-format` file and ensure it uses version 18. Different versions may produce different output.

## CI Enforcement

The **Check Format** workflow runs on every pull request that touches C/C++ files (`.cpp`, `.h`, `.hpp`, `.cc`, `.cxx`, `.c`). When formatting issues are found:

1. The workflow posts a comment on your PR listing the affected files
2. A `clang-format-patches` artifact is uploaded with patch files
3. The check fails, blocking the PR

To fix a failed check:

```bash
# Option A: download and apply the patch artifact
gh run download <run-id> -n clang-format-patches
git apply format_fixes.patch

# Option B: format the files manually
clang-format-18 -i -style=file:.github/code-style/ChronoLog.clang-format <file>

# Then commit and push
git add -u && git commit -m "style: fix formatting"
git push
```

## Naming Conventions

| Element | Convention | Example |
|---|---|---|
| Classes / Structs | PascalCase | `StoryChunk`, `ChronoKeeperClient` |
| Methods / Functions | camelCase | `acquireStory()`, `processEvent()` |
| Member variables | camelCase, private members prefixed with `the` | `theStoryId`, `theEventQueue` |
| Local variables | camelCase | `storyName`, `eventCount` |
| Enums | PascalCase name, UPPER_CASE values | `enum ClientErrorCode { CL_SUCCESS, CL_ERR_UNKNOWN }` |
| Typedefs / Aliases | PascalCase | `StoryId`, `ChunkMap` |
| Namespaces | lowercase | `chronolog` |
| Header guards | `#ifndef`, upper case, ending in `_H` | `#ifndef CHRONOLOG_ARCHIVE_MANIFEST_H` |
| Constants / Macros | UPPER_CASE | `MAX_STORY_CHUNK_SIZE` |

## Error Handling and Logging

### Error Codes

ChronoLog uses integer error codes. The codes a client sees are defined in `client/cpp/include/client_errcode.h` (`ClientErrorCode`), and the codes only the servers use in `src/chrono-common/include/chronolog_errcode.h` (`ServerErrorCode`). Return `CL_SUCCESS` (0) on success and negative values on failure. Both files provide `to_string()` conversion functions for human-readable log output.

### Logging

ChronoLog uses [spdlog](https://github.com/gabime/spdlog) through wrapper macros:

| Macro | Use |
|---|---|
| `LOG_TRACE(...)` | Verbose debugging (compiled out when `NDEBUG` is defined: `Release` and `RelWithDebInfo`) |
| `LOG_DEBUG(...)` | Developer-facing diagnostics (compiled out when `NDEBUG` is defined) |
| `LOG_INFO(...)` | Normal operational messages |
| `LOG_WARNING(...)` | Unexpected but recoverable situations |
| `LOG_ERROR(...)` | Failures that affect a single operation |
| `LOG_CRITICAL(...)` | Unrecoverable errors |

## Additional Static Analysis

`cpplint` is an optional style check. CI does not run it. The tree already has tens of thousands
of cpplint diagnostics, so look at the ones in files you changed. With `cpplint` installed, run
this command from the repository root.

```bash
cpplint --recursive \
    --exclude="$PWD/build" \
    --exclude="$PWD/cmake-build-debug" \
    --exclude="$PWD/external_libs" \
    --exclude="$PWD/docs" \
    --exclude="$PWD/docker" \
    "$PWD"
```

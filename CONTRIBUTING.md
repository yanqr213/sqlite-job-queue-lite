# Contributing

Thanks for helping improve SQLite Job Queue Lite.

## Local setup

```bash
python -m venv .venv
python -m pip install -e .
python -m unittest discover -s tests
```

The runtime package has zero third-party dependencies. Please keep the core
library and CLI on the Python standard library unless there is a strong reason
to discuss otherwise.

## Development guidelines

- Keep SQLite migrations backward compatible.
- Add tests for queue semantics, especially lease, retry, visibility timeout,
  and dead-letter behavior.
- Do not commit generated caches, local databases, build outputs, secrets, or
  personal environment files.
- Prefer clear CLI JSON output so shell scripts can consume results reliably.

## Pull request checklist

- Tests pass with `python -m unittest discover -s tests`.
- README examples still work.
- CHANGELOG is updated for user-visible changes.
- No credentials or local databases are included.
